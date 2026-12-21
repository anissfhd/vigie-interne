"""Vérifications de tests/integration/sources.sh, lancées dans le conteneur outils (rôle vigie_rh, vrais Kafka et Debezium).

    python tests/integration/sources_verifier.py cdc
    python tests/integration/sources_verifier.py rejeu 2010-02-15T00:00:00
    python tests/integration/sources_verifier.py effacement EMP0005

Chaque vérification affiche ce qu'elle a vu et rend 0, ou 1 avec la raison, sans jamais afficher un identifiant
d'employé : les journaux d'Actions sont publics.
"""
from __future__ import annotations

import json
import sys
import time
from bisect import bisect_left
from collections import defaultdict

from vigie import config, pseudo
from vigie.sources import connecteur
from vigie.sources import topics as kafka
from vigie.sources.barriere import date_ms
from vigie.sources.base_rh import BaseRh
from vigie.sources.dossier import Dossier

EXCLUES = {"nom_complet", "courriel", "equipe", "id_responsable", "mois_depart"}  # column.exclude.list de rh.json
GARDEES = {"id_employe", "fonction", "unite_fonctionnelle", "departement", "statut", "date_effet", "origine", "modifie_le"}
T = kafka.Topics()


class Echec(AssertionError):
    pass


def verifier(condition: bool, message: str) -> None:
    if not condition:
        raise Echec(message)


def attendre(lire, condition, delai: float = 120.0, pas: float = 2.0):
    """Relit jusqu'à ce que la condition soit vraie : Debezium écrit de façon asynchrone."""
    limite = time.monotonic() + delai
    while True:
        valeur = lire()
        if condition(valeur):
            return valeur
        if time.monotonic() > limite:
            return valeur
        time.sleep(pas)


def evenements(topic: str) -> list[tuple[dict, dict, int]]:
    """(clé, enveloppe Debezium, horodatage Kafka en ms) de chaque message du topic CDC."""
    return [(json.loads(lu.cle), json.loads(lu.valeur), lu.horodatage_ms) for lu in kafka.lire(topic) if lu.valeur]


def cdc() -> None:
    verifier(attendre(connecteur.en_marche, bool, 60), "connecteur vigie-rh pas en marche")
    base = BaseRh()
    try:
        nb_employes = base.compter()["employes"]
        lus = attendre(lambda: evenements(T.employes), lambda e: len({k["id_employe"] for k, v, _ in e if v["op"] == "r"}) >= nb_employes)
        copies = [v["after"] for _, v, _ in lus if v["op"] == "r"]
        verifier(len({a["id_employe"] for a in copies}) == nb_employes, f"copie initiale : {len(copies)} lignes pour {nb_employes} employés")
        for apres in copies:
            verifier(not EXCLUES & set(apres), f"colonnes exclues présentes : {sorted(EXCLUES & set(apres))}")
            verifier(GARDEES <= set(apres), f"colonnes manquantes : {sorted(GARDEES - set(apres))}")
        print(f"copie initiale : {len(copies)} employés, sans {', '.join(sorted(EXCLUES))}")

        habilitations = attendre(lambda: evenements(T.habilitations), lambda e: len(e) >= base.compter()["habilitations"])
        verifier(all(set(k) == {"id_employe", "type_habilitation"} for k, _, _ in habilitations), "clé des droits incomplète")

        with base.transaction() as curseur:
            curseur.execute("UPDATE public.employes SET fonction = 'Essai CDC', date_effet = date_effet + interval '1 second', "
                            "modifie_le = now() WHERE id_employe = (SELECT min(id_employe) FROM public.employes) RETURNING id_employe")
            identifiant, = curseur.fetchone()
        lus = attendre(lambda: evenements(T.employes),
                       lambda e: any(v["op"] == "u" and v["after"]["fonction"] == "Essai CDC" for _, v, _ in e), 60)
        maj = [v for _, v, _ in lus if v["op"] == "u" and v["after"]["fonction"] == "Essai CDC"]
        verifier(len(maj) == 1, f"modification du premier employé absente du topic {T.employes}")
        verifier(not EXCLUES & set(maj[0]["after"]), "colonnes exclues dans la modification")
        verifier(maj[0]["after"]["id_employe"] == identifiant, "mauvaise ligne")
        print(f"modification du premier employé reçue dans {T.employes}, sans les colonnes exclues")
    finally:
        base.fermer()


def rejeu(coupure: str) -> None:
    dossier = Dossier(config.dossier_prepare())
    base = BaseRh()
    try:
        cles = {nom: cle for nom, cle in base.coffre().values()}
    finally:
        base.fermer()
    attendus = [json.loads(ligne) for mois in dossier.mois() for ligne in dossier.lignes(mois)]
    attendus = [m for m in attendus if m["horodatage"] < coupure]
    lus = kafka.lire(T.activites)
    clairs = [json.loads(pseudo.ouvrir(lu.valeur, cles[lu.cle.decode()], lu.cle.decode())) for lu in lus]
    verifier(len(clairs) == len(attendus), f"{len(clairs)} activités dans Kafka pour {len(attendus)} attendues")
    par_employe, voulu = defaultdict(list), defaultdict(list)
    for m in clairs:
        par_employe[m["id_employe"]].append(m)
    for m in attendus:
        voulu[m["id_employe"]].append(m)
    verifier(par_employe == voulu, "messages différents, ou dans un autre ordre pour un employé")
    print(f"{len(clairs)} activités ouvertes avec le coffre, identiques à la préparation")

    # G1 sur les horodatages Kafka (même horloge pour Debezium et le conteneur outils) : chaque changement RH est entré
    # dans son topic avant la première activité qui le suit en temps métier.
    premier_envoi = defaultdict(lambda: float("inf"))  # temps métier -> premier horodatage Kafka
    for lu, m in zip(lus, clairs):
        premier_envoi[m["horodatage"]] = min(premier_envoi[m["horodatage"]], lu.horodatage_ms)
    instants = sorted(premier_envoi)
    plus_tot = [premier_envoi[h] for h in instants]  # plus_tot[i] : premier envoi d'une activité datée d'au moins instants[i]
    for i in range(len(plus_tot) - 2, -1, -1):
        plus_tot[i] = min(plus_tot[i], plus_tot[i + 1])
    entree = {}
    for topic, table, cle in ((T.employes, "employes", ("id_employe",)), (T.habilitations, "habilitations", ("id_employe", "type_habilitation"))):
        for k, v, horodatage in evenements(topic):
            if v["op"] in ("r", "c", "u"):
                entree.setdefault((table, tuple(k[c] for c in cle), v["after"]["date_effet"]), horodatage)
    controles = 0
    for c in dossier.changements():
        if c["date_effet"] > coupure:
            continue
        valeurs = c["valeurs"]
        identite = (valeurs["id_employe"],) if c["table"] == "employes" else (valeurs["id_employe"], valeurs["type_habilitation"])
        vu = entree.get((c["table"], identite, date_ms(valeurs["date_effet"])))
        verifier(vu is not None, f"changement RH absent du CDC : {c['table']} {identite} {valeurs['date_effet']}")
        rang = bisect_left(instants, c["date_effet"])
        if rang < len(instants):
            verifier(vu <= plus_tot[rang], f"{c['table']} {identite} {c['date_effet']} entré dans Kafka après une activité postérieure")
            controles += 1
    print(f"G1 : {controles} changements RH entrés dans Kafka avant les activités qui les suivent")


def effacement(identifiant: str) -> None:
    base = BaseRh()
    try:
        verifier(identifiant not in base.coffre(), "l'employé effacé a encore une clé")
        empreinte = pseudo.empreinte_registre(config.cle("VIGIE_CLE_REGISTRE"), identifiant)
        verifier(empreinte in base.empreintes_effacees(), "demande absente du registre")
        verifier(identifiant not in base.statuts(), "ligne RH encore présente")
    finally:
        base.fermer()
    suppressions = [k for k, v, _ in evenements(T.employes) if v["op"] == "d"]
    verifier({"id_employe": identifiant} in suppressions, f"suppression de l'employé effacé absente de {T.employes}")
    print("employé effacé : clé détruite, demande au registre, suppression portée par Debezium")


if __name__ == "__main__":
    commande, *arguments = sys.argv[1:]
    try:
        {"cdc": cdc, "rejeu": rejeu, "effacement": effacement}[commande](*arguments)
    except Echec as erreur:
        print(f"ÉCHEC : {erreur}", file=sys.stderr)
        sys.exit(1)
    print(f"{commande} : vérifié")
