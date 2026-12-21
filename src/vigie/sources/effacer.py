"""Droit à l'effacement d'un employé, côté sources (conteneur outils, rôle vigie_rh).

    python -m vigie.sources.effacer --employe EMP0042 --demande DEM-2026-001
    echo EMP0042 | python -m vigie.sources.effacer --employe - --demande DEM-2026-001

En une transaction PostgreSQL : la demande entre au registre coffre.effacements (empreinte HMAC de l'identifiant, jamais
l'identifiant lui-même), la clé de l'employé est détruite (ses messages Kafka deviennent illisibles pour toujours :
effacement cryptographique), ses lignes RH sont supprimées (Debezium porte les suppressions dans Kafka). Ensuite, ses
postes repartent dans ref.postes sans titulaire. Relancer la même commande ne refait rien et termine ce qui manquait.

Le lac n'est pas touché ici. Ensuite, dans cet ordre : « ./vigie.sh travail bronze », qui copie dans Bronze les
suppressions portées par Debezium, puis « ./vigie.sh travail effacement », qui purge Bronze, Silver et Gold. Dans l'autre
ordre, ces suppressions arriveraient dans bronze.cdc_rh après la purge, avec l'identifiant en clair dans leur clé : le
travail effacement refuse donc de partir tant que Bronze n'a pas copié la fin des topics CDC.

Les messages ne citent jamais l'identifiant : seulement le pseudonyme, ou le début de l'empreinte du registre.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import traceback

from vigie import config, pseudo
from vigie.sources import connecteur, contrat
from vigie.sources import topics as kafka
from vigie.sources.barriere import BarriereCdc, BarriereNonFranchie
from vigie.sources.base_rh import BaseRh, EmployeInconnu

FORMAT_DEMANDE = re.compile(r"[A-Za-z0-9._:-]{1,40}")


def identifiant(valeur: str) -> str:
    """« - » : l'identifiant est lu sur l'entrée standard, il n'apparaît alors pas dans la liste des processus."""
    if valeur == "-":
        valeur = sys.stdin.readline()
    valeur = valeur.strip()
    if not contrat.FORMAT_EMPLOYE.fullmatch(valeur):
        raise argparse.ArgumentTypeError("identifiant d'employé attendu (trois lettres et quatre chiffres)")
    return valeur


def demande(valeur: str) -> str:
    if not FORMAT_DEMANDE.fullmatch(valeur):
        raise argparse.ArgumentTypeError("numéro de demande : 1 à 40 caractères parmi lettres, chiffres et . _ : -")
    return valeur


def postes_sans_titulaire(etat: dict[str, bytes], id_employe: str) -> list[dict]:
    """Postes dont l'employé est encore titulaire dans ref.postes, réécrits sans titulaire (donnees.md, § 4)."""
    sortie = []
    for valeur in etat.values():
        if not valeur:
            continue
        poste = json.loads(valeur)
        if poste.get("id_employe_attribue") == id_employe:
            sortie.append({**poste, "id_employe_attribue": None, "part_titulaire": None})
    return sorted(sortie, key=lambda p: p["id_poste"])


def consigne(employe_pseudo: str, sans_debezium: bool = False) -> str:
    """Suite de l'effacement, dans le lac. Bronze d'abord : sinon les suppressions des topics CDC, où l'identifiant est en
    clair, entreraient dans bronze.cdc_rh après la purge et y resteraient (le travail effacement refuse alors de partir).
    Un effacement immédiat demande aussi Silver à jour : son VACUUM sans délai retire ce que Silver n'a pas encore lu."""
    attente = ", une fois Debezium relancé (il porte alors les suppressions dans Kafka)" if sans_debezium else ""
    return (f"à faire ensuite{attente} : « ./vigie.sh travail bronze », qui copie ces suppressions dans Bronze, puis "
            f"« ./vigie.sh travail effacement », qui purge {employe_pseudo} de Bronze, Silver et Gold (avec immediat=oui, "
            "lancer entre les deux « ./vigie.sh travail silver reglage=v1 », et reglage=v2 si ce réglage sert ; s'il manque "
            "une étape, le travail effacement refuse et dit laquelle)")


def analyseur() -> argparse.ArgumentParser:
    a = argparse.ArgumentParser(prog="python -m vigie.sources.effacer", description="Efface un employé : registre, clé, lignes RH, postes")
    a.add_argument("--employe", required=True, type=identifiant, help="identifiant de l'employé, ou « - » pour le lire sur l'entrée standard")
    a.add_argument("--demande", required=True, type=demande, help="numéro de la demande d'effacement (40 caractères au plus)")
    a.add_argument("--attente", type=float, default=120.0, help="secondes d'attente des suppressions dans les topics CDC (défaut : 120)")
    return a


def main(argv=None, *, topics: kafka.Topics | None = None, barriere=None) -> int:
    options = analyseur().parse_args(argv)
    topics = topics or kafka.Topics()
    base, problemes, effacement = BaseRh(), [], None
    avec_kafka = kafka.service_present(config.kafka())
    if barriere is None and avec_kafka and connecteur.en_marche():
        barriere = BarriereCdc(base, topics, delai=options.attente)
    try:
        if not base.verrouiller():
            print("ERREUR : un autre programme des sources tient le verrou (rejeu, générateur, amorçage ou effacement) : "
                  "attendre sa fin ou l'arrêter (sinon il recréerait l'employé), puis relancer", file=sys.stderr)
            return 2
        empreinte = pseudo.empreinte_registre(config.cle("VIGIE_CLE_REGISTRE"), options.employe)
        if barriere is not None:
            barriere.noter()
        try:
            effacement = base.effacer(options.employe, options.demande, empreinte)
        except EmployeInconnu as erreur:
            print(f"ERREUR : {erreur} : rien n'a été effacé", file=sys.stderr)
            return 2
        if effacement.nouveau:
            print(f"demande {effacement.id_demande} enregistrée : clé de {effacement.employe_pseudo} détruite, "
                  f"{len(effacement.modifies)} ligne(s) RH supprimée(s)")
        else:
            print(f"demande déjà enregistrée sous le numéro {effacement.id_demande} ({effacement.employe_pseudo}) : rien à refaire "
                  "dans PostgreSQL")
        if not avec_kafka:
            problemes.append(f"Kafka ({config.kafka()}) absent : ref.postes non vérifié ; relancer la même commande avec Kafka")
        else:
            postes = postes_sans_titulaire(kafka.etat_compacte(topics.postes), options.employe)
            if postes:
                emetteur = kafka.Emetteur()
                for poste in postes:
                    emetteur.envoyer(topics.postes, poste["id_poste"].encode(), contrat.encoder(poste))
                emetteur.vider()
            print(f"{len(postes)} poste(s) republié(s) sans titulaire dans {topics.postes}")
        if barriere is not None and effacement.nouveau:
            barriere.attendre(effacement.modifies)
            print("suppressions visibles dans les topics CDC")
        elif effacement.nouveau:
            print("ATTENTION : Debezium ne tourne pas : il portera les suppressions dans Kafka à son redémarrage")
    except (kafka.EnvoiEchoue, BarriereNonFranchie) as erreur:
        problemes.append(str(erreur))
    except Exception as erreur:  # noqa: BLE001 - le programme rend 2 et dit pourquoi
        traceback.print_exc()
        problemes.append(f"{type(erreur).__name__} : {erreur}")
    finally:
        if barriere is not None:
            barriere.fermer()
        base.fermer()
    for probleme in problemes:
        print(f"ERREUR : {probleme}", file=sys.stderr)
    if effacement is not None:
        print(consigne(effacement.employe_pseudo, sans_debezium=barriere is None))
        print(f"rappel : {config.dossier_donnees() / config.jeu()} (brut et prepare) contient encore cet employé en clair ; "
              "le rejeu ne l'envoie plus, mais ces fichiers restent hors du lac")
    return 2 if problemes else 0


if __name__ == "__main__":
    sys.exit(main())
