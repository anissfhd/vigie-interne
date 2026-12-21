"""Aides de la chaîne complète (tests/integration/chaine.sh), lancées dans le conteneur outils.

    python -m vigie.chaine attendre-flux [--minutes 60] [--calme 30]
    python -m vigie.chaine choisir-efface

attendre-flux rend 0 quand chaque requête continue qui lit Kafka (Bronze et score) a atteint la fin actuelle du topic
des activités, d'après supervision.lots_flux, puis qu'aucun micro-lot n'a rien lu de nouveau pendant --calme secondes.
Il rend 2 si le délai est dépassé ou si une requête est en erreur dans supervision.flux_etat.

choisir-efface écrit sur sa sortie standard, et nulle part ailleurs, l'identifiant d'un employé parti qui n'est dans
aucune étiquette du corrigé : la chaîne le passe directement à « vigie.sources.effacer --employe - ». Le choix est
reproductible (le plus petit SHA-256 de l'identifiant) et l'identifiant n'apparaît jamais dans le journal.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
import time

from vigie import config

TOPIC = "activites.brutes"
FLUX_KAFKA = ("bronze_activites", "score")  # requêtes qui lisent le topic des activités


def fins_kafka() -> dict[int, int]:
    """Position de fin de chaque partition du topic des activités."""
    from confluent_kafka import Consumer, TopicPartition

    consommateur = Consumer({"bootstrap.servers": config.kafka(), "group.id": "vigie-chaine-attente",
                             "enable.auto.commit": False})
    try:
        meta = consommateur.list_topics(TOPIC, timeout=30).topics[TOPIC]
        return {p: consommateur.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=30)[1] for p in meta.partitions}
    finally:
        consommateur.close()


def etat_flux(curseur) -> tuple[dict[str, dict[int, int]], dict[str, str], float]:
    """Positions atteintes par la requête actuelle de chaque flux, erreurs en cours, secondes depuis un lot non vide."""
    curseur.execute("SELECT flux, etat, id_requete, coalesce(message, '') FROM supervision.flux_etat")
    etats = {flux: (etat, requete, message) for flux, etat, requete, message in curseur.fetchall()}
    atteintes: dict[str, dict[int, int]] = {}
    for flux in FLUX_KAFKA:
        if flux not in etats:
            continue
        curseur.execute("SELECT offsets_fin FROM supervision.lots_flux WHERE flux = %s AND id_requete = %s "
                        "AND offsets_fin IS NOT NULL", (flux, etats[flux][1]))
        positions: dict[int, int] = {}
        for (offsets,) in curseur.fetchall():
            for cle, valeur in (offsets if isinstance(offsets, dict) else json.loads(offsets)).items():
                topic, _, partition = cle.rpartition("|")
                if topic == TOPIC:
                    positions[int(partition)] = max(positions.get(int(partition), 0), int(valeur))
        atteintes[flux] = positions
    erreurs = {flux: message[:300] for flux, (etat, _, message) in etats.items() if etat == "erreur"}
    curseur.execute("SELECT coalesce(extract(epoch FROM now() - max(debut_le)), 1e9) FROM supervision.lots_flux "
                    "WHERE nb_lus > 0")
    return atteintes, erreurs, float(curseur.fetchone()[0])


def attendre_flux(minutes: float, calme: float) -> int:
    fin = time.monotonic() + minutes * 60
    dernier_affichage = 0.0
    with config.pg("analytics", "vigie_lecture", config.variable("VIGIE_PG_LECTURE_MDP")) as connexion:
        connexion.autocommit = True
        while True:
            fins = fins_kafka()
            with connexion.cursor() as curseur:
                atteintes, erreurs, silence = etat_flux(curseur)
            total = sum(fins.values())
            retards = {flux: total - sum(min(atteintes.get(flux, {}).get(p, 0), f) for p, f in fins.items())
                       for flux in FLUX_KAFKA}
            if time.monotonic() - dernier_affichage >= 60:
                dernier_affichage = time.monotonic()
                print("attente du flux : " + ", ".join(f"{flux} {total - r}/{total}" for flux, r in retards.items()),
                      flush=True)
            if erreurs and silence > 120:
                print(f"flux en erreur : {json.dumps(erreurs, ensure_ascii=False)}", file=sys.stderr)
                return 2
            if all(r == 0 for r in retards.values()) and silence >= calme:
                print(f"flux à jour : {total} messages lus par {', '.join(FLUX_KAFKA)}", flush=True)
                return 0
            if retards["bronze_activites"] == 0 and silence >= max(calme, 180):
                # Bronze a tout lu et plus rien ne bouge : les derniers messages non notés sont en quarantaine, en
                # double ou d'une personne effacée (ils n'entrent jamais dans silver.activites).
                print(f"flux à jour : {total} messages dans Bronze, {retards['score']} sans note (hors Silver)", flush=True)
                return 0
            if time.monotonic() > fin:
                print(f"délai dépassé : retards {retards}", file=sys.stderr)
                return 2
            time.sleep(10)


def choisir_efface() -> int:
    corrige = config.dossier_prepare() / "etiquettes.csv"
    exclus = set()
    if corrige.exists():
        with corrige.open(encoding="utf-8", newline="") as fichier:
            for ligne in csv.DictReader(fichier):
                exclus.update({ligne["id_employe_compte"], ligne["id_employe_malveillant"]})
    with config.pg("rh") as connexion, connexion.cursor() as curseur:
        curseur.execute("SELECT id_employe FROM public.employes WHERE statut = 'parti' AND origine = 'ldap'")
        candidats = sorted((hashlib.sha256(i.encode()).hexdigest(), i) for (i,) in curseur.fetchall() if i not in exclus)
    if not candidats:
        print("aucun employé parti hors du corrigé", file=sys.stderr)
        return 2
    sys.stdout.write(candidats[0][1] + "\n")
    print(f"employé choisi parmi {len(candidats)} employés partis hors du corrigé", file=sys.stderr)
    return 0


def main(argv=None) -> int:
    parametres = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commandes = parametres.add_subparsers(dest="commande", required=True)
    attente = commandes.add_parser("attendre-flux")
    attente.add_argument("--minutes", type=float, default=60)
    attente.add_argument("--calme", type=float, default=30)
    commandes.add_parser("choisir-efface")
    options = parametres.parse_args(argv)
    if options.commande == "attendre-flux":
        return attendre_flux(options.minutes, options.calme)
    return choisir_efface()


if __name__ == "__main__":
    sys.exit(main())
