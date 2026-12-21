"""Le dernier lot d'anomalies envoyé exprès (python -m vigie.sources.anomalies) a-t-il fini où il devait ?

    python -m vigie.traitements.anomalies

Le programme des sources note chaque envoi, avec sa partition, sa position Kafka, son code attendu et son destin, dans
<VIGIE_DONNEES>/<VIGIE_JEU>/journaux/anomalies_injectees.csv. Ce travail relit le dernier lot de ce journal (même heure
d'envoi) et cherche chaque message dans Silver, avec le réglage en service, par sa position :
- destin « quarantaine... » : une ligne de silver.quarantaine (topic activites.brutes) à cette position, avec le code
  attendu parmi ses motifs, et aucune ligne valide ;
- destin « insérée... » : une ligne de silver.activites à cette position, avec le code attendu parmi ses avertissements
  s'il y en a un, et rien en quarantaine ;
- second envoi d'un doublon : rien à cette position, et une seule ligne de silver.activites pour son identifiant.

Les mesures vont dans anomalies.json (clés anomalies_*). Seuls des nombres et des types d'anomalie sont affichés, jamais
une valeur, un identifiant ou un pseudonyme. Rend 0 si tout est à sa place, 3 sinon, 2 si le journal manque ou si la
lecture échoue.
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
import traceback
from collections import Counter
from pathlib import Path

from vigie import config

TOPIC = "activites.brutes"
POSITION = ("kafka_partition", "kafka_offset")


def fichier_journal() -> Path:
    return config.dossier_donnees() / config.jeu() / "journaux" / "anomalies_injectees.csv"


def dernier_lot(chemin: Path) -> list[dict]:
    """Envois du dernier lot du journal (même heure d'envoi), ceux dont Kafka a confirmé la position."""
    with chemin.open(encoding="utf-8", newline="") as flux:
        lignes = [ligne for ligne in csv.DictReader(flux) if ligne.get("kafka_partition") and ligne.get("kafka_offset")]
    if not lignes:
        return []
    dernier = max(ligne["envoye_le"] for ligne in lignes)
    return [ligne for ligne in lignes if ligne["envoye_le"] == dernier]


def destin(ligne: dict) -> str:
    """quarantaine, silver ou ecarte (second envoi d'un doublon), d'après le destin écrit par le programme des sources."""
    texte = ligne["destin_attendu"]
    if texte.startswith("quarantaine"):
        return "quarantaine"
    if texte.startswith("insérée"):
        return "silver"
    return "ecarte"


def juger(lot: list[dict], valides: dict, quarantaine: dict, par_identifiant: dict) -> tuple[int, Counter]:
    """Python pur. `valides` : {(partition, position): avertissements} ; `quarantaine` : {(partition, position): motifs} ;
    `par_identifiant` : {id_evenement: lignes de silver.activites}. Rend (envois à leur place, écarts par type)."""
    conformes, ecarts = 0, Counter()
    for ligne in lot:
        position, code = (int(ligne["kafka_partition"]), int(ligne["kafka_offset"])), ligne["code_attendu"]
        voulu = destin(ligne)
        if voulu == "quarantaine":
            bon = position in quarantaine and code in quarantaine[position] and position not in valides
        elif voulu == "silver":
            bon = position in valides and (not code or code in valides[position]) and position not in quarantaine
        else:
            bon = position not in valides and position not in quarantaine and par_identifiant.get(ligne["id_evenement"]) == 1
        if bon:
            conformes += 1
        else:
            ecarts[ligne["type_anomalie"]] += 1
    return conformes, ecarts


def lire_silver(spark, lot: list[dict], reglage: str) -> tuple[dict, dict, dict]:
    from pyspark.sql import functions as F

    from vigie.traitements import commun as c

    positions = spark.createDataFrame([(int(ligne["kafka_partition"]), int(ligne["kafka_offset"])) for ligne in lot],
                                      "kafka_partition INT, kafka_offset BIGINT").distinct()
    silver = c.lire(spark, "silver", "activites", reglage)
    valides = {(r.kafka_partition, r.kafka_offset): list(r.avertissements or [])
               for r in silver.join(positions, list(POSITION)).select(*POSITION, "avertissements").collect()}
    quarantaine = {}
    if c.existe(spark, "silver", "quarantaine", reglage):
        lus = c.lire(spark, "silver", "quarantaine", reglage).where(F.col("topic") == TOPIC)
        quarantaine = {(r.kafka_partition, r.kafka_offset): list(r.motifs or [])
                       for r in lus.join(positions, list(POSITION)).select(*POSITION, "motifs").collect()}
    identifiants = sorted({ligne["id_evenement"] for ligne in lot if destin(ligne) == "ecarte" and ligne["id_evenement"]})
    par_identifiant = {}
    if identifiants:
        par_identifiant = {r.id_evenement: r["count"] for r in
                           silver.where(F.col("id_evenement").isin(identifiants)).groupBy("id_evenement").count().collect()}
    return valides, quarantaine, par_identifiant


def main(argv=None) -> int:
    argparse.ArgumentParser(prog="anomalies", description=__doc__.splitlines()[0]).parse_args(argv)
    chemin = fichier_journal()
    if not chemin.exists():
        print(f"{chemin} absent : aucun lot d'anomalies envoyé (python -m vigie.sources.anomalies)")
        return 2
    lot = dernier_lot(chemin)
    if not lot:
        print("journal des anomalies sans envoi confirmé par Kafka : rien à vérifier")
        return 2
    try:
        from vigie.traitements import commun as c
        spark = c.session("anomalies")
        reglage = c.version_active("traitements")
        conformes, ecarts = juger(lot, *lire_silver(spark, lot, reglage))
    except Exception:  # noqa: BLE001 - une lecture en échec donne le code 2, avec sa trace
        traceback.print_exc()
        return 2
    attendus = Counter(destin(ligne) for ligne in lot)
    config.ecrire_mesures("anomalies", {
        "anomalies_nb_verifies": len(lot), "anomalies_nb_conformes": conformes, "anomalies_nb_ecarts": sum(ecarts.values()),
        "anomalies_nb_quarantaine": attendus["quarantaine"], "anomalies_nb_inserees": attendus["silver"],
        "anomalies_nb_ecartees": attendus["ecarte"]})
    print(f"lot d'anomalies ({reglage}) : {conformes} envoi(s) sur {len(lot)} à leur place "
          f"({attendus['quarantaine']} en quarantaine, {attendus['silver']} gardés, {attendus['ecarte']} doublon(s) écarté(s))")
    if ecarts:
        print(f"écarts par type d'anomalie : {json.dumps(dict(sorted(ecarts.items())), ensure_ascii=False)}")
        return 3
    return 0


if __name__ == "__main__":
    sys.exit(main())
