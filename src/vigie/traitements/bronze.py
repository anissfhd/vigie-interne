"""Bronze : copie exacte des topics Kafka dans le lac, sans aucune règle. Les activités y restent chiffrées.

Trois requêtes, chacune avec son point de reprise :
- bronze_activites : activites.brutes -> bronze.activites ;
- bronze_cdc : cdc.public.employes et cdc.public.habilitations -> bronze.cdc_rh ;
- bronze_postes : ref.postes -> bronze.postes.

La sortie Delta native écrit chaque lot une seule fois, même après une panne : Delta garde, dans le même engagement que les
données, l'identifiant de la requête et le numéro du lot. Lecture depuis le début du topic, et `failOnDataLoss` vrai : un
message expiré avant d'être copié arrête la requête au lieu de disparaître sans bruit.

`python -m vigie.traitements.bronze` est le travail « bronze » : les mêmes requêtes en availableNow (tout ce qui est
dans Kafka au départ, puis arrêt), puis le relevé des positions atteintes dans supervision.cibles. Silver doit aller
jusque-là avant que la porte qualité accepte de juger.
"""
from __future__ import annotations

import argparse
import json
import sys
import traceback

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from vigie import config
from vigie.traitements import commun

# requête -> (topics lus, table Bronze)
FLUX = {
    "bronze_activites": (("activites.brutes",), "activites"),
    "bronze_cdc": (("cdc.public.employes", "cdc.public.habilitations"), "cdc_rh"),
    "bronze_postes": (("ref.postes",), "postes"),
}
# Messages lus au plus par micro-lot : borne la mémoire d'un lot, surtout pendant le premier rattrapage.
LIMITES = {"bronze_activites": {"leger": 100_000, "complet": 200_000}, "bronze_cdc": 50_000, "bronze_postes": 10_000}
DELAIS = {"bronze_activites": "10 seconds", "bronze_cdc": "5 seconds", "bronze_postes": "30 seconds"}
BATTEMENT_MAX_S = 120  # au-delà, un flux qui ne bat plus est considéré comme arrêté


def limite(nom: str) -> int:
    valeur = LIMITES[nom]
    return valeur.get(config.mode(), valeur["leger"]) if isinstance(valeur, dict) else valeur


def en_bronze(flux: DataFrame) -> DataFrame:
    """Colonnes de Kafka renommées comme dans schemas.BRONZE. Silver lit aussi Kafka avec cette fonction (--depuis kafka)."""
    return (flux.select(
        F.col("topic"), F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
        F.col("key").cast("string").alias("kafka_cle"), F.col("value").alias("valeur"),
        F.col("timestamp").alias("kafka_horodatage"))
        .withColumn("ingere_le", F.current_timestamp())
        .withColumn("jour_ingestion", F.to_date("ingere_le")))


def lire_kafka(spark: SparkSession, topics, nb_max: int) -> DataFrame:
    flux = (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", config.kafka())
            .option("subscribe", ",".join(topics))
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "true")
            .option("maxOffsetsPerTrigger", str(nb_max))
            .load())
    return en_bronze(flux)


def requete(spark: SparkSession, nom: str, declencheur: dict) -> StreamingQuery:
    """Démarre une requête de copie. `declencheur` : {"availableNow": True} en lot, {"processingTime": ...} en continu."""
    topics, table = FLUX[nom]
    destination = commun.creer(spark, "bronze", table)
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", nom)  # un groupe FAIR par requête
    return (lire_kafka(spark, topics, limite(nom)).writeStream
            .format("delta").outputMode("append").queryName(nom)
            .option("checkpointLocation", commun.point_reprise(nom))
            .partitionBy("jour_ingestion")
            .trigger(**declencheur)
            .start(destination))


def requetes(spark: SparkSession) -> list[StreamingQuery]:
    """Les trois requêtes continues. L'appelant (le flux) tient commun.verrou(<nom de la requête>) pendant toute leur vie :
    un verrou pris ici serait pris une seconde fois par lui, sur une autre connexion, et refusé."""
    return [requete(spark, nom, {"processingTime": DELAIS[nom]}) for nom in FLUX]


# --- Travail en lot ------------------------------------------------------------------------------------------------------

def flux_actif(nom: str) -> bool:
    """Vrai si la requête continue de ce nom tourne : battement récent dans supervision.flux_etat."""
    if not config.suivi_actif():
        return False
    return bool(commun.executer(
        "analytics", "SELECT 1 FROM supervision.flux_etat WHERE flux = %s AND etat = 'actif' "
                     "AND battement_le > now() - make_interval(secs => %s)", (nom, BATTEMENT_MAX_S)))


def copier(spark: SparkSession, nom: str) -> bool:
    """Une requête en availableNow, sous verrou. Faux si un autre programme écrit déjà cette table."""
    try:
        with commun.verrou(nom):
            requete(spark, nom, {"availableNow": True}).awaitTermination()
            return True
    except commun.Occupe:
        if flux_actif(nom):
            print(f"{nom} : la requête continue tourne déjà et copie ce topic ; rien à faire ici")
            return True
        print(f"{nom} : verrou déjà pris par un autre programme, copie abandonnée", file=sys.stderr)
        return False


def noter_ecritures(spark: SparkSession, table: str, depuis: int | None) -> None:
    """Note dans supervision.ecritures_tables chaque version Delta écrite par la copie (la sortie native ne le fait pas)."""
    if not config.suivi_actif():
        return
    historique = (spark.sql(f"DESCRIBE HISTORY delta.`{commun.chemin('bronze', table)}`")
                  .where(F.col("version") > (-1 if depuis is None else depuis))
                  .select("version", "operationMetrics").collect())
    for ligne in historique:
        commun.noter_ecriture("bronze", table, ligne["version"], int((ligne["operationMetrics"] or {}).get("numOutputRows", 0)))


def relever_cibles(spark: SparkSession) -> dict[str, int]:
    """Prochaine position à lire de chaque partition copiée, inscrite dans supervision.cibles pour la porte qualité."""
    positions: dict[str, int] = {}
    for _, table in FLUX.values():
        if commun.existe(spark, "bronze", table):
            positions.update(commun.positions(commun.lire(spark, "bronze", table)))
    if config.suivi_actif():
        commun.executer("analytics", "INSERT INTO supervision.cibles (positions) VALUES (%s::jsonb)",
                        (json.dumps(positions, sort_keys=True),))
    return positions


def mesurer(spark: SparkSession) -> dict[str, int]:
    mesures = {f"bronze_nb_{table}": commun.lire(spark, "bronze", table).count()
               for _, table in FLUX.values() if commun.existe(spark, "bronze", table)}
    config.ecrire_mesures("bronze", mesures)
    return mesures


def main(argv=None) -> int:
    argparse.ArgumentParser(prog="bronze", description="Copie dans Bronze tout ce que Kafka contient au départ, puis s'arrête.").parse_args(argv)
    spark = commun.session("bronze")
    try:
        for nom, (_, table) in FLUX.items():
            avant = commun.version_actuelle(spark, "bronze", table)
            if not copier(spark, nom):
                return 2
            noter_ecritures(spark, table, avant)
        cibles = relever_cibles(spark)
        mesures = mesurer(spark)
    except Exception:  # noqa: BLE001 - une requête en échec donne le code 2, avec sa trace
        traceback.print_exc()
        return 2
    print(f"bronze : {json.dumps(mesures, sort_keys=True)} ; positions atteintes {json.dumps(cibles, sort_keys=True)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
