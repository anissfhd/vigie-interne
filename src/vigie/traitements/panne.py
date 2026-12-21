"""Bilan de la panne provoquée (chaîne complète, étape 5) : pertes et doublons entre Kafka, Bronze, Silver et score.

Lancement : python -m vigie.traitements.panne   (par le lanceur : ./vigie.sh travail panne)

Pendant qu'un générateur envoie l'activité d'une matinée métier, tests/integration/chaine.sh relève les positions de fin
des topics, laisse le flux lire 90 s de messages de cette fenêtre, tue spark-flux (SIGKILL) en plein travail, note le délai
de l'alerte VigieFluxMuet, relance le conteneur, arrête le générateur, attend que le flux ait tout rattrapé, puis relève
de nouveau les positions. Il écrit le tout dans preuves/panne/essai.json.
Tous les messages d'activité compris entre les deux relevés ont été envoyés pendant l'essai. Ce travail les suit par
leur position Kafka, sans jamais rien afficher d'autre que des nombres :

- perte : un message de Kafka absent de Bronze, une ligne de Bronze absente de Silver (activités et quarantaine), une
  activité de Silver absente des scores du flux ;
- doublon : une position présente plus d'une fois dans Bronze, dans Silver ou dans les scores du flux ; pour le topic
  des alertes, un même message (alerte, action, gravité) envoyé deux fois, doublon attendu et reconnu par son identifiant.

Les mesures vont dans preuves/mesures/panne.json (clés panne_*), ou essai_panne.json (clés essai_panne_*) avec le jeu
d'essai dans le dossier preuves du projet : config.ecrire_mesures le décide. Rend 3 si une perte ou un doublon est
trouvé dans le lac, ce que la garantie « exactement une fois » des requêtes continues interdit, et 2 si le décompte
lui-même a échoué ou s'il n'y a aucun message dans la fenêtre (une preuve vide ne prouve rien).
"""
from __future__ import annotations

import argparse
import json
import sys
import traceback
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vigie import config
from vigie.traitements import commun as c

ACTIVITES, ALERTES = "activites.brutes", "alertes.menaces"
POSITION = ("kafka_partition", "kafka_offset")


def fichier_essai() -> Path:
    return config.dossier_preuves() / "panne" / "essai.json"


def lire_essai(chemin: Path) -> dict:
    essai = json.loads(chemin.read_text(encoding="utf-8"))
    for cle in ("avant", "apres"):
        if ACTIVITES not in essai.get(cle, {}):
            raise ValueError(f"{chemin} : positions « {cle} » du topic {ACTIVITES} absentes")
    return essai


def bornes(essai: dict, topic: str) -> dict[int, tuple[int, int]]:
    """Par partition, [début, fin) des positions écrites pendant l'essai (fin exclue)."""
    avant, apres = essai["avant"].get(topic, {}), essai["apres"].get(topic, {})
    return {int(p): (int(avant.get(p, 0)), int(fin)) for p, fin in apres.items() if int(fin) > int(avant.get(p, 0))}


def dans_fenetre(df: DataFrame, fenetre: dict[int, tuple[int, int]], partition: str = "kafka_partition",
                 position: str = "kafka_offset") -> DataFrame:
    condition = None
    for p, (debut, fin) in fenetre.items():
        une = (F.col(partition) == p) & (F.col(position) >= debut) & (F.col(position) < fin)
        condition = une if condition is None else condition | une
    return df.where(condition) if condition is not None else df.limit(0)


def lire_kafka(spark: SparkSession, topic: str, fenetre: dict[int, tuple[int, int]]) -> DataFrame:
    """Messages du topic écrits pendant l'essai (lecture en lot, bornée par les deux relevés)."""
    if not fenetre:
        return spark.createDataFrame([], "kafka_partition INT, kafka_offset BIGINT, valeur STRING")
    debut = {topic: {str(p): d for p, (d, _) in fenetre.items()}}
    fin = {topic: {str(p): f for p, (_, f) in fenetre.items()}}
    # « assign » et non « subscribe » : avec subscribe, Spark exige des positions pour toutes les partitions du topic, alors
    # qu'une partition sans message pendant l'essai n'a rien à lire (startOffsetDoesNotMatchAssigned).
    return (spark.read.format("kafka").option("kafka.bootstrap.servers", config.kafka())
            .option("assign", json.dumps({topic: sorted(fenetre)}))
            .option("startingOffsets", json.dumps(debut)).option("endingOffsets", json.dumps(fin))
            .option("failOnDataLoss", "true").load()
            .select(F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                    F.col("value").cast("string").alias("valeur")))


def doublons(df: DataFrame, colonnes=POSITION) -> int:
    """Lignes en trop : toutes les lignes moins les valeurs distinctes."""
    return df.count() - df.select(*colonnes).distinct().count()


def absentes(df: DataFrame, reference: DataFrame, colonnes=POSITION) -> int:
    """Positions de df absentes de reference."""
    return df.select(*colonnes).distinct().join(reference.select(*colonnes).distinct(), list(colonnes), "left_anti").count()


def compter(spark: SparkSession, essai: dict, reglage: str) -> dict:
    fenetre = bornes(essai, ACTIVITES)
    kafka = lire_kafka(spark, ACTIVITES, fenetre).persist()
    bronze = dans_fenetre(c.lire(spark, "bronze", "activites"), fenetre).persist()
    silver = dans_fenetre(c.lire(spark, "silver", "activites", reglage), fenetre).select(*POSITION).persist()
    quarantaine = (dans_fenetre(c.lire(spark, "silver", "quarantaine", reglage).where(F.col("topic") == ACTIVITES), fenetre)
                   .select(*POSITION) if c.existe(spark, "silver", "quarantaine", reglage)
                   else spark.createDataFrame([], "kafka_partition INT, kafka_offset BIGINT"))
    scores = (dans_fenetre(c.lire(spark, "gold", "scores_flux", reglage), fenetre).select(*POSITION).persist()
              if c.existe(spark, "gold", "scores_flux", reglage)
              else spark.createDataFrame([], "kafka_partition INT, kafka_offset BIGINT"))
    try:
        mesures = {
            "nb_messages": kafka.count(),
            "nb_bronze": bronze.count(), "nb_silver": silver.count(), "nb_quarantaine": quarantaine.count(),
            "nb_scores": scores.count(),
            "perdus_bronze": absentes(kafka, bronze),
            "perdus_silver": absentes(bronze, silver.unionByName(quarantaine)),
            "perdus_score": absentes(silver, scores),
            "doublons_bronze": doublons(bronze), "doublons_silver": doublons(silver), "doublons_score": doublons(scores),
        }
    finally:
        for df in (kafka, bronze, silver, scores):
            df.unpersist()
    fenetre_alertes = bornes(essai, ALERTES)
    alertes = lire_kafka(spark, ALERTES, fenetre_alertes).select(
        F.get_json_object("valeur", "$.id_alerte").alias("id_alerte"), F.get_json_object("valeur", "$.action").alias("action"),
        F.get_json_object("valeur", "$.gravite").alias("gravite"))
    mesures["nb_alertes_messages"] = alertes.count()
    mesures["nb_alertes_en_double"] = doublons(alertes, ("id_alerte", "action", "gravite"))
    mesures["nb_perdus"] = mesures["perdus_bronze"] + mesures["perdus_silver"] + mesures["perdus_score"]
    mesures["nb_doublons"] = mesures["doublons_bronze"] + mesures["doublons_silver"] + mesures["doublons_score"]
    return mesures


def main(argv=None) -> int:
    argparse.ArgumentParser(prog="panne", description=__doc__.splitlines()[0]).parse_args(argv)
    chemin = fichier_essai()
    if not chemin.exists():
        print(f"{chemin} absent : la panne provoquée n'a pas eu lieu (étape 5 de tests/integration/chaine.sh)")
        return 2
    try:
        essai = lire_essai(chemin)
        spark = c.session("panne")
        reglage = c.version_active("traitements")
        mesures = compter(spark, essai, reglage)
    except Exception:  # noqa: BLE001 - une lecture en échec donne le code 2, avec sa trace
        traceback.print_exc()
        return 2
    if not mesures["nb_messages"]:
        print("bilan sans objet : aucun message d'activité entre les deux relevés (le générateur n'envoyait rien)")
        return 2
    for cle in ("delai_alerte_s", "duree_panne_s"):
        if isinstance(essai.get(cle), (int, float)):
            mesures[cle] = {"valeur": essai[cle], "decimales": 0, "unite": "s"}
    if "delai_alerte_s" in mesures:
        mesures["flux_delai_alerte_s"] = mesures.pop("delai_alerte_s")
    config.ecrire_mesures("panne", {f"panne_{cle}": valeur for cle, valeur in mesures.items()})
    resume = {k: (v["valeur"] if isinstance(v, dict) else v) for k, v in sorted(mesures.items())}
    print(f"panne provoquée ({reglage}) : {json.dumps(resume, sort_keys=True)}")
    return 3 if mesures["nb_perdus"] or mesures["nb_doublons"] else 0


if __name__ == "__main__":
    sys.exit(main())
