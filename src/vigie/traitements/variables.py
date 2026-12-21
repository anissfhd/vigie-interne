"""Variables du modèle par lot : gold.variables, et gold.profils d'où repart le flux.

Pour chaque employé, les événements de silver.activites passent dans profil.avancer dans l'ordre etat.cle_ordre, avec
l'état RH valable à leur date. C'est exactement ce que fait le flux (etat.Profileur), avec le même code : les variables
de l'apprentissage et celles du service ne peuvent pas diverger (décision D5).

Le profil de chaque employé après sa dernière ligne, et ses derniers identifiants, vont dans gold.profils. La coupure,
{"topic|partition": prochaine position}, dit où le flux reprend dans Kafka : il commence là où le lot s'est arrêté, sans
relire l'historique ni compter deux fois un événement.

    python -m vigie.traitements.variables --reglage v1
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, timezone

import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from vigie import config
from vigie.modele.bilan import Arret, lancer
from vigie.profil import CONTROLES, REGLAGES, VARIABLES, VERSION_PROFIL, avancer
from vigie.traitements import commun, etat, schemas

TOPIC = "activites.brutes"  # topic des activités (docs/CONTRAT.md) : silver.activites n'en garde que partition et position
# Colonnes de silver.activites recopiées telles quelles dans gold.variables.
GARDEES = ("id_evenement", "employe_pseudo", "horodatage", "jour", "mois", "type_evenement", "poste", "relation_poste",
           "origine", "kafka_partition", "kafka_offset", "statut_employe", "usb_autorise")
ENTREE = (*GARDEES, "ts", "extension", "est_admin")
PROFIL = ("profil_json", "derniers_ids")  # remplis sur la dernière ligne de chaque employé seulement


def lire_silver(spark: SparkSession, reglage: str) -> tuple[DataFrame, int]:
    """silver.activites figée à sa version actuelle : la coupure et les variables portent sur les mêmes lignes, même si
    Silver reçoit de nouvelles lignes pendant le calcul."""
    version = commun.version_actuelle(spark, "silver", "activites", reglage)
    if version is None:
        raise Arret(f"silver.activites{commun.suffixe('silver', 'activites', reglage)} n'existe pas encore")
    return commun.lire(spark, "silver", "activites", reglage, version), version


def enrichir(activites: DataFrame) -> DataFrame:
    """Ajoute l'état RH à la date de chaque événement et `ts`, l'instant métier en secondes depuis 1970."""
    spark = activites.sparkSession
    enrichis = commun.a_la_date(activites, commun.lire(spark, "silver", "employes"),
                                commun.lire(spark, "silver", "habilitations"))
    return enrichis.withColumn("ts", F.unix_seconds("horodatage"))


def schema_sortie(spark: SparkSession) -> T.StructType:
    """Colonnes de gold.variables, plus le profil final. Tout est permis à NULL ici : ecrire() vérifie ensuite les
    contraintes de la table."""
    table = spark.createDataFrame([], schemas.TABLES[("gold", "variables")][0]).schema
    champs = [T.StructField(c.name, c.dataType, True) for c in table]
    return T.StructType(champs + [T.StructField(nom, T.StringType(), True) for nom in PROFIL])


def profiler(reglage: str):
    """Fonction appliquée à chaque employé : ses événements dans l'ordre du flux, un identifiant déjà vu étant ignoré
    comme dans etat.Profileur. Elle rend les variables de chaque événement et, sur la dernière ligne, le profil final."""
    reglages, noms = REGLAGES[reglage], [*GARDEES, *VARIABLES, *CONTROLES, *PROFIL]

    def appliquer(lignes: pd.DataFrame) -> pd.DataFrame:
        profil, vus, deja_vus, sortie = None, [], set(), []
        for e in sorted(lignes.to_dict("records"), key=etat.cle_ordre):
            if e["id_evenement"] in deja_vus:
                continue
            profil, valeurs = avancer(profil, e, reglages)
            vus.append(e["id_evenement"])
            deja_vus.add(e["id_evenement"])
            sortie.append({**{c: e[c] for c in GARDEES}, **valeurs, "profil_json": None, "derniers_ids": None})
        if sortie:
            sortie[-1]["profil_json"] = etat.ecrire_json(profil)
            sortie[-1]["derniers_ids"] = etat.ecrire_json(vus[-etat.IDENTIFIANTS_GARDES:])
        return pd.DataFrame(sortie, columns=noms)

    return appliquer


def calculer(evenements: DataFrame, reglage: str) -> DataFrame:
    """Variables de chaque événement, employé par employé. Un employé tient en mémoire : quelques milliers de lignes."""
    return (evenements.select(*ENTREE).groupBy("employe_pseudo")
            .applyInPandas(profiler(reglage), schema_sortie(evenements.sparkSession)))


def profils(resultat: DataFrame, coupure: str, calcule_le: datetime) -> DataFrame:
    """Une ligne par employé au format de gold.profils, que le flux charge comme état de départ (etat.SCHEMA_AMORCE)."""
    return (resultat.where(F.col("profil_json").isNotNull())
            .select("employe_pseudo", F.lit(VERSION_PROFIL).alias("version"), "profil_json", "derniers_ids",
                    F.lit(coupure).alias("coupure"), F.lit(calcule_le).alias("calcule_le")))


def coupure(activites: DataFrame) -> dict[str, int]:
    """Prochaine position à lire dans Kafka, par partition, après la dernière ligne de Silver prise en compte."""
    return commun.positions(activites.withColumn("topic", F.lit(TOPIC)))


def executer(reglage: str) -> None:
    debut, spark = time.monotonic(), commun.session(f"variables-{reglage}")
    activites, version_silver = lire_silver(spark, reglage)
    positions = coupure(activites)
    if not positions:
        raise Arret("silver.activites est vide : aucune variable à calculer")
    resultat = calculer(enrichir(activites), reglage).persist(StorageLevel.DISK_ONLY)
    try:
        commun.ecrire(resultat, "gold", "variables", reglage)
        commun.ecrire(profils(resultat, etat.ecrire_json(positions), datetime.now(timezone.utc)), "gold", "profils", reglage)
        bilan = resultat.agg(
            F.count("*").alias("evenements"), F.sum("en_retard").alias("en_retard"),
            F.count("profil_json").alias("employes"), F.max(F.length("profil_json")).alias("profil_max"),
            F.percentile_approx(F.length("profil_json"), 0.5).alias("profil_median")).first()
    finally:
        resultat.unpersist()
    config.ecrire_mesures(f"variables_{reglage}", {
        f"variables_{reglage}_nb_evenements": int(bilan["evenements"]),
        f"variables_{reglage}_nb_employes": int(bilan["employes"]),
        f"variables_{reglage}_nb_en_retard": int(bilan["en_retard"] or 0),
        f"variables_{reglage}_profil_octets_max": int(bilan["profil_max"]),
        f"variables_{reglage}_profil_octets_median": int(bilan["profil_median"]),
        f"variables_{reglage}_version_silver": int(version_silver),
        f"variables_{reglage}_duree_s": round(time.monotonic() - debut, 1),
    })
    print(f"variables {reglage} : {bilan['evenements']} événements, {bilan['employes']} profils, coupure {positions}")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Variables du modèle par lot : gold.variables et gold.profils.")
    parser.add_argument("--reglage", choices=sorted(REGLAGES), help="réglage des heures ouvrées (défaut : celui en service)")
    arguments = parser.parse_args(argv)
    reglage = commun.reglage_demande(arguments.reglage)
    return lancer("variables", executer, reglage)


if __name__ == "__main__":
    sys.exit(main())
