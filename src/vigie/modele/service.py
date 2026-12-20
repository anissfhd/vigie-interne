"""Modèle en service et notation des variables. Le lot (notation) et le flux (score) passent tous deux par ici.

Contrat avec l'apprentissage : le modèle enregistré dans MLflow est un PipelineModel de Spark ML qui lit les colonnes
profil.VARIABLES (DOUBLE) et produit la colonne `probability` ; la probabilité de la classe 1 est le score.
Ses étiquettes de version MLflow donnent `seuil`, `seuil_critique` et `version_variables` (v1 ou v2).
Sans modèle en service (« regle »), le score vaut 0 et seules les règles de conformité signalent.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from vigie.traitements import commun

NOM_MODELE = "vigie-detecteur"
EXPERIENCE = "vigie-menaces"
REGLE = "regle"


@dataclass(frozen=True)
class EnService:
    version_modele: str            # « regle » ou numéro de version MLflow, en texte
    reglage: str                   # réglage des variables attendu par le modèle
    seuil: float                   # score à partir duquel le motif score_modele est posé
    seuil_critique: float
    modele: object = None          # PipelineModel, ou None pour la règle


def regle(reglage: str = "v1") -> EnService:
    return EnService(REGLE, reglage, math.inf, math.inf, None)


def charger(reglage: str = "v1", version: str | None = None) -> EnService:
    """Version donnée, sinon celle de supervision.versions_actives (domaine « modele »)."""
    version = version or commun.version_active("modele")
    if version == REGLE:
        return regle(reglage)
    import mlflow
    import mlflow.spark

    etiquettes = mlflow.MlflowClient().get_model_version(NOM_MODELE, version).tags
    if etiquettes.get("version_variables", reglage) != reglage:
        raise RuntimeError(f"le modèle {version} attend les variables {etiquettes['version_variables']}, pas {reglage}")
    modele = mlflow.spark.load_model(f"models:/{NOM_MODELE}/{version}")
    return EnService(str(version), reglage, float(etiquettes["seuil"]), float(etiquettes["seuil_critique"]), modele)


def noter(variables: DataFrame, en_service: EnService) -> DataFrame:
    """Les mêmes colonnes, plus `score` (DOUBLE, entre 0 et 1)."""
    if en_service.modele is None:
        return variables.withColumn("score", F.lit(0.0))
    from pyspark.ml.functions import vector_to_array

    colonnes = variables.columns
    sortie = en_service.modele.transform(variables)
    return sortie.select(*colonnes, vector_to_array("probability")[1].cast("double").alias("score"))
