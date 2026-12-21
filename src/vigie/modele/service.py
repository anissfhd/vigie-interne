"""Modèle en service et notation des variables. Le lot (notation) et le flux (score) passent tous deux par ici.

Contrat avec l'apprentissage : le modèle enregistré dans MLflow est un PipelineModel de Spark ML qui lit les colonnes
profil.VARIABLES (DOUBLE) et produit la colonne `probability` ; la probabilité de la classe 1 est le score.
Ses étiquettes de version MLflow donnent `seuil`, `seuil_critique` et `version_variables` (v1 ou v2).

Sans modèle en service (« regle »), c'est la règle simple évaluée avec les modèles qui note (note modele.md, section
8.4 : si aucun modèle ne la bat, elle reste en service) : score de periodes.score_regle, seuils fixés sur la validation
par l'apprentissage (exécution « regle » de la session). La session est celle de la dernière décision de mise en
service pour ce réglage : la règle qui a été comparée aux modèles. Avant toute décision, ses seuils sont infinis : le
motif score_modele n'apparaît jamais et seules les règles de conformité signalent.
"""
from __future__ import annotations

import math
from dataclasses import dataclass

from pyspark.sql import DataFrame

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
    modele: object = None          # PipelineModel, ou None pour la règle simple


def regle(reglage: str = "v1", seuil: float = math.inf, seuil_critique: float = math.inf) -> EnService:
    """La règle simple ; sans seuils, elle ne pose jamais le motif score_modele."""
    return EnService(REGLE, reglage, seuil, seuil_critique, None)


def seuils_regle(reglage: str) -> tuple[float, float]:
    """(seuil, seuil_critique) de la règle simple pour ce réglage : ceux de l'exécution « regle » de la session de la
    dernière décision de mise en service (exécution « promotion » terminée). L'infini sans décision. Lecture seule."""
    import mlflow

    client = mlflow.MlflowClient()
    experience = client.get_experiment_by_name(EXPERIENCE)
    if experience is None:
        return math.inf, math.inf

    def derniere(filtre: str):
        trouvees = client.search_runs([experience.experiment_id], filtre, order_by=["attributes.start_time DESC"],
                                      max_results=1)
        return trouvees[0] if trouvees else None

    decision = derniere(f"tags.genre = 'promotion' and tags.reglage = '{reglage}' and attributes.status = 'FINISHED'")
    if decision is None:
        return math.inf, math.inf
    execution = derniere(f"tags.genre = 'regle' and tags.session = '{decision.data.tags['session']}'")
    if execution is None:
        return math.inf, math.inf
    return float(execution.data.tags["seuil"]), float(execution.data.tags["seuil_critique"])


def charger(reglage: str = "v1", version: str | None = None) -> EnService:
    """Version donnée, sinon celle de supervision.versions_actives (domaine « modele »)."""
    version = version or commun.version_active("modele")
    if version == REGLE:
        return regle(reglage, *seuils_regle(reglage))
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
        from vigie.modele.periodes import score_regle

        return variables.withColumn("score", score_regle())
    from pyspark.ml.functions import vector_to_array

    colonnes = variables.columns
    sortie = en_service.modele.transform(variables)
    return sortie.select(*colonnes, vector_to_array("probability")[1].cast("double").alias("score"))
