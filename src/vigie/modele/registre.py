"""Suivi MLflow du modèle : expérience, sessions d'apprentissage, versions enregistrées, alias et lectures du test.

Une session d'apprentissage est une exécution parente (étiquette genre = session). Ses essais (genre = essai), la règle
simple (genre = regle), la décision de mise en service (genre = promotion) et chaque lecture du test (genre = lecture_test)
sont des exécutions de la même expérience, reliées par l'étiquette `session`. Le registre garde le meilleur modèle de
chaque algorithme ; les étiquettes de version portent le seuil et tout ce que la notation doit savoir.

L'adresse de MLflow vient de MLFLOW_TRACKING_URI : la base PostgreSQL « mlflow » dans les conteneurs, un dossier local
(file:...) dans les tests. Le serveur MLflow n'est jamais nécessaire.
"""
from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from urllib.parse import urlparse

from mlflow import MlflowClient
from mlflow.exceptions import MlflowException

from vigie import config
from vigie.modele.service import EXPERIENCE, NOM_MODELE

# Alias du registre. candidat : meilleur modèle de la dernière session examinée, avec ses étiquettes decision et
# motif_decision (lues par la bascule). champion : dernier modèle promu, en service seulement si son réglage l'est
# (une promotion de la v2 pendant le rejeu Kappa n'entre en service qu'avec la bascule).
CANDIDAT, CHAMPION = "candidat", "champion"
MAX_RESULTATS = 1000


def client() -> MlflowClient:
    return MlflowClient()


def maintenant() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def emplacement_artefacts() -> str | None:
    """s3://<seau>/mlflow/<expérience> quand le lac est sur MinIO. Avec un accès direct à la base, MLflow mettrait sinon
    les fichiers sur le disque du conteneur, et spark-flux ne pourrait pas relire le modèle (note plateforme.md, section 8)."""
    lac = urlparse(config.lac())
    return f"s3://{lac.netloc}/mlflow/{EXPERIENCE}" if lac.scheme in ("s3", "s3a") else None


def experience() -> str:
    """Identifiant de l'expérience vigie-menaces, créée au premier appel, et rendue active : une exécution imbriquée
    sans expérience précisée irait sinon dans l'expérience par défaut, pas dans celle de sa parente."""
    import mlflow

    c = client()
    trouvee = c.get_experiment_by_name(EXPERIENCE)
    if trouvee is None:
        try:
            c.create_experiment(EXPERIENCE, artifact_location=emplacement_artefacts())
        except MlflowException:  # créée entre-temps par un autre programme
            pass
        trouvee = c.get_experiment_by_name(EXPERIENCE)
    mlflow.set_experiment(experiment_id=trouvee.experiment_id)
    return trouvee.experiment_id


def nouvelle_session(reglage: str) -> str:
    """Identifiant lisible et trié dans le temps : 20261220T174005Z-v1-3fa2c1."""
    return f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{reglage}-{uuid.uuid4().hex[:6]}"


def executions(genre: str, session: str | None = None, reglage: str | None = None, terminees: bool = False) -> list:
    """Exécutions d'un genre, de la plus récente à la plus ancienne. `terminees` écarte celles qui ont échoué."""
    filtre = [f"tags.genre = '{genre}'"]
    filtre += [f"tags.session = '{session}'"] if session else []
    filtre += [f"tags.reglage = '{reglage}'"] if reglage else []
    filtre += ["attributes.status = 'FINISHED'"] if terminees else []
    return list(client().search_runs([experience()], " and ".join(filtre), order_by=["attributes.start_time DESC"],
                                     max_results=MAX_RESULTATS))


def derniere_session(reglage: str) -> str | None:
    sessions = executions("session", reglage=reglage, terminees=True)
    return sessions[0].data.tags["session"] if sessions else None


def versions(session: str) -> list:
    """Versions enregistrées pendant une session, de la plus ancienne à la plus récente. Le filtre sur l'étiquette se fait
    ici : toutes les bases de MLflow ne savent pas filtrer les versions par étiquette."""
    try:
        toutes = client().search_model_versions(f"name = '{NOM_MODELE}'")
    except MlflowException:
        return []
    return sorted((v for v in toutes if v.tags.get("session") == session), key=lambda v: int(v.version))


def version(numero: str):
    return client().get_model_version(NOM_MODELE, str(numero))


def version_alias(alias: str) -> str | None:
    try:
        return str(client().get_model_version_by_alias(NOM_MODELE, alias).version)
    except MlflowException:
        return None


def poser_alias(alias: str, numero: str) -> None:
    client().set_registered_model_alias(NOM_MODELE, alias, str(numero))


def etiqueter_version(numero: str, etiquettes: dict) -> None:
    for cle, valeur in etiquettes.items():
        client().set_model_version_tag(NOM_MODELE, str(numero), cle, str(valeur))


def seuils_version(etiquettes: dict) -> dict[int, float]:
    """Seuils de validation par budget, gardés en JSON dans l'étiquette `seuils` : {budget : seuil}."""
    return {int(k): float(v) for k, v in json.loads(etiquettes["seuils"]).items()}


def ecrire_seuils(seuils: dict[int, float]) -> str:
    return json.dumps({str(k): repr(float(v)) for k, v in sorted(seuils.items())})


def lire_json(execution_id: str, fichier: str) -> dict:
    """Fichier JSON joint à une exécution (decision_promotion.json, decoupage.json)."""
    import mlflow.artifacts

    return mlflow.artifacts.load_dict(f"runs:/{execution_id}/{fichier}")
