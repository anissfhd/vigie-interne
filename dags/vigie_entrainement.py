"""DAG vigie_entrainement : apprentissage du modèle et mise en service, puis notation avec le modèle retenu.

Le dimanche à midi en mode complet, à la main en mode leger. Ordre du module modèle : étiquettes, variables,
apprentissage, promotion, notation par lot ; puis Gold et publication pour que Superset montre les nouvelles alertes.

- `parite` vérifie, avant d'apprendre, que le lot et le flux calculent les mêmes variables.
- `promotion` ne lit que les mesures de validation et décide seule de mettre le candidat en service.
- L'évaluation sur le test n'est pas ici : elle a son DAG, vigie_evaluation, lancé à la main, pour qu'aucune
  décision ne dépende du test.
- `gardien` met l'exécution en échec dès qu'une étape a échoué.
"""
from datetime import timedelta

from airflow import DAG

from vigie_operateurs import DEBUT, DEFAUTS, enchainer, horaire, prealables, travail

with DAG(
    dag_id="vigie_entrainement",
    description="Étiquettes, variables, parité, apprentissage, promotion, notation, Gold, publication",
    schedule=horaire("0 12 * * 0"),
    start_date=DEBUT,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=12),  # pire cas, toutes reprises comprises : 11 h 16 (testé)
    default_args=DEFAUTS,
    params={"forcer": False},
    is_paused_upon_creation=False,
    tags=["vigie", "modele"],
    doc_md=__doc__,
) as dag:
    enchainer([
        prealables(),
        travail("etiquettes", 2),
        travail("variables", 1),
        travail("parite", 0, verdict=True),
        travail("apprentissage", 0),
        travail("promotion", 0, verdict=True),
        travail("notation", 1),
        travail("gold", 1),
        travail("publication", 2),
    ])
