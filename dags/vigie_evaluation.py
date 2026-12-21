"""DAG vigie_evaluation : mesure sur le test, lancée à la main, après la décision de promotion.

Le test ne sert qu'une fois (décision D9) : aucune reprise automatique, car une seconde lecture serait comptée et
signalée dans le rapport. Aucun autre DAG ne dépend de celui-ci. Réglage au déclenchement : `{"reglage": "v2"}`
(par défaut, celui en service).
"""
from datetime import timedelta

from airflow import DAG

from vigie_operateurs import DEBUT, DEFAUTS, enchainer, prealables, travail

with DAG(
    dag_id="vigie_evaluation",
    description="Évaluation sur le test, puis publication",
    schedule=None,
    start_date=DEBUT,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=4),  # pire cas : 3 h 20 (testé)
    default_args=DEFAUTS,
    params={"reglage": "", "forcer": False},
    is_paused_upon_creation=False,
    tags=["vigie", "modele"],
    doc_md=__doc__,
) as dag:
    enchainer([
        prealables(),
        travail("etiquettes", 2),  # les étiquettes du test, maintenant que sa période est rejouée et dans Silver
        travail("evaluation", 0, {"reglage": "{{ params.reglage }}"}, verdict=True),
        travail("publication", 2, {"reglage": "{{ params.reglage }}"}),
    ])
