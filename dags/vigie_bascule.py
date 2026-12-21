"""DAG vigie_bascule : met en service un réglage (v2 après un rejeu réussi, ou v1 pour revenir en arrière).

Lancé à la main seulement : `{"vers": "v2"}` (défaut) ou `{"vers": "v1"}`. Le travail `bascule` vérifie lui-même ses
conditions (comparaison récente sans contrôle bloquant faux, dernier verdict conforme) et rend le code 2 s'il refuse :
pas de reprise automatique. Il inscrit avec le réglage le modèle qui le note : celui en service s'il lit ses variables,
sinon le candidat appris sur elles s'il bat la règle simple, sinon la règle. La publication envoie ensuite à Superset
les tables Gold du réglage mis en service.
"""
from datetime import timedelta

from airflow import DAG

from vigie_operateurs import DEBUT, DEFAUTS, enchainer, prealables, travail

with DAG(
    dag_id="vigie_bascule",
    description="Bascule du réglage en service, puis publication",
    schedule=None,
    start_date=DEBUT,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),  # pire cas : 1 h 41 (testé)
    default_args=DEFAUTS,
    params={"vers": "v2", "forcer": False},
    is_paused_upon_creation=False,
    tags=["vigie", "rejeu"],
    doc_md=__doc__,
) as dag:
    enchainer([
        prealables(),
        travail("bascule", 0, {"vers": "{{ params.vers }}"}, verdict=True),
        travail("publication", 2, {"reglage": "{{ params.vers }}"}),
    ])
