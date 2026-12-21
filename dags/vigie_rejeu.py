"""DAG vigie_rejeu : rejeu Kappa, lancé à la main. Kafka est relu depuis le début avec le nouveau réglage.

Silver est recalculé depuis Kafka (pas depuis Bronze), puis la porte qualité, les variables, l'apprentissage, la
promotion, la notation et Gold, tous avec le même réglage ; `comparaison` contrôle enfin le résultat (code 2 si un
contrôle bloquant est faux). Rien ne change en service, ni le réglage ni le modèle : la promotion choisit le candidat
du nouveau réglage sans l'inscrire, et la notation note avec le modèle que la bascule mettra en service avec le réglage
(ce candidat s'il bat la règle simple, sinon la règle). La bascule est un autre DAG, vigie_bascule.

Déclenchement : `{"reglage": "v2"}` (défaut), et `{"derogation": "..."}` si la porte doit accepter un écart connu.
"""
from datetime import timedelta

from airflow import DAG

from vigie_operateurs import DEBUT, DEFAUTS, enchainer, prealables, travail

REGLAGE = {"reglage": "{{ params.reglage }}"}

with DAG(
    dag_id="vigie_rejeu",
    description="Rejeu Kappa depuis Kafka avec un autre réglage, puis comparaison",
    schedule=None,
    start_date=DEBUT,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=14),  # pire cas : 13 h 11 (testé)
    default_args=DEFAUTS,
    params={"reglage": "v2", "derogation": "", "forcer": False},
    is_paused_upon_creation=False,
    tags=["vigie", "rejeu"],
    doc_md=__doc__,
) as dag:
    enchainer([
        prealables(),
        travail("silver", 2, {**REGLAGE, "depuis": "kafka"}),
        travail("porte", 2, {**REGLAGE, "derogation": "{{ params.derogation }}"}, verdict=True),
        travail("variables", 1, REGLAGE),
        travail("apprentissage", 0, REGLAGE),
        travail("promotion", 0, REGLAGE, verdict=True),
        travail("notation", 1, REGLAGE),
        travail("gold", 1, REGLAGE),
        travail("comparaison", 0, verdict=True),
    ])
