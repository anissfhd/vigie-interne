"""DAG vigie_quotidien : traitement en lot de la journée, de Bronze jusqu'à la publication pour Superset.

Chaque jour à 2 h en mode complet, à la main en mode leger (`airflow dags trigger vigie_quotidien`). Chaque travail
traite ce qui est arrivé depuis son dernier passage : la date logique d'Airflow n'a aucun lien avec le temps métier.

- La porte qualité décide : porte fermée (code 2), les étapes suivantes sont bloquées et l'ancienne publication reste en
  service ; rien de nouveau (code 99), elles sont sautées et l'exécution réussit. Rien de nouveau trois fois de suite
  (VIGIE_SILENCE_MAX) devient un échec « source muette ».
- Une dérogation se donne au déclenchement : `{"derogation": "format accepté, voir ticket 12"}` (10 à 200 caractères).
- La maintenance (conservation, nettoyage des tables Delta) s'exécute toujours : purger est une obligation quotidienne.
- `gardien` met l'exécution en échec dès qu'une étape a échoué ; sans lui, la maintenance réussie masquerait l'échec.
- `{"forcer": true}` relance les travaux déjà réussis de la même exécution (après « Clear »).
"""
from datetime import timedelta

from airflow import DAG
from airflow.utils.trigger_rule import TriggerRule

from vigie_operateurs import DEBUT, DEFAUTS, enchainer, horaire, prealables, silence_max, travail

with DAG(
    dag_id="vigie_quotidien",
    description="Bronze, Silver, porte qualité, variables, notation, Gold, publication, maintenance",
    schedule=horaire("0 2 * * *"),
    start_date=DEBUT,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=15),  # pire cas, toutes reprises comprises : 14 h 01 (testé)
    default_args=DEFAUTS,
    params={"derogation": "", "forcer": False},
    is_paused_upon_creation=False,  # en pause, un déclenchement à la main attendrait sans fin
    tags=["vigie", "lot"],
    doc_md=__doc__,
) as dag:
    enchainer([
        prealables(),
        travail("bronze", 2),
        travail("silver", 2),
        travail("porte", 2, {"derogation": "{{ params.derogation }}"}, verdict=True, silence_max=silence_max()),
        travail("variables", 1),
        travail("notation", 1),
        travail("gold", 1),
        travail("publication", 2),
        travail("maintenance", 1, trigger_rule=TriggerRule.ALL_DONE),
    ])
