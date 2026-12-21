"""Imitation minimale d'Airflow 2.10, pour importer les DAG du projet et simuler leurs états sans conteneur.

Règles de déclenchement, d'après airflow/ti_deps/deps/trigger_rule_dep.py (2.10.5) :
  all_success : upstream_failed si une tâche amont a échoué, sinon skipped si une est sautée ;
  all_done    : s'exécute toujours quand l'amont est fini ;
  one_failed  : s'exécute si une tâche amont a échoué, sinon skipped.
État de l'exécution (DagRun.update_state) : échec si une feuille est failed ou upstream_failed, sinon succès.
"""
import enum
import importlib
import logging
import re
import sys
import types
from datetime import timedelta
from pathlib import Path

DAGS = Path(__file__).resolve().parent.parent / "dags"
ECHEC = {"failed", "upstream_failed"}


class DAG:
    courant = None

    def __init__(self, dag_id, *, default_args=None, dagrun_timeout=None, schedule=None, params=None, **reste):
        self.dag_id, self.default_args, self.dagrun_timeout = dag_id, dict(default_args or {}), dagrun_timeout
        self.schedule, self.params, self.reste = schedule, dict(params or {}), reste
        self.taches = {}

    def __enter__(self):
        DAG.courant = self
        return self

    def __exit__(self, *_):
        DAG.courant = None

    @property
    def tasks(self):
        return list(self.taches.values())

    @property
    def leaves(self):
        return [t for t in self.taches.values() if not t.downstream_task_ids]


def _liste(x):
    return list(x) if isinstance(x, (list, tuple)) else [x]


class BaseOperator:
    template_fields = ()

    def __init__(self, *, task_id, trigger_rule="all_success", retries=None, retry_delay=None,
                 execution_timeout=None, pool="default_pool", owner=None, **reste):
        self.dag = DAG.courant
        if self.dag is None:
            raise RuntimeError("tâche créée hors d'un DAG")
        defauts = self.dag.default_args
        self.task_id, self.trigger_rule, self.pool = task_id, str(trigger_rule), pool
        self.retries = defauts.get("retries", 0) if retries is None else retries
        self.retry_delay = retry_delay or defauts.get("retry_delay", timedelta(seconds=300))
        self.execution_timeout = execution_timeout or defauts.get("execution_timeout")
        self.owner = owner or defauts.get("owner", "airflow")
        self.reste = reste
        self.upstream_task_ids, self.downstream_task_ids = set(), set()
        self.log = logging.getLogger(f"airflow.task.{task_id}")
        if task_id in self.dag.taches:
            raise ValueError(f"tâche en double : {task_id}")
        self.dag.taches[task_id] = self

    def __rshift__(self, autres):
        for autre in _liste(autres):
            self.downstream_task_ids.add(autre.task_id)
            autre.upstream_task_ids.add(self.task_id)
        return autres

    def __rrshift__(self, autres):
        for autre in _liste(autres):
            autre >> self
        return self

    def on_kill(self):
        pass


class PythonOperator(BaseOperator):
    def __init__(self, *, python_callable, **reste):
        super().__init__(**reste)
        self.python_callable = python_callable


class TriggerRule(str, enum.Enum):
    ALL_SUCCESS = "all_success"
    ALL_DONE = "all_done"
    ONE_FAILED = "one_failed"

    def __str__(self):
        return self.value


def installer():
    """Installe les faux modules airflow.* et rend le dossier dags importable, comme dans le conteneur."""
    def module(nom, **contenu):
        m = types.ModuleType(nom)
        m.__dict__.update(contenu)
        sys.modules[nom] = m

    class AirflowException(Exception):
        pass

    class AirflowFailException(AirflowException):
        pass

    class AirflowSkipException(AirflowException):
        pass

    for paquet in ("airflow.models", "airflow.operators", "airflow.utils"):
        module(paquet)
    module("airflow", DAG=DAG)
    module("airflow.exceptions", AirflowException=AirflowException, AirflowFailException=AirflowFailException,
           AirflowSkipException=AirflowSkipException)
    module("airflow.models.baseoperator", BaseOperator=BaseOperator)
    module("airflow.operators.python", PythonOperator=PythonOperator)
    module("airflow.utils.trigger_rule", TriggerRule=TriggerRule)
    if str(DAGS) not in sys.path:
        sys.path.insert(0, str(DAGS))


def importer_dags() -> dict:
    """Importe à neuf chaque fichier DAG du dossier (sauf ceux de .airflowignore) ; rend {dag_id: DAG}."""
    installer()
    ignores = [re.compile(ligne) for ligne in (DAGS / ".airflowignore").read_text(encoding="ascii").splitlines()
               if ligne.strip() and not ligne.startswith("#")]
    dags = {}
    for fichier in sorted(DAGS.glob("*.py")):
        if any(motif.search(fichier.name) for motif in ignores):
            continue
        sys.modules.pop(fichier.stem, None)  # vigie_operateurs reste partagé, comme dans un même processus Airflow
        module = importlib.import_module(fichier.stem)
        trouves = [v for v in vars(module).values() if isinstance(v, DAG)]
        if len(trouves) != 1:
            raise AssertionError(f"{fichier.name} : {len(trouves)} DAG au lieu d'un")
        dags[trouves[0].dag_id] = trouves[0]
    return dags


def rendre(valeur, params: dict):
    """Rendu des modèles « {{ params.nom }} », le seul usage de Jinja dans les DAG du projet."""
    if isinstance(valeur, dict):
        return {cle: rendre(v, params) for cle, v in valeur.items()}
    if isinstance(valeur, str):
        return re.sub(r"\{\{\s*params\.(\w+)\s*\}\}", lambda m: str(params[m[1]]), valeur)
    return valeur


def simuler(dag, issues=None, sans=()):
    """États finaux. `issues` : {tâche: état} pour les tâches qui s'exécutent ; `sans` : tâches retirées du graphe.
    Le gardien échoue toujours quand il s'exécute."""
    issues = {"gardien": "failed", **(issues or {})}
    reste = {n: t for n, t in dag.taches.items() if n not in sans}
    etats = {}
    while len(etats) < len(reste):
        pretes = [t for n, t in reste.items() if n not in etats and t.upstream_task_ids - set(sans) <= etats.keys()]
        if not pretes:
            raise ValueError("cycle dans le graphe")
        for tache in pretes:
            amont = [etats[n] for n in tache.upstream_task_ids - set(sans)]
            impose = None
            if tache.trigger_rule == "all_success" and amont:
                impose = "upstream_failed" if ECHEC & set(amont) else "skipped" if "skipped" in amont else None
            elif tache.trigger_rule == "one_failed" and not ECHEC & set(amont):
                impose = "skipped"
            etats[tache.task_id] = impose or issues.get(tache.task_id, "success")
    feuilles = [etats[n] for n, t in reste.items() if not t.downstream_task_ids - set(sans)]
    return etats, "failed" if ECHEC & set(feuilles) else "success"


def duree_au_pire(dag) -> timedelta:
    """Plus long chemin du graphe, toutes reprises et attentes entre reprises comprises."""
    memo = {}

    def fin(nom):
        if nom not in memo:
            tache = dag.taches[nom]
            propre = tache.execution_timeout * (tache.retries + 1) + tache.retry_delay * tache.retries
            memo[nom] = propre + max((fin(a) for a in tache.upstream_task_ids), default=timedelta(0))
        return memo[nom]
    return max(fin(n) for n in dag.taches)


def ordre(dag) -> list[str]:
    """Tâches dans l'ordre du graphe (tri topologique, stable par nom)."""
    vues, rang = set(), []
    while len(rang) < len(dag.taches):
        pretes = sorted(n for n, t in dag.taches.items() if n not in vues and t.upstream_task_ids <= vues)
        if not pretes:
            raise ValueError("cycle dans le graphe")
        rang.append(pretes[0])
        vues.add(pretes[0])
    return rang
