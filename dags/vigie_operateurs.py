"""Lien entre Airflow et VigieInterne : le seul fichier qui connaît Airflow. Aucun calcul ici.

Chaque tâche Spark demande son travail au lanceur de spark-lots par HTTP (client vigie.travail) : ni docker.sock ni
SparkSubmitOperator (décision D10). Le pilote Spark tourne dans spark-lots, avec sa propre limite de mémoire ; Airflow
n'a ni les clés du lac ni le moyen de lancer autre chose que les travaux de conf/travaux.json.

Issue d'un travail dans Airflow :
  code 0                      tâche réussie
  code 99 (rien de nouveau)   tâche sautée : les étapes suivantes sont sautées aussi
  code 2 d'un verdict         échec sans reprise (porte fermée) : la relancer donnerait la même réponse
  autre échec, délai, arrêt   échec, reprise selon `retries` ; la clé de la demande (sans numéro d'essai) fait
                              retrouver un travail encore en cours au lieu d'en lancer un second
  demande refusée             échec sans reprise (nom, paramètre ou jeton faux)

Une tâche déjà réussie puis effacée dans l'interface (« Clear ») n'est pas relancée : même clé, le lanceur rend
l'ancien résultat et le journal le dit. Une nouvelle exécution du DAG relance tout (nouvelle clé) ; dans une exécution
déclenchée avec {"forcer": true}, « Clear » relance aussi les travaux réussis.

Ce fichier est écarté de la recherche des DAG par .airflowignore ; les DAG l'importent.
"""
from __future__ import annotations

import hashlib
import os
import re
import sys
from datetime import datetime, timedelta, timezone

from airflow.exceptions import AirflowException, AirflowFailException, AirflowSkipException
from airflow.models.baseoperator import BaseOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

try:
    from vigie import travail as client_lanceur
except ModuleNotFoundError:  # PYTHONPATH absent : compose.yaml monte le code du projet dans /opt/vigie/src
    sys.path.append(os.environ.get("VIGIE_SRC", "/opt/vigie/src"))
    from vigie import travail as client_lanceur

# Durée maximale de chaque travail côté lanceur, en minutes : copie de conf/travaux.json, qu'Airflow ne monte pas.
# tests/test_orchestration_dags.py vérifie que les deux listes sont égales.
MINUTES = {
    "bronze": 30, "silver": 60, "porte": 5, "etiquettes": 15, "variables": 60, "apprentissage": 150, "promotion": 20,
    "evaluation": 40, "notation": 40, "gold": 40, "publication": 15, "comparaison": 30, "bascule": 5, "parite": 20,
    "effacement": 40, "maintenance": 40, "panne": 20, "anomalies": 20, "temps_cube": 20,
}
MARGE = timedelta(minutes=5)  # le lanceur arrête un travail trop long le premier ; Airflow n'expire qu'après
ATTENTE_PLACE_S = 180         # lanceur occupé (travail lancé à la main) : attendre sa place, puis reprise d'Airflow
PAUSE_S = 5.0                 # intervalle entre deux lectures de l'état et du journal
TOLERANCE_PREALABLES_S = 20   # lanceur muet plus longtemps : verifier_prealables échoue, puis reprend
DEBUT = datetime(2025, 1, 1, tzinfo=timezone.utc)  # dans le passé : sans rattrapage, seule compte la prochaine date
DEFAUTS = {"owner": "vigie", "retry_delay": timedelta(minutes=2)}
CLE_INTERDITE = re.compile(r"[^A-Za-z0-9_.:+|\-]")


def horaire(cron: str) -> str | None:
    """Planifié en mode complet seulement : en mode leger, les services tournent par groupes, donc à la main."""
    return cron if os.environ.get("VIGIE_MODE") == "complet" else None


def cle_airflow(dag_id: str, task_id: str, run_id: str) -> str:
    """Clé de la demande, sans le numéro d'essai : une reprise retrouve le travail encore en cours au lieu de le doubler.
    Après un échec, la même clé relance bien un nouveau travail (le lanceur ne rend que les travaux en cours ou réussis)."""
    cle = CLE_INTERDITE.sub("_", f"{dag_id}|{task_id}|{run_id}")
    if len(cle) > 200:
        cle = cle[:183] + "|" + hashlib.sha256(cle.encode()).hexdigest()[:16]
    return cle


def silences(travaux: list[dict], prefixe: str) -> int:
    """Nombre d'exécutions du DAG d'affilée, de la plus récente à la plus ancienne, où la tâche n'a rien trouvé de neuf.
    `travaux` vient de l'historique du lanceur, le plus récent d'abord ; une exécution compte une fois, reprises
    comprises."""
    vues, nombre = set(), 0
    for travail in travaux:
        if not travail["cle"].startswith(prefixe) or travail["etat"] == "en_cours" or travail["cle"] in vues:
            continue
        if travail["etat"] != "rien_de_nouveau":
            break
        vues.add(travail["cle"])
        nombre += 1
    return nombre


def issue(travail: dict, verdict: bool = False, silence: int = 0, silence_max: int | None = None) -> dict:
    """Traduit l'état final d'un travail en issue Airflow. `silence` : passages « rien de nouveau » d'affilée,
    celui-ci compris."""
    etat, code = travail["etat"], travail.get("code_retour")
    if etat == "reussi":
        return {"id": travail["id"], "duree_s": travail["duree_s"], "code_retour": code}
    if etat == "rien_de_nouveau":
        if silence_max and silence >= silence_max:
            raise AirflowFailException(f"source muette : {travail['travail']} n'a rien trouvé de neuf {silence} fois "
                                       f"de suite (VIGIE_SILENCE_MAX={silence_max}) ; vérifier la collecte")
        raise AirflowSkipException(f"{travail['travail']} : rien de nouveau à traiter (code 99), "
                                   "les étapes suivantes sont sautées")
    if etat == "echoue" and code == 2 and verdict:
        raise AirflowFailException(f"{client_lanceur.resume(travail)} : verdict défavorable, pas de reprise "
                                   "automatique ; voir le journal ci-dessus")
    raise AirflowException(client_lanceur.resume(travail))


class TravailVigie(BaseOperator):
    """Demande un travail au lanceur, recopie son journal dans celui d'Airflow et rend son issue."""

    template_fields = ("parametres",)
    ui_color = "#d6e4f0"

    def __init__(self, *, travail: str, parametres: dict | None = None, verdict: bool = False,
                 silence_max: int | None = None, **reste):
        if travail not in MINUTES:
            raise ValueError(f"travail inconnu : {travail}")
        reste.setdefault("pool", "spark")  # une place : un seul travail Spark à la fois, tous DAG confondus
        reste.setdefault("execution_timeout", timedelta(minutes=MINUTES[travail]) + MARGE)
        super().__init__(**reste)
        self.travail, self.parametres, self.verdict = travail, dict(parametres or {}), verdict
        self.silence_max = silence_max
        self._client = self._ident = None

    def execute(self, context):
        ti = context["ti"]
        # Une valeur vide (paramètre du DAG non rempli) n'est pas transmise : le travail prend sa valeur par défaut.
        parametres = {nom: str(valeur) for nom, valeur in self.parametres.items() if valeur not in (None, "")}
        forcer = bool((context.get("params") or {}).get("forcer"))
        cle = cle_airflow(ti.dag_id, ti.task_id, ti.run_id)
        self._client = client_lanceur.Client(pause=PAUSE_S, dire=self.log.info)
        try:
            demande = self._client.soumettre(self.travail, parametres, cle, forcer=forcer,
                                             attente_place=ATTENTE_PLACE_S)
            self._ident = demande.travail["id"]
            if demande.nouveau:
                self.log.info("travail %s accepté par le lanceur : identifiant %s", self.travail, self._ident)
            elif demande.travail["etat"] == "reussi":
                self.log.info("déjà réussi le %s avec la même clé, non relancé : une nouvelle exécution du DAG le "
                              "relance, ou « Clear » dans une exécution déclenchée avec {\"forcer\": true} : %s",
                              demande.travail["fin"], client_lanceur.resume(demande.travail))
            else:
                self.log.info("travail déjà en cours avec la même clé, suivi repris : %s", self._ident)
            final = self._client.suivre(self._ident, ecrire=self.log.info)
            silence = 0
            if final["etat"] == "rien_de_nouveau" and self.silence_max:
                prefixe = cle_airflow(ti.dag_id, ti.task_id, "")  # mêmes DAG et tâche, toutes exécutions
                silence = silences(self._client.liste(derniers=200), prefixe)
        except client_lanceur.Refuse as erreur:
            raise AirflowFailException(str(erreur)) from erreur
        except client_lanceur.Injoignable as erreur:
            raise AirflowException(str(erreur)) from erreur
        self.log.info("%s", client_lanceur.resume(final))
        return issue(final, self.verdict, silence, self.silence_max)

    def on_kill(self):
        """Tâche arrêtée par Airflow (délai, effacement, arrêt) : le travail Spark s'arrête aussi."""
        if self._client and self._ident:
            try:
                self._client.annuler(self._ident, tolerance=10)
            except (client_lanceur.Refuse, client_lanceur.Injoignable) as erreur:
                self.log.warning("arrêt du travail %s impossible : %s", self._ident, erreur)


def travail(nom: str, reprises: int, parametres: dict | None = None, verdict: bool = False, **reste) -> TravailVigie:
    """Tâche nommée comme son travail. `verdict` : le code 2 est une décision du travail (contrôle non satisfait),
    pas une panne ; la relancer donnerait la même réponse."""
    return TravailVigie(task_id=nom, travail=nom, retries=reprises, parametres=parametres, verdict=verdict, **reste)


def silence_max() -> int:
    """Passages « rien de nouveau » d'affilée tolérés avant l'échec « source muette » (VIGIE_SILENCE_MAX, 3)."""
    valeur = os.environ.get("VIGIE_SILENCE_MAX", "3")
    return int(valeur) if valeur.isdigit() and int(valeur) > 0 else 3


def verifier_lanceur(dag=None, **_):
    """Le lanceur répond, accepte le jeton et connaît tous les travaux du DAG. Échoue vite et clairement ; les reprises
    laissent à spark-lots le temps de démarrer."""
    client = client_lanceur.Client(tolerance=TOLERANCE_PREALABLES_S)
    try:
        sante = client.sante()
        catalogue = client.catalogue()
    except client_lanceur.Refuse as erreur:
        raise AirflowFailException(str(erreur)) from erreur
    except client_lanceur.Injoignable as erreur:
        raise AirflowException(str(erreur)) from erreur
    voulus = sorted({t.travail for t in (dag.tasks if dag else []) if isinstance(t, TravailVigie)})
    absents = [nom for nom in voulus if nom not in catalogue]
    if absents:
        raise AirflowFailException("travaux inconnus du lanceur (conf/travaux.json) : " + ", ".join(absents))
    courant = sante.get("travail_en_cours")
    print(f"lanceur prêt, {len(catalogue)} travaux connus"
          + (f" ; occupé par {courant['travail']} ({courant['id']}) depuis {courant['debut']}" if courant else ""))
    return voulus


def prealables() -> PythonOperator:
    return PythonOperator(task_id="verifier_prealables", python_callable=verifier_lanceur, retries=3,
                          execution_timeout=timedelta(minutes=5))


def signaler_echecs(dag_run, **_):
    """Dernière tâche du DAG. Sans elle, une feuille « all_done » réussie (maintenance) masquerait un échec."""
    fautives = sorted(t.task_id for t in dag_run.get_task_instances(state=["failed"]))
    raise AirflowFailException("étapes en échec : " + (", ".join(fautives) or "voir le graphe"))


def enchainer(taches: list) -> PythonOperator:
    """Enchaîne les tâches dans l'ordre et ajoute le gardien, qui dépend de toutes."""
    for avant, apres in zip(taches, taches[1:]):
        avant >> apres
    gardien = PythonOperator(task_id="gardien", python_callable=signaler_echecs, trigger_rule=TriggerRule.ONE_FAILED,
                             retries=0, execution_timeout=timedelta(minutes=1))
    taches >> gardien
    return gardien
