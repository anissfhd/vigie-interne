"""DAG Airflow : structure, issues simulées, durées et paramètres ; opérateur TravailVigie contre un vrai lanceur.

Airflow n'est pas installé ici : tests/orchestration_faux_airflow.py l'imite, règles de déclenchement comprises.
"""
import contextlib
import functools
import io
import json
import os
import re
import threading
import time
import unittest
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import orchestration_faux_airflow as faux
import orchestration_lanceur_essai as essai
from orchestration_lanceur_essai import JETON, LanceurEssai

faux.installer()
import vigie_operateurs as vo  # noqa: E402 : après l'installation du faux Airflow

from airflow.exceptions import AirflowException, AirflowFailException, AirflowSkipException  # noqa: E402

from vigie import lanceur, travail  # noqa: E402

RACINE = Path(__file__).resolve().parent.parent
CATALOGUE = json.loads((RACINE / "conf" / "travaux.json").read_text(encoding="utf-8"))["travaux"]
ORDRES = {
    "vigie_quotidien": ["verifier_prealables", "bronze", "silver", "porte", "variables", "notation", "gold",
                        "publication", "maintenance", "gardien"],
    "vigie_entrainement": ["verifier_prealables", "etiquettes", "variables", "parite", "apprentissage", "promotion",
                           "notation", "gold", "publication", "gardien"],
    "vigie_evaluation": ["verifier_prealables", "etiquettes", "evaluation", "publication", "gardien"],
    "vigie_rejeu": ["verifier_prealables", "silver", "porte", "variables", "apprentissage", "promotion", "notation",
                    "gold", "comparaison", "gardien"],
    "vigie_bascule": ["verifier_prealables", "bascule", "publication", "gardien"],
}
EXEMPLES = {"derogation": "écart connu, voir ticket 12", "reglage": "v1", "vers": "v1", "forcer": False}


def importer(mode=None) -> dict:
    with mock.patch.dict(os.environ, {"VIGIE_MODE": mode} if mode else {}):
        if not mode:
            os.environ.pop("VIGIE_MODE", None)
        return faux.importer_dags()


def travaux(dag):
    return [t for t in dag.tasks if isinstance(t, vo.TravailVigie)]


class Structure(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dags = importer()

    def test_dags_attendus_dans_l_ordre(self):
        self.assertEqual(set(self.dags), set(ORDRES))
        for dag_id, attendu in ORDRES.items():
            self.assertEqual(faux.ordre(self.dags[dag_id]), attendu, dag_id)

    def test_gardien_depend_de_toutes_les_taches(self):
        for dag in self.dags.values():
            gardien = dag.taches["gardien"]
            self.assertEqual(gardien.upstream_task_ids, set(dag.taches) - {"gardien"}, dag.dag_id)
            self.assertEqual([t.task_id for t in dag.leaves], ["gardien"])
            self.assertEqual((gardien.trigger_rule, gardien.retries), ("one_failed", 0))

    def test_reglages_communs(self):
        for dag in self.dags.values():
            self.assertIs(dag.reste["catchup"], False)
            self.assertEqual(dag.reste["max_active_runs"], 1)
            self.assertIs(dag.reste["is_paused_upon_creation"], False, "en pause, un déclenchement attendrait")
            self.assertIsNotNone(dag.reste["start_date"].tzinfo)
            self.assertIn("vigie", dag.reste["tags"])
            self.assertTrue(dag.reste["doc_md"].strip())
            self.assertIn("forcer", dag.params)

    def test_planifies_en_mode_complet_seulement(self):
        for mode in (None, "leger"):
            self.assertEqual({d.schedule for d in importer(mode).values()}, {None}, mode)
        complet = importer("complet")
        self.assertEqual(complet["vigie_quotidien"].schedule, "0 2 * * *")
        self.assertEqual(complet["vigie_entrainement"].schedule, "0 12 * * 0")
        for dag_id in ("vigie_evaluation", "vigie_rejeu", "vigie_bascule"):
            self.assertIsNone(complet[dag_id].schedule, dag_id)

    def test_pool_et_delais(self):
        for dag in self.dags.values():
            for tache in dag.tasks:
                if isinstance(tache, vo.TravailVigie):
                    self.assertEqual(tache.pool, "spark", tache.task_id)
                    limite = timedelta(minutes=CATALOGUE[tache.travail]["minutes"])
                    # le lanceur arrête le travail le premier, puis il faut lire sa fin
                    self.assertGreaterEqual(tache.execution_timeout, limite + timedelta(seconds=60), tache.task_id)
                    self.assertEqual(tache.retry_delay, timedelta(minutes=2))
                else:
                    self.assertEqual(tache.pool, "default_pool", tache.task_id)

    def test_minutes_egales_au_catalogue(self):
        self.assertEqual(vo.MINUTES, {nom: d["minutes"] for nom, d in CATALOGUE.items()})

    def test_tous_les_travaux_servent_sauf_l_effacement(self):
        """L'effacement ne passe jamais par Airflow : l'identifiant finirait dans les journaux."""
        utilises = {t.travail for dag in self.dags.values() for t in travaux(dag)}
        # panne : bilan de la panne provoquée, lancé seulement par tests/integration/chaine.sh
        # temps_cube : temps de réponse du cube pour le rapport (chapitre 8), lancé seulement par chaine.sh lui aussi
        # anomalies : le lot de messages défectueux envoyé par la chaîne a-t-il fini à sa place ? chaine.sh seulement
        self.assertEqual(utilises, set(CATALOGUE) - {"effacement", "panne", "temps_cube", "anomalies"})

    def test_evaluation_a_part_et_sans_reprise(self):
        for dag_id, dag in self.dags.items():
            noms = {t.travail for t in travaux(dag)}
            self.assertEqual("evaluation" in noms, dag_id == "vigie_evaluation", dag_id)
        evaluation = self.dags["vigie_evaluation"].taches["evaluation"]
        self.assertEqual(evaluation.retries, 0, "une seconde lecture du test serait comptée")
        self.assertFalse({"promotion", "bascule"} & set(self.dags["vigie_evaluation"].taches))

    def test_parametres_permis_par_le_catalogue(self):
        for dag in self.dags.values():
            for params in (dag.params, {**dag.params, **{k: v for k, v in EXEMPLES.items() if k in dag.params}}):
                for tache in travaux(dag):
                    rendus = {k: v for k, v in faux.rendre(tache.parametres, params).items() if v not in (None, "")}
                    permis = CATALOGUE[tache.travail]["parametres"]
                    self.assertEqual(lanceur.Lanceur.arguments(SimpleNamespace(catalogue=CATALOGUE), tache.travail,
                                                               rendus), [f"--{k}={v}" for k, v in sorted(rendus.items())])
                    self.assertTrue(set(rendus) <= set(permis), (dag.dag_id, tache.task_id))

    def test_porte_decide_et_signale_la_source_muette(self):
        porte = self.dags["vigie_quotidien"].taches["porte"]
        self.assertTrue(porte.verdict)
        self.assertEqual(porte.silence_max, 3)
        self.assertEqual(porte.parametres, {"derogation": "{{ params.derogation }}"})
        self.assertTrue(self.dags["vigie_rejeu"].taches["porte"].verdict)
        self.assertEqual(self.dags["vigie_quotidien"].taches["maintenance"].trigger_rule, "all_done")

    def test_durees_au_pire(self):
        """La limite de chaque DAG couvre le pire cas, reprises comprises, et le commentaire du fichier dit vrai."""
        for dag_id, dag in self.dags.items():
            pire = faux.duree_au_pire(dag)
            self.assertLessEqual(pire, dag.dagrun_timeout, dag_id)
            self.assertLess(dag.dagrun_timeout - pire, timedelta(hours=1), dag_id)
            texte = (faux.DAGS / f"{dag_id}.py").read_text(encoding="utf-8")
            heures, minutes = map(int, re.search(r"pire cas[^:]*: (\d+) h (\d+)", texte).groups())
            self.assertEqual(pire, timedelta(hours=heures, minutes=minutes), dag_id)


class Simulation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dags = importer()

    def test_tout_va_bien(self):
        for dag in self.dags.values():
            etats, issue = faux.simuler(dag)
            self.assertEqual(issue, "success", dag.dag_id)
            self.assertEqual(etats["gardien"], "skipped")

    def test_aucun_echec_masque(self):
        for dag in self.dags.values():
            for nom in set(dag.taches) - {"gardien"}:
                self.assertEqual(faux.simuler(dag, {nom: "failed"})[1], "failed", (dag.dag_id, nom))

    def test_sans_gardien_la_maintenance_masquerait_les_echecs(self):
        dag = self.dags["vigie_quotidien"]
        masques = [n for n in set(dag.taches) - {"gardien"}
                   if faux.simuler(dag, {n: "failed"}, sans=("gardien",))[1] == "success"]
        self.assertEqual(len(masques), 8, sorted(masques))

    def test_porte_fermee(self):
        etats, issue = faux.simuler(self.dags["vigie_quotidien"], {"porte": "failed"})
        self.assertEqual(issue, "failed")
        for nom in ("variables", "notation", "gold", "publication"):
            self.assertEqual(etats[nom], "upstream_failed", nom)
        self.assertEqual(etats["maintenance"], "success", "purger reste une obligation quotidienne")

    def test_rien_de_nouveau(self):
        etats, issue = faux.simuler(self.dags["vigie_quotidien"], {"porte": "skipped"})
        self.assertEqual(issue, "success")
        for nom in ("variables", "notation", "gold", "publication"):
            self.assertEqual(etats[nom], "skipped", nom)
        self.assertEqual((etats["maintenance"], etats["gardien"]), ("success", "skipped"))

    def test_lanceur_absent(self):
        etats, issue = faux.simuler(self.dags["vigie_quotidien"],
                                    {"verifier_prealables": "failed", "maintenance": "failed"})
        self.assertEqual(issue, "failed")
        self.assertEqual({etats[n] for n in ORDRES["vigie_quotidien"][1:8]}, {"upstream_failed"})

    def test_rejeu_comparaison_refusee(self):
        etats, issue = faux.simuler(self.dags["vigie_rejeu"], {"comparaison": "failed"})
        self.assertEqual((issue, etats["gardien"]), ("failed", "failed"))


class Cles(unittest.TestCase):
    def test_cle_airflow_acceptee_par_le_lanceur(self):
        for run_id in ("manual__2026-12-21T10:00:00.123456+00:00", "scheduled__2026-12-21T02:00:00+00:00",
                       "essai avec espaces/et/barres", "x" * 400):
            cle = vo.cle_airflow("vigie_quotidien", "porte", run_id)
            self.assertIsNotNone(lanceur.CLE.fullmatch(cle), cle)
            self.assertTrue(cle.startswith("vigie_quotidien|porte|"))
        self.assertNotEqual(vo.cle_airflow("d", "t", "x" * 400), vo.cle_airflow("d", "t", "x" * 399 + "y"))

    def test_silences_comptes_par_execution(self):
        def t(cle, etat):
            return {"cle": cle, "etat": etat}
        historique = [t("d|porte|c", "rien_de_nouveau"), t("autre|porte|x", "reussi"), t("d|porte|b", "rien_de_nouveau"),
                      t("d|porte|b", "rien_de_nouveau"), t("d|porte|a", "reussi"), t("d|porte|0", "rien_de_nouveau")]
        self.assertEqual(vo.silences(historique, "d|porte|"), 2)
        self.assertEqual(vo.silences([t("d|porte|z", "en_cours")] + historique, "d|porte|"), 2)
        self.assertEqual(vo.silences([], "d|porte|"), 0)

    def test_gardien_nomme_les_etapes_en_echec(self):
        dag_run = SimpleNamespace(get_task_instances=lambda state: [SimpleNamespace(task_id="silver"),
                                                                    SimpleNamespace(task_id="bronze")])
        with self.assertRaisesRegex(AirflowFailException, "étapes en échec : bronze, silver"):
            vo.signaler_echecs(dag_run)


@unittest.skipUnless(essai.python_ok(), "Python introuvable pour lancer les faux travaux")
class Operateur(unittest.TestCase):
    """TravailVigie.execute contre un vrai lanceur, avec le faux travail."""

    def setUp(self):
        self.essai = LanceurEssai()
        self.addCleanup(self.essai.fermer)
        for cible in (mock.patch.dict(os.environ, {"URL_LANCEUR": self.essai.url, "JETON_LANCEUR": JETON}),
                      mock.patch.object(vo, "PAUSE_S", 0.05), mock.patch.object(vo, "ATTENTE_PLACE_S", 1),
                      mock.patch.object(vo, "TOLERANCE_PREALABLES_S", 0.5)):
            cible.start()
            self.addCleanup(cible.stop)

    def tache(self, nom="porte", reprises=2, parametres=None, **reste):
        with faux.DAG("dag_essai", default_args=vo.DEFAUTS, params={"code": "0", "forcer": False}) as dag:
            tache = vo.travail(nom, reprises, parametres, **reste)
        self.dag = dag
        return tache

    def executer(self, tache, run_id="manual__1", **params):
        params = {**self.dag.params, **params}
        tache.parametres = faux.rendre(tache.parametres, params)
        contexte = {"ti": SimpleNamespace(dag_id=self.dag.dag_id, task_id=tache.task_id, run_id=run_id),
                    "params": params}
        return tache.execute(contexte)

    def test_reussi_et_journal_recopie(self):
        tache = self.tache(parametres={"code": "0", "reglage": "v2"})
        with self.assertLogs("airflow.task.porte", "INFO") as journal:
            resultat = self.executer(tache)
        self.assertEqual(resultat["code_retour"], 0)
        texte = "\n".join(journal.output)
        self.assertIn("accepté par le lanceur", texte)
        self.assertIn("faux travail : fin, code 0", texte)
        self.assertIn("réglage v2", texte)

    def test_issues(self):
        cas = [({"code": "99"}, False, AirflowSkipException), ({"code": "2"}, True, AirflowFailException),
               ({"code": "7"}, True, AirflowException), ({"code": "2"}, False, AirflowException)]
        for rang, (parametres, verdict, attendue) in enumerate(cas):
            tache = self.tache(parametres=parametres, verdict=verdict)
            with self.assertLogs("airflow.task.porte", "INFO"), self.assertRaises(attendue) as erreur:
                self.executer(tache, run_id=f"manual__{rang}")
            if attendue is AirflowException:
                self.assertNotIsInstance(erreur.exception, (AirflowFailException, AirflowSkipException), parametres)

    def test_refus_sans_reprise(self):
        tache = self.tache(parametres={"pirate": "1"})
        with self.assertRaisesRegex(AirflowFailException, "non permis"):
            self.executer(tache)
        self.assertEqual(self.essai.lanceur.liste(), [])

    def test_lanceur_injoignable_avec_reprise(self):
        lent = functools.partial(travail.Client, tolerance=0.5)
        with mock.patch.dict(os.environ, {"URL_LANCEUR": "http://127.0.0.1:9"}), \
                mock.patch.object(vo.client_lanceur, "Client", lent):
            with self.assertRaisesRegex(AirflowException, "injoignable") as erreur:
                self.executer(self.tache())
        self.assertNotIsInstance(erreur.exception, AirflowFailException)

    def test_reprise_ne_relance_pas_un_travail_reussi(self):
        tache = self.tache(parametres={"code": "0"})
        with self.assertLogs("airflow.task.porte", "INFO"):
            premier = self.executer(tache)
        with self.assertLogs("airflow.task.porte", "INFO") as journal:
            second = self.executer(tache)
        self.assertEqual(premier["id"], second["id"])
        self.assertIn("déjà réussi", "\n".join(journal.output))
        self.assertEqual(len(self.essai.lanceur.liste()), 1)
        with self.assertLogs("airflow.task.porte", "INFO"):
            force = self.executer(tache, forcer=True)
        self.assertNotEqual(force["id"], premier["id"])

    def test_reprise_retrouve_le_travail_en_cours(self):
        """L'essai précédent est mort côté Airflow, mais son travail tourne encore : on le suit au lieu d'en lancer
        un second."""
        tache = self.tache(parametres={"attendre": "reprise"})
        cle = vo.cle_airflow(self.dag.dag_id, tache.task_id, "manual__1")
        ancien = travail.Client(self.essai.url, JETON).soumettre("porte", {"attendre": "reprise"}, cle).travail
        threading.Timer(0.3, self.essai.signaler, args=("reprise",)).start()
        with self.assertLogs("airflow.task.porte", "INFO") as journal:
            resultat = self.executer(tache)
        self.assertEqual(resultat["id"], ancien["id"])
        self.assertIn("déjà en cours", "\n".join(journal.output))
        self.assertEqual(len(self.essai.lanceur.liste()), 1)

    def test_valeur_vide_non_transmise(self):
        tache = self.tache(parametres={"derogation": "{{ params.derogation }}", "code": "0"})
        with self.assertLogs("airflow.task.porte", "INFO"):
            resultat = self.executer(tache, derogation="")
        self.assertNotIn("derogation", self.essai.lanceur.etat(resultat["id"])["commande"])

    def test_arret_par_airflow_arrete_le_travail(self):
        tache = self.tache(parametres={"attendre": "jamais"})
        erreurs = []

        def lancer():
            try:
                self.executer(tache)
            except Exception as erreur:  # noqa: BLE001 : on garde l'exception pour la vérifier
                erreurs.append(erreur)

        with self.assertLogs("airflow.task.porte", "INFO"):
            fil = threading.Thread(target=lancer)
            fil.start()
            fin = time.monotonic() + 30
            while tache._ident is None and time.monotonic() < fin:  # le travail est lancé et connu de la tâche
                time.sleep(0.02)
            tache.on_kill()
            fil.join(30)
        self.assertEqual(self.essai.lanceur.liste()[0]["etat"], "annule")
        self.assertEqual(len(erreurs), 1)
        self.assertIsInstance(erreurs[0], AirflowException)

    def test_source_muette(self):
        tache = self.tache(parametres={"code": "{{ params.code }}"}, verdict=True, silence_max=3)
        modele = dict(tache.parametres)

        def passage(run_id, code):
            tache.parametres = dict(modele)
            with self.assertLogs("airflow.task.porte", "INFO"):
                return self.executer(tache, run_id=run_id, code=code)

        for run_id in ("a", "b"):
            with self.assertRaises(AirflowSkipException):
                passage(run_id, "99")
        with self.assertRaisesRegex(AirflowFailException, "source muette : porte n'a rien trouvé de neuf 3 fois"):
            passage("c", "99")
        passage("d", "0")
        with self.assertRaises(AirflowSkipException):
            passage("e", "99")

    def test_verifier_prealables(self):
        with faux.DAG("dag_connu") as connu:
            vo.travail("porte", 0)
            vo.travail("bronze", 0)
        with contextlib.redirect_stdout(io.StringIO()) as sortie:
            self.assertEqual(vo.verifier_lanceur(dag=connu), ["bronze", "porte"])
        self.assertIn("lanceur prêt", sortie.getvalue())
        with faux.DAG("dag_inconnu") as inconnu:
            vo.travail("notation", 0)
        with self.assertRaisesRegex(AirflowFailException, "travaux inconnus du lanceur.*notation"):
            vo.verifier_lanceur(dag=inconnu)
        with mock.patch.dict(os.environ, {"JETON_LANCEUR": "faux-jeton-" + "z" * 32}):
            with self.assertRaisesRegex(AirflowFailException, "jeton refusé"):
                vo.verifier_lanceur(dag=connu)
        with mock.patch.dict(os.environ, {"URL_LANCEUR": "http://127.0.0.1:9"}):
            with self.assertRaises(AirflowException) as erreur:
                vo.verifier_lanceur(dag=connu)
        self.assertNotIsInstance(erreur.exception, AirflowFailException)


if __name__ == "__main__":
    unittest.main()
