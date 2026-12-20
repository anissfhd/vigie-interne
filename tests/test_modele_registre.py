"""Suivi MLflow du modèle, avec un dossier local : sessions, exécutions terminées, versions d'une session, alias et seuils.

Sauté sans MLflow ni PySpark (étape Python des essais). Le cycle complet est dans tests/spark/test_modele_cycle.py.
"""
import importlib.util
import math
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest import mock

try:
    import mlflow
except ImportError:
    mlflow = None
if importlib.util.find_spec("pyspark") is None:  # vigie.modele.service, d'où viennent les noms, importe pyspark
    mlflow = None


@unittest.skipIf(mlflow is None, "MLflow ou PySpark absent")
class TestRegistre(unittest.TestCase):
    def setUp(self):
        dossier = Path(tempfile.mkdtemp(prefix="vigie_mlflow_"))
        self.addCleanup(shutil.rmtree, dossier, True)
        environnement = mock.patch.dict(os.environ, {"MLFLOW_TRACKING_URI": (dossier / "suivi").as_uri(),
                                                     "VIGIE_LAC": (dossier / "lac").as_uri()})
        environnement.start()
        self.addCleanup(environnement.stop)
        from vigie.modele import registre
        self.registre = registre

    def test_seuils_et_emplacement(self):
        seuils = {1: 0.97, 5: 0.5, 20: math.inf}
        self.assertEqual(self.registre.seuils_version({"seuils": self.registre.ecrire_seuils(seuils)}), seuils)
        self.assertIsNone(self.registre.emplacement_artefacts())
        with mock.patch.dict(os.environ, {"VIGIE_LAC": "s3a://lac"}):
            self.assertEqual(self.registre.emplacement_artefacts(), "s3://lac/mlflow/vigie-menaces")

    def test_sessions_versions_et_alias(self):
        r = self.registre
        experience = r.experience()
        self.assertEqual(r.experience(), experience)
        anciennes, recente = r.nouvelle_session("v1"), r.nouvelle_session("v1")
        self.assertRegex(recente, r"^\d{8}T\d{6}Z-v1-[0-9a-f]{6}$")
        for session, statut in ((anciennes, "FINISHED"), (recente, "FAILED")):
            with mlflow.start_run(experiment_id=experience, tags={"genre": "session", "session": session, "reglage": "v1"}):
                pass
            if statut == "FAILED":
                r.client().set_terminated(r.executions("session", session=session)[0].info.run_id, "FAILED")
        self.assertEqual(r.derniere_session("v1"), anciennes)  # une session échouée n'est jamais reprise
        self.assertIsNone(r.derniere_session("v2"))
        self.assertEqual(len(r.executions("session", reglage="v1")), 2)

        client = r.client()
        client.create_registered_model(r.NOM_MODELE)
        for session in (anciennes, recente, anciennes):
            client.create_model_version(r.NOM_MODELE, "file:///inexistant", tags={"session": session, "algorithme": "x"})
        self.assertEqual([str(v.version) for v in r.versions(anciennes)], ["1", "3"])  # entier ou texte selon la base
        self.assertIsNone(r.version_alias(r.CHAMPION))
        r.poser_alias(r.CHAMPION, "3")
        r.etiqueter_version("3", {"decision": "promu"})
        self.assertEqual(r.version_alias(r.CHAMPION), "3")
        self.assertEqual(r.version("3").tags["decision"], "promu")


if __name__ == "__main__":
    unittest.main()
