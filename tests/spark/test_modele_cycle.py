"""Cycle du modèle sur le jeu d'essai, avec MLflow dans un dossier local et le PostgreSQL du workflow Essais.

Dans l'ordre : refus d'apprendre avec une étiquette connue trop tard, apprentissage, refus d'évaluer avant la décision,
promotion sans modèle en service, lecture unique du test, promotion face à un modèle en service, notation reproductible.
Les lignes ajoutées à supervision.versions_actives et supervision.ecritures_tables sont retirées à la fin.
"""
import json
import os
import sys
import unittest
from collections import Counter
from datetime import datetime
from pathlib import Path

from commun import charger_silver, lac_temporaire, session  # en premier : il prépare sys.path

import fabrique
from pyspark.sql import functions as F

from vigie import promotion
from vigie.modele import apprentissage, bilan, evaluation, mise_en_service, registre, service
from vigie.traitements import commun as lac
from vigie.traitements import notation, variables

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from outils.mesures_latex import formater  # noqa: E402

POSTGRES = bool(os.environ.get("VIGIE_PG_HOTE"))
PERIODES = {"apprentissage": (datetime(2010, 3, 1), datetime(2010, 5, 1)),  # conf/essai.json
            "validation": (datetime(2010, 5, 1), datetime(2010, 6, 1)), "test": (datetime(2010, 6, 8), datetime(2010, 7, 1))}


def val(mesures: dict) -> dict:
    return {cle: valeur for cle, valeur in mesures.items() if cle.startswith("val_")}


def contenu(df) -> Counter:
    """Lignes d'une table sans calcule_le, comparables d'une exécution à l'autre."""
    return Counter(tuple(tuple(v) if isinstance(v, list) else v for v in ligne) for ligne in df.drop("calcule_le").collect())


class TestCycleDuModele(unittest.TestCase):
    session = None

    @classmethod
    def setUpClass(cls):
        os.environ["VIGIE_SUIVI"] = "oui" if POSTGRES else "non"
        cls.dossier = lac_temporaire()
        os.environ["MLFLOW_TRACKING_URI"] = (cls.dossier / "mlflow").as_uri()
        os.environ["VIGIE_GRILLE"] = "minimale"
        os.environ.pop("VIGIE_BUDGET_ALERTES", None)
        cls.spark = session()
        cls.debut = lac.executer("analytics", "SELECT now()")[0][0] if POSTGRES else None
        charger_silver("v1", tables=("activites", "employes", "habilitations", "etiquettes"))
        if variables.main(["--reglage", "v1"]) != 0:
            raise AssertionError("variables a échoué")
        lignes, etiquettes = fabrique.silver_activites("v1"), fabrique.silver_etiquettes()
        cls.attendu = {}
        for nom, (du, au) in PERIODES.items():
            positifs = [e for e in etiquettes if du <= e["horodatage"] < au]
            cls.attendu[nom] = {"evenements": sum(du <= l["horodatage"] < au for l in lignes), "positifs": len(positifs),
                                "personnes": len({e["personne_pseudo"] for e in positifs})}

    @classmethod
    def tearDownClass(cls):
        if POSTGRES:
            lac.executer("analytics", "DELETE FROM supervision.versions_actives WHERE domaine = 'modele' AND active_depuis >= %s",
                         (cls.debut,))
            lac.executer("analytics", "DELETE FROM supervision.ecritures_tables WHERE ecrit_le >= %s", (cls.debut,))

    def setUp(self):
        if self.session is None and not self._testMethodName.startswith(("test_0", "test_1")):
            self.skipTest("pas de session d'apprentissage")

    def mesures(self, nom: str) -> dict:
        valeurs = json.loads((self.dossier / "preuves" / "mesures" / f"{nom}.json").read_text(encoding="utf-8"))
        for cle, valeur in valeurs.items():
            with self.subTest(mesure=cle):
                formater(valeur)  # accepté par le rapport : ni nan, ni infini, ni booléen
        return valeurs

    def decision(self) -> dict:
        execution = registre.executions("promotion", session=self.session)[0]
        return registre.lire_json(execution.info.run_id, "decision_promotion.json")

    def test_0_etiquette_connue_trop_tard(self):
        etiquettes = [dict(e) for e in fabrique.silver_etiquettes()]
        cible = next(e for e in etiquettes if PERIODES["apprentissage"][0] <= e["horodatage"] < PERIODES["apprentissage"][1])
        cible["date_connue"] = datetime(2010, 7, 15)  # après la mise en service du 8 juin
        schema = lac.schemas.TABLES[("silver", "etiquettes")][0]
        lac.ecrire(self.spark.createDataFrame(etiquettes, schema), "silver", "etiquettes")
        try:
            self.assertEqual(apprentissage.main(["--reglage", "v1"]), 2)
        finally:
            charger_silver("v1", tables=("etiquettes",))
        self.assertEqual(registre.executions("session"), [])

    def test_1_apprentissage(self):
        self.assertEqual(apprentissage.main(["--reglage", "v1"]), 0)
        session_id = registre.derniere_session("v1")
        type(self).session = session_id
        versions = registre.versions(session_id)
        self.assertEqual(sorted(v.tags["algorithme"] for v in versions), sorted(bilan.ALGORITHMES))
        for v in versions:
            t = v.tags
            self.assertEqual((t["version_variables"], t["budget_jour"], t["date_service"], t["session"]),
                             ("v1", "5", "2010-06-08", session_id))
            seuils = registre.seuils_version(t)
            self.assertEqual(sorted(seuils), list(bilan.BUDGETS))
            self.assertEqual((float(t["seuil"]), float(t["seuil_critique"])), (seuils[5], seuils[1]))
            self.assertEqual(t["schema_poids"], "personne")

        parent = registre.executions("session", session=session_id)[0]
        decoupage = registre.lire_json(parent.info.run_id, "decoupage.json")
        a, v = decoupage["apprentissage"], decoupage["validation"]
        self.assertTrue("2010-03-01" <= a["premier"] <= a["dernier"] < "2010-05-01", a)
        self.assertTrue("2010-05-01" <= v["premier"] <= v["dernier"] < "2010-06-01", v)
        self.assertLessEqual(a["etiquette_connue_au_plus_tard"], "2010-06-08")
        self.assertLessEqual(v["etiquette_connue_au_plus_tard"], "2010-06-08")
        self.assertEqual((a["positifs"], a["personnes"]), (self.attendu["apprentissage"]["positifs"],
                                                          self.attendu["apprentissage"]["personnes"]))
        self.assertEqual((v["evenements"], v["positifs"], v["personnes"]),
                         tuple(self.attendu["validation"][k] for k in ("evenements", "positifs", "personnes")))
        self.assertLess(a["lignes_apprises"], a["evenements"])  # mode léger : un négatif sur trois
        executions = registre.client().search_runs([registre.experience()], "")
        self.assertEqual([k for e in executions for k in e.data.metrics if k.startswith("test_")], [])

        en_essai = service.charger("v1", str(versions[0].version))  # contrat du service : le modèle relu note gold.variables
        notees = service.noter(lac.lire(self.spark, "gold", "variables").limit(500), en_essai)
        bornes = notees.agg(F.min("score"), F.max("score")).first()
        self.assertTrue(0.0 <= bornes[0] <= bornes[1] <= 1.0, bornes)

        lignes = lac.lire(self.spark, "gold", "mesures_modeles").where(F.col("session") == session_id)
        self.assertEqual({l[0] for l in lignes.select("periode").distinct().collect()}, {"validation"})
        principales = lignes.where((F.col("mesure") == "aucpr_journee") & F.col("budget").isNull() & F.col("scenario").isNull())
        self.assertEqual(sorted(l["algorithme"] for l in principales.collect()), sorted([*bilan.ALGORITHMES, bilan.REGLE]))
        mesures = self.mesures("apprentissage_v1")
        self.assertEqual(mesures["apprentissage_v1_session"], session_id)
        self.assertEqual(mesures["apprentissage_v1_nb_positifs"], self.attendu["apprentissage"]["positifs"])

    def test_2_evaluation_refusee_avant_la_decision(self):
        self.assertEqual(evaluation.main(["--reglage", "v1"]), 2)
        self.assertEqual(registre.executions("lecture_test"), [])

    def test_3_promotion_sans_modele_en_service(self):
        self.assertEqual(lac.version_active("modele"), "regle")
        self.assertEqual(mise_en_service.main(["--reglage", "v1"]), 0)
        d = self.decision()
        self.assertIsNone(d["en_service"])
        self.assertEqual((d["promu"], d["raison"]),
                         promotion.decider(val(d["candidat"]), None, d["regle"], d["controle"], minima=d["minima"]))
        self.assertEqual(d["controle"]["nb_evenements"], self.attendu["validation"]["evenements"])
        numero = d["candidat"]["version"]
        choisi = bilan.choisir([{"algorithme": v.tags["algorithme"], "version": str(v.version),
                                 "val_aucpr_journee": float(v.tags["val_aucpr_journee"]),
                                 "val_personnes_detectees": float(v.tags["val_personnes_detectees"])}
                                for v in registre.versions(self.session)])
        self.assertEqual(choisi["version"], numero)
        self.assertAlmostEqual(d["candidat"]["val_aucpr_journee"], choisi["val_aucpr_journee"], places=9)  # modèle relu
        self.assertEqual(registre.version_alias(registre.CANDIDAT), numero)
        self.assertEqual(registre.version(numero).tags["decision"], d["decision"])
        if d["promu"]:
            self.assertEqual(registre.version_alias(registre.CHAMPION), numero)
            self.assertEqual(lac.version_active("modele"), numero if POSTGRES else "regle")
        else:
            self.assertIsNone(registre.version_alias(registre.CHAMPION))
            self.assertEqual(lac.version_active("modele"), "regle")
        self.assertEqual(self.mesures("promotion_v1")["promotion_v1_decision"], d["decision"])

    def test_4_lecture_unique_du_test(self):
        self.assertEqual(evaluation.main(["--reglage", "v1"]), 0)
        self.assertEqual(len(registre.executions("lecture_test", session=self.session)), 1)
        for v in registre.versions(self.session):
            execution = registre.client().get_run(v.run_id)
            self.assertIn("test_aucpr_journee", execution.data.metrics)
            self.assertIn("test_lu_le", execution.data.tags)
            self.assertIn("test_lu_le", registre.version(str(v.version)).tags)
        self.assertIn("test_aucpr_journee", registre.executions("regle", session=self.session)[0].data.metrics)
        du_test = (lac.lire(self.spark, "gold", "mesures_modeles")
                   .where((F.col("session") == self.session) & (F.col("periode") == "test")))
        self.assertEqual(du_test.where((F.col("mesure") == "evenements")).first()["valeur"], self.attendu["test"]["evenements"])
        personnes = lac.lire(self.spark, "gold", "detection_personnes").where(F.col("session") == self.session)
        self.assertEqual(personnes.count(), 4 * len(bilan.BUDGETS) * self.attendu["test"]["personnes"])
        mesures = self.mesures("evaluation_v1")
        self.assertEqual((mesures["evaluation_v1_nb_lectures_test"], mesures["evaluation_v1_lecture_confirmee"]), (1, "non"))

        self.assertEqual(evaluation.main(["--reglage", "v1"]), 2)  # deuxième lecture sans confirmation : refusée
        self.assertEqual(len(registre.executions("lecture_test", session=self.session)), 1)
        self.assertEqual(evaluation.main(["--reglage", "v1", "--confirmer-test"]), 0)
        self.assertEqual(len(registre.executions("lecture_test", session=self.session)), 2)
        mesures = self.mesures("evaluation_v1")
        self.assertEqual((mesures["evaluation_v1_nb_lectures_test"], mesures["evaluation_v1_nb_lectures_session"],
                          mesures["evaluation_v1_lecture_confirmee"]), (2, 2, "oui"))

    def test_5_promotion_face_au_modele_en_service(self):
        if not POSTGRES:
            self.skipTest("sans PostgreSQL, aucun modèle ne peut être en service")
        candidat = registre.version_alias(registre.CANDIDAT)
        autre = next(str(v.version) for v in registre.versions(self.session) if str(v.version) != candidat)
        lac.executer("analytics", "INSERT INTO supervision.versions_actives (domaine, version, motif) VALUES ('modele', %s, %s)",
                     (autre, "essai automatique : modèle en service imposé"))
        self.assertEqual(mise_en_service.main(["--reglage", "v1"]), 0)
        d = self.decision()
        self.assertEqual((d["en_service"]["version"], d["en_service"]["reglage"]), (autre, "v1"))
        self.assertAlmostEqual(d["en_service"]["val_aucpr_journee"], float(registre.version(autre).tags["val_aucpr_journee"]),
                               places=9)  # renoté sur les mêmes événements de validation
        attendu = promotion.decider(val(d["candidat"]), val(d["en_service"]), d["regle"], d["controle"], minima=d["minima"])
        self.assertEqual((d["promu"], d["raison"]), attendu)
        self.assertEqual(lac.version_active("modele"), candidat if d["promu"] else autre)

        lac.executer("analytics", "INSERT INTO supervision.versions_actives (domaine, version, motif) VALUES ('modele', %s, %s)",
                     (candidat, "essai automatique : candidat déjà en service"))
        self.assertEqual(mise_en_service.main(["--reglage", "v1"]), 0)
        d = self.decision()
        self.assertEqual((d["decision"], d["promu"]), ("deja_en_service", False))
        self.assertEqual(lac.version_active("modele"), candidat)

    def test_6_notation_reproductible(self):
        en_service = lac.version_active("modele")
        self.assertEqual(notation.main(["--reglage", "v1"]), 0)
        premieres = {table: lac.version_actuelle(self.spark, "gold", table) for table in ("scores", "signaux", "alertes")}
        self.assertEqual(notation.main(["--reglage", "v1"]), 0)
        for table, version in premieres.items():
            with self.subTest(table=table):
                self.assertGreater(lac.version_actuelle(self.spark, "gold", table), version)  # vraiment réécrite
                self.assertEqual(contenu(lac.lire(self.spark, "gold", table, version=version)),
                                 contenu(lac.lire(self.spark, "gold", table)))
        scores = lac.lire(self.spark, "gold", "scores")
        self.assertEqual(scores.count(), lac.lire(self.spark, "gold", "variables").count())
        self.assertEqual({l[0] for l in scores.select("version_modele").distinct().collect()}, {en_service})
        signales = {l[0] for l in lac.lire(self.spark, "gold", "signaux").select("id_alerte").distinct().collect()}
        self.assertTrue({l[0] for l in lac.lire(self.spark, "gold", "alertes").select("id_alerte").collect()} <= signales)
        mesures = self.mesures("notation_v1")
        self.assertEqual((mesures["notation_v1_nb_scores"], mesures["notation_v1_version_modele"]),
                         (scores.count(), en_service))


if __name__ == "__main__":
    unittest.main(exit=True, verbosity=2)
