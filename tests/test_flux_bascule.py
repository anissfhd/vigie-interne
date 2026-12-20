"""Décision de la bascule entre v1 et v2, sans PostgreSQL ni MLflow."""
import unittest
from datetime import datetime, timedelta, timezone

from vigie.traitements import bascule
from vigie.traitements.bascule import Faits

MAINTENANT = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
INSTALLATION = MAINTENANT - timedelta(days=30)


def faits(vers="v2", traitements=(("v1", INSTALLATION, "installation"),), modeles=(("regle", INSTALLATION),),
          comparaison=timedelta(hours=2),
          bloquants=(), verdict=("lot-9", "conforme")):
    return Faits(vers, list(traitements), list(modeles), None if comparaison is None else MAINTENANT - comparaison,
                 list(bloquants), verdict)


def sans_mlflow(version):
    raise AssertionError("MLflow ne doit pas être lu ici")


class TestConditions(unittest.TestCase):
    def test_tout_est_reuni(self):
        self.assertEqual(bascule.raisons_de_refus(faits(), MAINTENANT), [])

    def test_chaque_condition_manquante_est_dite(self):
        cas = {
            "aucune comparaison": faits(comparaison=None),
            "trop ancienne": faits(comparaison=timedelta(hours=25)),
            "C4, C7": faits(bloquants=("C4", "C7")),
            "aucun verdict": faits(verdict=None),
            "non_conforme": faits(verdict=("lot-10", "non_conforme")),
        }
        for attendu, f in cas.items():
            raisons = bascule.raisons_de_refus(f, MAINTENANT)
            self.assertEqual(len(raisons), 1, attendu)
            self.assertIn(attendu, raisons[0])
        self.assertEqual(bascule.raisons_de_refus(faits(verdict=("lot-11", "derogation")), MAINTENANT), [])

    def test_retour_arriere_pendant_sept_jours(self):
        historique = (("v2", MAINTENANT - timedelta(days=2), "bascule vers v2"), ("v1", INSTALLATION, "installation"))
        self.assertTrue(bascule.retour_arriere(faits("v1", historique), MAINTENANT))
        trop_tard = (("v2", MAINTENANT - timedelta(days=8), "bascule vers v2"), historique[1])
        self.assertFalse(bascule.retour_arriere(faits("v1", trop_tard), MAINTENANT))
        self.assertFalse(bascule.retour_arriere(faits("v2", historique), MAINTENANT))
        self.assertFalse(bascule.retour_arriere(faits("v1", historique[:1]), MAINTENANT))
        annule = (("v1", MAINTENANT - timedelta(hours=1), "retour arrière vers v1"), *historique)
        self.assertFalse(bascule.retour_arriere(faits("v2", annule), MAINTENANT), "annuler un retour arrière : contrôles complets")


class TestModele(unittest.TestCase):
    def test_regle_simple_valable_partout(self):
        self.assertEqual(bascule.choisir_modele(faits(), False, sans_mlflow, sans_mlflow)[0], "regle")

    def test_modele_des_bonnes_variables_seulement(self):
        variables = {"3": "v1", "5": "v2"}.get
        f = faits(modeles=(("3", MAINTENANT - timedelta(days=3)), ("regle", INSTALLATION)))
        self.assertEqual(bascule.choisir_modele(f, False, variables, lambda r: "5")[0], "5")
        self.assertEqual(bascule.choisir_modele(f, False, variables, lambda r: None)[0], "regle")
        self.assertEqual(bascule.choisir_modele(faits("v1", modeles=f.modeles), False, variables, sans_mlflow)[0], "3")

    def test_retour_arriere_reprend_le_modele_d_avant(self):
        bascule_le = MAINTENANT - timedelta(days=1)
        f = faits("v1", (("v2", bascule_le, "bascule vers v2"), ("v1", INSTALLATION, "installation")),
                  (("5", bascule_le), ("3", MAINTENANT - timedelta(days=9)), ("regle", INSTALLATION)))
        self.assertEqual(bascule.modele_avant(f), "3")
        self.assertEqual(bascule.choisir_modele(f, True, {"3": "v1", "5": "v2"}.get, sans_mlflow)[0], "3")


if __name__ == "__main__":
    unittest.main()
