"""Bilan des tests pour le rapport (outils/bilan_tests.py) : lecture des sorties de unittest et fusion des tâches."""
import importlib.util
import unittest
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
_spec = importlib.util.spec_from_file_location("bilan_tests", RACINE / "outils" / "bilan_tests.py")
bilan_tests = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(bilan_tests)

PUR = "....s.\n------\nRan 318 tests in 119.676s\n\nOK (skipped=3)\n"
SPARK = ("..\n------\nRan 4 tests in 30.1s\n\nOK\n"
         "..F.E\n------\nRan 5 tests in 12.0s\n\nFAILED (failures=1, errors=1)\n"
         "Traceback (most recent call last):\n  File \"test_x.py\", line 1\nImportError: rien\n")


class BilanDesTests(unittest.TestCase):
    def test_sortie_des_tests_purs(self):
        self.assertEqual(bilan_tests.lire(bilan_tests.decouper(PUR)),
                         {"total": 318, "reussis": 315, "ignores": 3, "echecs": 0, "fichiers_sans_bilan": 0})

    def test_plusieurs_fichiers_dont_un_arrete_avant_son_bilan(self):
        self.assertEqual(bilan_tests.lire(bilan_tests.decouper(SPARK)),
                         {"total": 9, "reussis": 7, "ignores": 0, "echecs": 2, "fichiers_sans_bilan": 1})

    def test_fusion_des_trois_taches(self):
        mesures = bilan_tests.fusionner({
            "PYTHON": '{"total": 318, "reussis": 315, "ignores": 3, "echecs": 0, "fichiers_sans_bilan": 0}',
            "SPARK": '{"total": 9, "reussis": 7, "ignores": 0, "echecs": 2, "fichiers_sans_bilan": 1}',
            "SCRIPTS": '{"total": 3, "reussis": 3}', "GITHUB_RUN_ID": "123", "GITHUB_SHA": "abcdef0123"})
        self.assertEqual((mesures["tests_nb_total"], mesures["tests_nb_reussis"], mesures["tests_nb_echecs"]), (327, 322, 3))
        self.assertEqual((mesures["tests_scripts_nb"], mesures["tests_commit"]), (3, "abcdef0"))


if __name__ == "__main__":
    unittest.main()
