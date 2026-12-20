import json
import tempfile
import unittest
from pathlib import Path

from outils.mesures_latex import charger, formater, produire


class TestFormater(unittest.TestCase):
    def test_nombres(self):
        self.assertEqual(formater(1705820), r"\num{1705820}")
        self.assertEqual(formater({"valeur": 0.41237, "decimales": 3}), r"\num{0.412}")
        self.assertEqual(formater({"valeur": 0.0017546, "pourcent": True, "decimales": 3}), r"\num{0.175}~\%")
        self.assertEqual(formater({"valeur": 4.26, "decimales": 1, "unite": "s"}), r"\num{4.3}~s")

    def test_texte_echappe(self):
        self.assertEqual(formater("forêt_aléatoire & co"), r"forêt\_aléatoire \& co")

    def test_valeurs_refusees(self):
        for valeur in (float("nan"), float("inf"), True, None):
            with self.subTest(valeur=valeur), self.assertRaises(ValueError):
                formater({"valeur": valeur})


class TestCharger(unittest.TestCase):
    def setUp(self):
        dossier = tempfile.TemporaryDirectory()
        self.addCleanup(dossier.cleanup)
        self.dossier = Path(dossier.name)

    def deposer(self, nom, contenu):
        (self.dossier / nom).write_text(json.dumps(contenu), encoding="utf-8")

    def test_fichier_latex_trie(self):
        self.deposer("b.json", {"zeta": 2})
        self.deposer("a.json", {"alpha": 1})
        lignes = produire(charger(self.dossier)).splitlines()
        self.assertEqual(lignes[1:], [r"\definirmesure{alpha}{\num{1}}", r"\definirmesure{zeta}{\num{2}}"])

    def test_cle_en_double_refusee(self):
        self.deposer("a.json", {"lignes": 1})
        self.deposer("b.json", {"lignes": 2})
        with self.assertRaisesRegex(ValueError, "a.json et dans b.json"):
            charger(self.dossier)


if __name__ == "__main__":
    unittest.main()
