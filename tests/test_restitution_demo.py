"""Pilote de la démonstration : commandes déclarées, et niveau de secours (Python pur, données fictives) qui fonctionne."""
import contextlib
import importlib.util
import io
import unittest
from pathlib import Path

RACINE = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("demo", RACINE / "outils" / "demo.py")
demo = importlib.util.module_from_spec(spec)
spec.loader.exec_module(demo)


class TestDemo(unittest.TestCase):
    def test_secours(self):
        sortie = io.StringIO()
        with contextlib.redirect_stdout(sortie):
            self.assertEqual(demo.secours(None), 0)
        texte = sortie.getvalue()
        self.assertIn("Clé USB branchée sans habilitation", texte)
        self.assertIn("Compte d'une personne partie : alerte critique", texte)

    def test_commandes(self):
        with contextlib.redirect_stdout(io.StringIO()), self.assertRaises(SystemExit):
            demo.main(["--help"])
        for commande in ("verifier", "menace", "salete", "porte", "nettoyer", "secours"):
            with contextlib.redirect_stdout(io.StringIO()), self.assertRaises(SystemExit) as fin:
                demo.main([commande, "--help"])
            self.assertEqual(fin.exception.code, 0)

    def test_libelles_du_contrat(self):
        from vigie import regles

        self.assertEqual(set(demo.LIBELLES), set(regles.MOTIFS))


if __name__ == "__main__":
    unittest.main()
