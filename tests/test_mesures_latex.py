import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from outils import bilan_tests
from outils.mesures_latex import charger, du_jeu_essai, formater, produire
from vigie import config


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

    def test_duree_en_nombre_seul_avec_unite(self):
        self.deposer("v.json", {"variables_v1_duree_s": 74.9, "panne_duree_s": 251, "notation_v1_ecart": 74.9})
        lignes = produire(charger(self.dossier)).splitlines()
        self.assertIn(r"\definirmesure{variables_v1_duree_s}{\num{74.9}~s}", lignes)
        self.assertIn(r"\definirmesure{panne_duree_s}{\num{251}}", lignes)  # entier : nombre seul, comme avant
        self.assertIn(r"\definirmesure{notation_v1_ecart}{\num{74.90}}", lignes)

    def test_cle_en_double_refusee(self):
        self.deposer("a.json", {"lignes": 1})
        self.deposer("b.json", {"lignes": 2})
        with self.assertRaisesRegex(ValueError, "a.json et dans b.json"):
            charger(self.dossier)

    def test_fichiers_et_cles_du_jeu_essai_ecartes(self):
        self.deposer("chaine_cert.json", {"chaine_cert_duree_totale_s": 9000})
        self.deposer("chaine_essai.json", {"chaine_essai_duree_totale_s": 3600})
        self.deposer("essai_bronze.json", {"essai_bronze_nb_lignes": 120})
        self.deposer("melange.json", {"essai_lignes": 1, "lignes": 2})
        ecartes = []
        mesures = charger(self.dossier, ecartes)
        self.assertEqual(mesures, {"chaine_cert_duree_totale_s": 9000, "lignes": 2})
        self.assertEqual(ecartes, ["chaine_essai.json", "essai_bronze.json", "melange.json : essai_lignes"])
        self.assertNotIn("essai", produire(mesures))

    def test_noms_du_jeu_essai(self):
        for nom in ("essai_bronze", "essai_donnees_nb_messages", "chaine_essai", "chaine_essai_duree_totale_s"):
            self.assertTrue(du_jeu_essai(nom), nom)
        for nom in ("bronze", "chaine_cert_duree_totale_s", "evaluation_v1_nb_essais", "essais_retenus"):
            self.assertFalse(du_jeu_essai(nom), nom)

    def test_bilan_des_tests_admis(self):
        """outils/bilan_tests.py compte les tests, qui tournent toujours sur des données fictives : ses clés tests_* ne
        dépendent d'aucun jeu et vont au rapport (tâche bilan de tests.yml, artefact mesures-tests)."""
        mesures = bilan_tests.fusionner({"PYTHON": '{"total": 3, "reussis": 3}', "SPARK": "", "SCRIPTS": '{"total": 1}',
                                         "GITHUB_RUN_ID": "123", "GITHUB_SHA": "abcdef0123"})
        self.deposer("tests.json", mesures)
        ecartes = []
        self.assertEqual(charger(self.dossier, ecartes), mesures)
        self.assertEqual(ecartes, [])
        produire(mesures)  # chaque valeur, texte compris, se met en forme


class TestEcrireMesures(unittest.TestCase):
    """config.ecrire_mesures : les chiffres du jeu d'essai ne remplacent jamais ceux du rapport."""

    def setUp(self):
        dossier = tempfile.TemporaryDirectory()
        self.addCleanup(dossier.cleanup)
        self.racine = Path(dossier.name)
        ancien = os.getcwd()
        os.chdir(self.racine)  # dossier preuves par défaut : ./preuves, comme dans les conteneurs et la chaîne
        self.addCleanup(os.chdir, ancien)
        environnement = mock.patch.dict(os.environ)
        environnement.start()
        self.addCleanup(environnement.stop)
        for nom in ("VIGIE_JEU", "VIGIE_PREUVES"):
            os.environ.pop(nom, None)
        self.mesures = self.racine / "preuves" / "mesures"

    def lire(self, nom: str) -> dict:
        return json.loads((self.mesures / nom).read_text(encoding="utf-8"))

    def test_cert_puis_essai_sur_la_meme_copie(self):
        self.assertEqual(config.ecrire_mesures("bronze", {"bronze_nb_lignes": 1705820}),
                         Path("preuves") / "mesures" / "bronze.json")
        os.environ["VIGIE_JEU"] = "essai"
        self.assertEqual(config.ecrire_mesures("bronze", {"bronze_nb_lignes": 120}),
                         Path("preuves") / "mesures" / "essai_bronze.json")
        self.assertEqual(self.lire("bronze.json"), {"bronze_nb_lignes": 1705820}, "fichier du rapport intact")
        self.assertEqual(self.lire("essai_bronze.json"), {"essai_bronze_nb_lignes": 120})
        ecartes = []
        self.assertEqual(charger(self.mesures, ecartes), {"bronze_nb_lignes": 1705820})
        self.assertEqual(ecartes, ["essai_bronze.json"])

    def test_prefixe_jamais_double(self):
        """outils/mesures_donnees.py met déjà le préfixe du jeu d'essai."""
        os.environ["VIGIE_JEU"] = "essai"
        config.ecrire_mesures("essai_donnees", {"essai_donnees_nb_messages": 3, "donnees_nb_employes": 2})
        self.assertEqual(self.lire("essai_donnees.json"), {"essai_donnees_nb_messages": 3, "essai_donnees_nb_employes": 2})
        self.assertEqual([p.name for p in self.mesures.iterdir()], ["essai_donnees.json"])

    def test_dossier_donne_par_vigie_preuves_garde_les_noms(self):
        """Les tests Spark tournent avec VIGIE_JEU=essai et leur propre dossier : ils relisent <nom>.json tel quel."""
        lac = self.racine / "lac" / "preuves"
        os.environ.update(VIGIE_JEU="essai", VIGIE_PREUVES=str(lac))
        chemin = config.ecrire_mesures("gold_v1", {"gold_v1_nb_faits_activites": 4})
        self.assertEqual(chemin, lac / "mesures" / "gold_v1.json")
        self.assertEqual(json.loads(chemin.read_text(encoding="utf-8")), {"gold_v1_nb_faits_activites": 4})
        self.assertFalse(self.mesures.exists(), "rien dans le dossier du rapport")

    def test_vigie_preuves_egale_au_dossier_par_defaut(self):
        os.environ.update(VIGIE_JEU="essai", VIGIE_PREUVES=str(self.racine / "preuves"))
        config.ecrire_mesures("silver_v1", {"silver_v1_nb_lignes": 5})
        self.assertEqual(self.lire("essai_silver_v1.json"), {"essai_silver_v1_nb_lignes": 5})

    def test_panne_suit_la_meme_regle(self):
        """Travail panne de la chaîne (étape 5) : panne.json pour cert, essai_panne.json pour le jeu fictif."""
        mesures = {"panne_nb_perdus": 0, "panne_flux_delai_alerte_s": {"valeur": 95.0, "decimales": 0, "unite": "s"}}
        config.ecrire_mesures("panne", mesures)
        os.environ["VIGIE_JEU"] = "essai"
        config.ecrire_mesures("panne", {"panne_nb_perdus": 3})
        self.assertEqual(self.lire("panne.json"), mesures)
        self.assertEqual(self.lire("essai_panne.json"), {"essai_panne_nb_perdus": 3})
        self.assertEqual(charger(self.mesures), mesures)


if __name__ == "__main__":
    unittest.main()
