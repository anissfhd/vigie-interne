"""Temps de réponse du cube (vigie.traitements.temps_cube), sans Spark ni base : chronométrage et médiane, forme des
mesures, comparaison des deux réponses, codes de sortie, question de Superset et place du travail dans la chaîne.

pyspark n'est pas installé dans l'essai Python pur : le temps d'importer le module, ses modules Spark sont remplacés par
des objets vides, comme dans test_gold_sans_spark.py. Les requêtes elles-mêmes sont essayées dans
tests/spark/test_gold_temps_reponse.py, avec Spark et le PostgreSQL du workflow.
"""
import contextlib
import importlib
import io
import json
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import yaml

from outils.mesures_latex import formater

RACINE = Path(__file__).resolve().parents[1]
FAUX_MODULES = ("pyspark", "pyspark.sql", "pyspark.sql.functions", "pyspark.sql.window", "pyspark.sql.types", "delta", "delta.tables")
CLES = {"cube_requete_cube_ms", "cube_requete_detail_ms", "cube_requete_nb_groupes", "cube_requete_nb_passages"}


def importer(nom: str):
    """Importe un module de vigie.traitements avec des modules Spark factices, sans les laisser dans sys.modules."""
    with mock.patch.dict(sys.modules, {module: mock.MagicMock() for module in FAUX_MODULES}):
        for deja in [m for m in sys.modules if m.startswith("vigie.traitements.") and m != "vigie.traitements.schemas"]:
            del sys.modules[deja]
        return importlib.import_module(nom)


temps_cube = importer("vigie.traitements.temps_cube")


def resultat(**autres):
    valeurs = {"reglage": "v1", "durees_cube": [1.2, 0.9, 1.1, 5.0, 1.0], "durees_detail": [2100.0, 1900.0, 2000.0, 2500.0, 1800.0],
               "nb_groupes_cube": 4, "nb_groupes_detail": 4, "total_cube": 1000, "nb_faits": 1000}
    return temps_cube.Resultat(**{**valeurs, **autres})


class Montre:
    """Horloge factice : elle n'avance que pendant les requêtes, du temps que chacune prend."""

    def __init__(self):
        self.maintenant = 1000.0

    def __call__(self) -> float:
        return self.maintenant


class TestChronometrage(unittest.TestCase):
    def chronometrer(self, durees_s: list[float], **options):
        montre, restantes, appels = Montre(), iter(durees_s), []

        def requete():
            montre.maintenant += next(restantes)
            appels.append(len(appels) + 1)
            return [("groupe", 1.0)] * len(appels)  # la réponse dit de quel passage elle vient

        durees, reponse = temps_cube.chronometrer(requete, horloge=montre, **options)
        return durees, reponse, appels

    def test_chauffe_non_comptee_et_mediane_des_cinq_passages(self):
        durees, reponse, appels = self.chronometrer([0.5, 0.005, 0.001, 0.003, 0.010, 0.002])
        self.assertEqual(len(appels), temps_cube.CHAUFFE + temps_cube.PASSAGES)
        self.assertEqual([round(d, 6) for d in durees], [5.0, 1.0, 3.0, 10.0, 2.0])  # en ms, la chauffe (500 ms) à part
        self.assertEqual(len(reponse), 6)  # réponse du dernier passage
        self.assertEqual(temps_cube.en_ms(durees), {"valeur": 3.0, "decimales": 2})

    def test_nombre_pair_de_passages_et_sans_chauffe(self):
        durees, _, appels = self.chronometrer([0.004, 0.001, 0.002, 0.008], chauffe=0, passages=4)
        self.assertEqual(len(appels), 4)
        self.assertEqual(temps_cube.en_ms(durees)["valeur"], 3.0)  # moyenne des deux passages du milieu

    def test_une_seule_lenteur_ne_change_pas_la_mediane(self):
        durees, _, _ = self.chronometrer([0.1, 0.002, 0.002, 9.0, 0.002, 0.002])
        self.assertEqual(temps_cube.en_ms(durees)["valeur"], 2.0)

    def test_decimales(self):
        for ms, attendu in ((0.042, 2), (9.99, 2), (10.0, 1), (99.9, 1), (100.0, 0), (1843.7, 0)):
            self.assertEqual(temps_cube.decimales(ms), attendu, ms)


class TestMesures(unittest.TestCase):
    def test_forme_des_mesures(self):
        mesures = resultat().mesures()
        self.assertEqual(set(mesures), CLES)
        self.assertEqual(mesures["cube_requete_cube_ms"], {"valeur": 1.1, "decimales": 2})
        self.assertEqual(mesures["cube_requete_detail_ms"], {"valeur": 2000.0, "decimales": 0})
        self.assertEqual((mesures["cube_requete_nb_groupes"], mesures["cube_requete_nb_passages"]), (4, 5))
        self.assertEqual(json.loads(json.dumps(mesures)), mesures)

    def test_nombres_seuls_dans_le_rapport(self):
        """Le tableau du chapitre 8 a pour titre « Temps (ms) » et la présentation écrit « ~ms » après la mesure."""
        mesures = resultat().mesures()
        self.assertEqual(formater(mesures["cube_requete_cube_ms"]), r"\num{1.10}")
        self.assertEqual(formater(mesures["cube_requete_detail_ms"]), r"\num{2000}")
        self.assertEqual(formater(mesures["cube_requete_nb_groupes"]), r"\num{4}")
        for cle in ("cube_requete_cube_ms", "cube_requete_detail_ms"):
            self.assertNotIn("unite", mesures[cle])
        attendues = (RACINE / "latex" / "mesures_attendues-r2.txt").read_text(encoding="utf-8")
        for cle in ("cube_requete_cube_ms", "cube_requete_detail_ms"):
            self.assertIn(f"\n{cle} |", attendues)

    def test_comparaison_des_deux_reponses(self):
        self.assertTrue(resultat().comparable())
        self.assertFalse(resultat().ecart())
        self.assertTrue(resultat(nb_groupes_detail=5).ecart())
        # faits changés depuis la publication, ou total du cube masqué : rien à comparer, donc pas d'écart
        self.assertFalse(resultat(nb_faits=999).comparable())
        self.assertFalse(resultat(nb_faits=999, nb_groupes_detail=5).ecart())
        self.assertFalse(resultat(total_cube=None).comparable())
        self.assertFalse(resultat(total_cube=None, nb_groupes_detail=5).ecart())


class TestSortie(unittest.TestCase):
    def setUp(self):
        dossier = tempfile.TemporaryDirectory()
        self.addCleanup(dossier.cleanup)
        self.fichier = Path(dossier.name) / "mesures" / "temps_cube.json"
        cible = mock.patch.dict(os.environ, {"VIGIE_PREUVES": dossier.name})
        cible.start()
        self.addCleanup(cible.stop)

    def lancer(self, **mesurer):
        with mock.patch.object(temps_cube, "mesurer", **mesurer), contextlib.redirect_stdout(io.StringIO()) as sortie, \
                contextlib.redirect_stderr(io.StringIO()) as erreurs:
            code = temps_cube.main([])
        return code, sortie.getvalue() + erreurs.getvalue()

    def test_reussite_ecrit_les_mesures(self):
        code, texte = self.lancer(return_value=resultat())
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(self.fichier.read_text(encoding="utf-8")), resultat().mesures())
        self.assertIn("Réponses comparables", texte)
        self.assertIn("médiane 1.10 ms", texte)
        self.assertIn("4 groupes", texte)
        # rien d'autre que des nombres, des mots du programme et le nom du réglage
        mots = set(re.findall(r"[^\W\d]\w*", texte))
        programme = set(re.findall(r"[^\W\d]\w*", Path(temps_cube.__file__).read_text(encoding="utf-8")))
        self.assertEqual(mots - programme - {"v1"}, set())

    def test_reponses_non_comparables_mesure_ecrite(self):
        code, texte = self.lancer(return_value=resultat(nb_faits=999, nb_groupes_detail=5))
        self.assertEqual(code, 0)
        self.assertIn("non comparables", texte)
        self.assertTrue(self.fichier.exists())

    def test_groupes_differents_rien_n_est_ecrit(self):
        code, texte = self.lancer(return_value=resultat(nb_groupes_detail=3))
        self.assertEqual(code, 2)
        self.assertIn("4 groupes pour le cube, 3 pour les faits", texte)
        self.assertFalse(self.fichier.exists())

    def test_refus_et_requete_en_echec(self):
        code, texte = self.lancer(side_effect=temps_cube.Refus("le cube n'a jamais été publié"))
        self.assertEqual(code, 2)
        self.assertIn("Temps de réponse non mesuré : le cube n'a jamais été publié", texte)
        code, texte = self.lancer(side_effect=OSError("connexion refusée"))
        self.assertEqual(code, 2)
        self.assertIn("Traceback", texte)
        self.assertFalse(self.fichier.exists())

    def test_aucun_parametre(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            temps_cube.main(["--reglage", "v1"])


class TestQuestion(unittest.TestCase):
    def test_meme_question_que_superset(self):
        """Mesure part_signales et filtre « département seul » du graphique c03 de Superset."""
        definition = yaml.safe_load((RACINE / "infra" / "superset" / "graphiques.yml").read_text(encoding="utf-8"))
        jeu = next(j for j in definition["jeux"] if j["table"] == "cube_activite")
        expression = next(m["expression"] for m in jeu["mesures"] if m["nom"] == "part_signales")
        self.assertIn(expression, temps_cube.QUESTION_CUBE)
        graphique = next(g for g in definition["graphiques"] if g["cle"] == "c03_taux_departement")
        self.assertEqual((graphique["table"], graphique["params"]["x_axis"], graphique["params"]["metrics"]),
                         ("cube_activite", "departement", ["part_signales"]))
        filtres = {f["subject"]: f["comparator"] for f in graphique["params"]["adhoc_filters"]}
        self.assertEqual(filtres["niveau_agregat"], temps_cube.DEPARTEMENT)
        self.assertIn(f"niveau_agregat = {temps_cube.DEPARTEMENT}", temps_cube.QUESTION_CUBE)
        self.assertIn(f"niveau_agregat = {temps_cube.TOTAL}", temps_cube.TOTAL_CUBE)
        ddl = (RACINE / "infra" / "postgres" / "30-analytics.sql").read_text(encoding="utf-8")
        self.assertIn("grouping_id : 0 détail, 5 département seul, 7 total", ddl)


class TestCatalogueEtChaine(unittest.TestCase):
    def test_travail_du_catalogue_sans_parametre(self):
        catalogue = json.loads((RACINE / "conf" / "travaux.json").read_text(encoding="utf-8"))["travaux"]
        self.assertEqual(catalogue["temps_cube"], {"module": "vigie.traitements.temps_cube", "minutes": 20, "parametres": {}})

    def test_mesure_dans_la_chaine_apres_la_publication_de_l_evaluation(self):
        """Étape 6 : le cube public vient d'être publié par vigie_evaluation, Kappa (étape 7) n'a pas encore commencé."""
        lignes = [ligne.strip() for ligne in (RACINE / "tests" / "integration" / "chaine.sh").read_text(encoding="utf-8")
                  .splitlines() if ligne.strip() and not ligne.strip().startswith("#")]
        evaluation = lignes.index("dag vigie_evaluation '{}' 180 || echouer \"vigie_evaluation\"")
        self.assertEqual(lignes[evaluation + 1], "code=0; travail temps_cube || code=$?")
        self.assertLess(evaluation, next(i for i, ligne in enumerate(lignes) if ligne.startswith("etape 7 ")))


if __name__ == "__main__":
    unittest.main()
