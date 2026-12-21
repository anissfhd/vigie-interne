import math
import unittest

import numpy as np

from vigie.mesures import (
    bilan, intervalle_auc_pr, intervalle_proportion, jours_ouvres, par_journee, precision_moyenne, rappel_par_classement, seuil_budget,
)

try:
    from sklearn.metrics import average_precision_score
except ImportError:
    average_precision_score = None


class TestPrecisionMoyenne(unittest.TestCase):
    def test_calcul_a_la_main(self):
        self.assertAlmostEqual(precision_moyenne([1, 0, 1, 0], [0.9, 0.8, 0.7, 0.6]), 0.5 * 1 + 0.5 * 2 / 3)
        self.assertAlmostEqual(precision_moyenne([1] + [0] * 9, [0.5] * 10), 0.1)  # scores égaux : taux de positifs

    def test_cas_non_definis_et_refuses(self):
        self.assertTrue(math.isnan(precision_moyenne([0, 0], [0.1, 0.2])))
        self.assertTrue(math.isnan(precision_moyenne([], [])))
        for etiquettes, scores in (([1, 0], [0.1, math.nan]), ([1, 0], [0.1])):
            with self.assertRaises(ValueError):
                precision_moyenne(etiquettes, scores)

    @unittest.skipIf(average_precision_score is None, "scikit-learn absent")
    def test_identique_a_scikit_learn(self):
        hasard = np.random.default_rng(1)
        for _ in range(20):
            y = hasard.random(4000) < 0.01
            s = np.round(hasard.normal(0, 1, 4000) + 2 * y, int(hasard.integers(0, 4)))
            poids = hasard.integers(1, 5, 4000)
            self.assertAlmostEqual(precision_moyenne(y, s), average_precision_score(y, s), places=12)
            self.assertAlmostEqual(precision_moyenne(y, s, poids), average_precision_score(y, s, sample_weight=poids), places=9)


class TestIntervalles(unittest.TestCase):
    def test_auc_pr_reproductible_et_autour_de_la_valeur(self):
        hasard = np.random.default_rng(3)
        y = hasard.random(6000) < 0.02
        s, employes = hasard.normal(0, 1, 6000) + 2 * y, hasard.integers(0, 150, 6000)
        bas, haut = intervalle_auc_pr(y, s, employes, tirages=200)
        self.assertEqual((bas, haut), intervalle_auc_pr(y, s, employes, tirages=200))
        self.assertTrue(bas < precision_moyenne(y, s) < haut)

    def test_proportion_exacte(self):
        # Valeurs de référence de l'intervalle de Clopper-Pearson pour 14 personnes.
        for succes, attendu in ((14, (0.768, 1.0)), (12, (0.572, 0.982)), (7, (0.230, 0.770)), (0, (0.0, 0.232))):
            bas, haut = intervalle_proportion(succes, 14)
            with self.subTest(succes=succes):
                self.assertAlmostEqual(bas, attendu[0], places=3)
                self.assertAlmostEqual(haut, attendu[1], places=3)


class TestBudget(unittest.TestCase):
    def test_jours_ouvres(self):
        self.assertEqual(jours_ouvres("2010-11-01", "2010-12-19"), 35)
        self.assertEqual(jours_ouvres("2011-01-24", "2011-05-17"), 82)
        self.assertEqual(jours_ouvres("2010-01-02", "2010-01-03"), 0)  # un week-end

    def test_seuil_le_plus_bas_qui_respecte_le_budget(self):
        hasard = np.random.default_rng(2)
        for decimales in (2, 6):
            scores = np.round(hasard.random(3000), decimales)
            for budget in (1, 2, 5, 10, 20):
                seuil = seuil_budget(scores, 35, budget)
                with self.subTest(decimales=decimales, budget=budget):
                    self.assertLessEqual((scores >= seuil).sum(), 35 * budget)
                    self.assertGreater((scores >= scores[scores < seuil].max()).sum(), 35 * budget)

    def test_trop_d_egalites_au_sommet(self):
        self.assertEqual(seuil_budget([1.0] * 500 + [0.2], 35, 1), math.inf)
        self.assertEqual(seuil_budget([0.3, 0.2], 35, 1), 0.2)  # budget plus large que le nombre de journées


class TestJourneesEtPersonnes(unittest.TestCase):
    INSTANTS = np.array(["2010-07-01T08:00", "2010-07-01T20:00", "2010-07-02T02:00", "2010-07-01T09:00", "2010-07-03T09:00"], dtype="datetime64[s]")

    def bilan(self, comptes, scores, etiquettes, personnes, scenarios):
        return bilan(comptes, self.INSTANTS, scores, etiquettes, personnes, scenarios, seuil=0.5, nb_jours_ouvres=2)

    def test_journee_et_classement(self):
        j = par_journee(["A", "A", "A", "B", "B"], self.INSTANTS, [0.2, 0.7, 0.4, 0.9, 0.1], [0, 1, 0, 0, 0])
        self.assertEqual(list(zip(j.employes, j.jours.astype(str), j.scores, j.etiquettes)),
                         [("A", "2010-07-01", 0.7, True), ("A", "2010-07-02", 0.4, False), ("B", "2010-07-01", 0.9, False), ("B", "2010-07-03", 0.1, False)])
        self.assertEqual((rappel_par_classement(j, 1), rappel_par_classement(j, 2)), (0.0, 1.0))

    def test_egalites_au_rang_de_coupure(self):
        # Quatre journées du même jour au même score, une seule malveillante, deux places : elle compte pour moitié,
        # quel que soit le pseudonyme qui la porte (avant, l'ordre alphabétique des pseudonymes décidait seul).
        instants = np.array(["2010-07-01T09:00"] * 4 + ["2010-07-02T09:00"], dtype="datetime64[s]")
        for comptes in (["A", "B", "C", "D", "A"], ["D", "C", "B", "A", "D"]):
            j = par_journee(comptes, instants, [0.3, 0.3, 0.3, 0.3, 0.1], [1, 0, 0, 0, 0])
            self.assertEqual([rappel_par_classement(j, k) for k in (0, 1, 2, 4)], [0.0, 0.25, 0.5, 1.0])
        # Au-dessus de la coupure, une journée compte entière ; seules les égales se partagent la place restante.
        j = par_journee(["A", "B", "C", "D"], instants[:4], [0.9, 0.3, 0.3, 0.1], [1, 1, 0, 0])
        self.assertEqual((rappel_par_classement(j, 1), rappel_par_classement(j, 2)), (0.5, 0.75))

    def test_une_fausse_alerte_ne_vaut_pas_detection(self):
        b = self.bilan(["A", "A", "A", "B", "B"], [0.2, 0.3, 0.9, 0.95, 0.1], [0, 1, 1, 0, 1], ["", "A", "A", "", "B"], [0, 2, 2, 0, 1])
        self.assertEqual((b["personnes"], b["personnes_detectees"], b["delai_median_heures"]), (2, 1, 6.0))
        self.assertEqual(b["par_scenario"], {"1": {"personnes": 1, "detectees": 0}, "2": {"personnes": 1, "detectees": 1}})
        self.assertEqual((b["alertes"], b["alertes_par_jour_ouvre"], b["precision_journee"], b["rappel_journee"]), (2, 1.0, 0.5, 1 / 3))

    def test_compte_usurpe(self):
        # Le dernier acte de A est enregistré sous le compte de son supérieur : deux alertes, mais une seule personne.
        b = self.bilan(["A", "A", "CHEF", "B", "B"], [0.2, 0.8, 0.9, 0.1, 0.1], [0, 1, 1, 0, 0], ["", "A", "A", "", ""], [0, 3, 3, 0, 0])
        self.assertEqual((b["alertes"], b["personnes"], b["personnes_detectees"], b["part_evitable_moyenne"]), (2, 1, 1, 0.5))

    def test_periode_sans_positif(self):
        b = self.bilan(["A"] * 5, [0.1] * 5, [0] * 5, [""] * 5, [0] * 5)
        self.assertTrue(math.isnan(b["aucpr_journee"]))
        self.assertEqual((b["personnes"], b["rappel_journee"], b["precision_journee"]), (0, None, None))


if __name__ == "__main__":
    unittest.main()
