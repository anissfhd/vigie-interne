import unittest

import numpy as np

from vigie.evaluation import (
    alertes_groupees, bilan, detections_par_personne, intervalle_auc_pr, precision_moyenne, seuil_pour_budget,
)

try:
    from sklearn.metrics import average_precision_score
except ImportError:
    average_precision_score = None


def tirage(graine, n=4000, decimales=2):
    """Jeu aléatoire avec beaucoup de scores égaux et une classe rare."""
    hasard = np.random.default_rng(graine)
    etiquettes = hasard.random(n) < 0.02
    scores = np.round(np.clip(hasard.normal(0.3 + 0.3 * etiquettes, 0.15), 0, 1), decimales)
    employes = np.array([f"EMP{i:04d}" for i in hasard.integers(0, 120, n)])
    instants = np.datetime64("2010-06-01T00:00:00") + hasard.integers(0, 60 * 86400, n).astype("timedelta64[s]")
    return scores, etiquettes, employes, instants


class TestPrecisionMoyenne(unittest.TestCase):
    def test_valeur_calculee_a_la_main(self):
        self.assertAlmostEqual(precision_moyenne([0.9, 0.8, 0.7, 0.6], [1, 0, 1, 0]), 0.5 * 1 + 0.5 * 2 / 3)

    def test_scores_tous_egaux_donnent_le_taux_de_positifs(self):
        self.assertAlmostEqual(precision_moyenne([0.5] * 10, [1] + [0] * 9), 0.1)

    @unittest.skipIf(average_precision_score is None, "scikit-learn absent")
    def test_identique_a_scikit_learn(self):
        for graine in range(20):
            scores, etiquettes, _, _ = tirage(graine)
            self.assertAlmostEqual(precision_moyenne(scores, etiquettes), average_precision_score(etiquettes, scores), places=12)

    def test_entrees_refusees(self):
        for scores, etiquettes in (([0.1, 0.2], [0, 0]), ([0.1, float("nan")], [1, 0]), ([0.1], [1, 0])):
            with self.subTest(scores=scores), self.assertRaises(ValueError):
                precision_moyenne(scores, etiquettes)

    def test_intervalle_reproductible_et_autour_de_la_valeur(self):
        scores, etiquettes, employes, _ = tirage(1)
        bas, haut = intervalle_auc_pr(scores, etiquettes, employes)
        self.assertEqual((bas, haut), intervalle_auc_pr(scores, etiquettes, employes))
        self.assertTrue(bas < precision_moyenne(scores, etiquettes) < haut)


class TestBudget(unittest.TestCase):
    def test_regroupement_par_employe_et_par_jour(self):
        instants = ["2010-01-01T08:00:00", "2010-01-01T23:59:59", "2010-01-02T00:00:00", "2010-01-03T10:00:00"]
        maxima, nb_jours = alertes_groupees([0.1, 0.7, 0.4, 0.9], ["A", "A", "A", "B"], instants)
        self.assertEqual((sorted(maxima), nb_jours), ([0.4, 0.7, 0.9], 3))

    def test_budget_jamais_depasse_et_bien_utilise(self):
        for graine in range(10):
            for budget in (0, 0.5, 3, 10_000):
                scores, _, employes, instants = tirage(graine)
                seuil = seuil_pour_budget(scores, employes, instants, budget)
                maxima, nb_jours = alertes_groupees(scores, employes, instants)
                with self.subTest(graine=graine, budget=budget):
                    self.assertLessEqual((maxima >= seuil).sum(), budget * nb_jours)
                    plus_bas = maxima[maxima < seuil]
                    if plus_bas.size:  # le seuil suivant dépasserait le budget : celui-ci est donc le plus petit possible
                        self.assertGreater((maxima >= plus_bas.max()).sum(), budget * nb_jours)


class TestPersonnes(unittest.TestCase):
    def setUp(self):
        self.instants = np.array(["2010-07-01T08:00", "2010-07-01T20:00", "2010-07-02T02:00", "2010-07-01T09:00", "2010-07-03T09:00"], dtype="datetime64[s]")
        self.employes = np.array(["A", "A", "A", "B", "B"])
        self.etiquettes = np.array([0, 1, 1, 0, 1])
        self.scores = np.array([0.2, 0.3, 0.9, 0.95, 0.1])

    def test_fausse_alerte_ne_vaut_pas_detection(self):
        a, b = detections_par_personne(self.scores, self.etiquettes, self.employes, self.instants, 0.5)
        self.assertEqual((a.coupable, a.delai_heures), ("A", 6.0))
        self.assertIsNone(b.premiere_alerte)  # B n'a été signalé que sur un événement normal

    def test_bilan(self):
        b = bilan(self.scores, self.etiquettes, self.employes, self.employes, self.instants, 0.5, scenarios=[0, 2, 2, 0, 1])
        self.assertEqual((b["precision"], b["rappel"], b["alertes"], b["jours"]), (0.5, 1 / 3, 2, 3))
        self.assertEqual((b["personnes_detectees"], b["personnes_malveillantes"], b["delai_median_heures"]), (1, 2, 6.0))
        self.assertEqual(b["par_scenario"], {"2": {"personnes": 1, "detectees": 1}, "1": {"personnes": 1, "detectees": 0}})

    def test_compte_usurpe(self):
        # Le dernier événement de A est enregistré sous le compte de son supérieur : deux alertes, un seul coupable.
        comptes, scores = np.array(["A", "A", "CHEF", "B", "B"]), np.array([0.2, 0.8, 0.9, 0.1, 0.1])
        b = bilan(scores, [0, 1, 1, 0, 0], comptes, ["", "A", "A", "", ""], self.instants, 0.5)
        self.assertEqual((b["alertes"], b["personnes_malveillantes"], b["personnes_detectees"]), (2, 1, 1))


if __name__ == "__main__":
    unittest.main()
