"""Bilan d'un score : seuils par budget sans étiquette, mesures, choix du candidat, lecture du test et mesures du rapport."""
import math
import unittest

import numpy as np

from outils.mesures_latex import formater
from vigie import promotion
from vigie.modele import bilan

DEBUT = np.datetime64("2010-03-01T00:00:00", "s")  # un lundi
HEURE, JOUR = np.timedelta64(3600, "s"), np.timedelta64(86400, "s")
COUPABLES = {  # compte -> (personne, scénario, jours des actes) ; E3 agit sous le compte de son supérieur, E7
    "E1": ("P1", 1, (4,)), "E2": ("P2", 2, (7, 8)), "E7": ("P3", 3, (11,)),
}


def jeu(parfait: bool = True, graine: int = 3) -> bilan.Notes:
    """10 comptes, 4 semaines de 5 jours ouvrés, 6 événements par compte et par jour ouvré."""
    hasard = np.random.default_rng(graine)
    employes, secondes, scores, etiquettes, personnes, scenarios = [], [], [], [], [], []
    for semaine in range(4):
        for jour in range(5):
            numero = semaine * 7 + jour
            for e in range(10):
                compte = f"E{e}"
                for h in range(6):
                    instant = DEBUT + numero * JOUR + (8 + h) * HEURE
                    personne, scenario, jours = COUPABLES.get(compte, (None, 0, ()))
                    positif = numero in jours and h >= 3
                    employes.append(compte)
                    secondes.append(int(instant.astype("int64")))
                    score = 0.9 if positif else hasard.random() * 0.5
                    scores.append(score if parfait else hasard.random())
                    etiquettes.append(1.0 if positif else 0.0)
                    personnes.append(personne if positif else None)
                    scenarios.append(float(scenario) if positif else float("nan"))
    return bilan.notes(employes, secondes, scores, etiquettes, personnes, scenarios)


class TestSeuils(unittest.TestCase):
    def test_budget_respecte_et_sans_etiquette(self):
        n = jeu(parfait=False)
        seuils = bilan.seuils(n, 20)
        melange = bilan.notes(n.employes, n.instants.astype("int64"), n.scores, ~n.etiquettes, n.personnes, n.scenarios)
        self.assertEqual(seuils, bilan.seuils(melange, 20))  # changer les étiquettes ne change aucun seuil
        journees = bilan.mesures.par_journee(n.employes, n.instants, n.scores, n.etiquettes)
        for budget, seuil in seuils.items():
            self.assertLessEqual(int((journees.scores >= seuil).sum()), budget * 20)
        self.assertEqual(sorted(seuils), list(bilan.BUDGETS))
        self.assertLessEqual(seuils[20], seuils[1])

    def test_budget_principal_present(self):
        self.assertEqual(bilan.tous_les_budgets(3), (1, 2, 3, 5, 10, 20))


class TestEvaluer(unittest.TestCase):
    def setUp(self):
        self.n = jeu()
        self.seuils = bilan.seuils(self.n, 20)

    def test_score_parfait(self):
        b = bilan.evaluer(self.n, self.seuils, 20, tirages=50)
        r = b.resume
        self.assertEqual(r["aucpr_journee"], 1.0)
        self.assertEqual(r["aucpr_evenement"], 1.0)
        self.assertEqual((r["personnes"], r["personnes_detectees"], r["personnes_detectees_b1"]), (3, 3, 3))
        self.assertEqual(r["delai_median_heures"], 0.0)
        self.assertEqual(r["seuil"], self.seuils[5])
        self.assertEqual(r["seuil_critique"], self.seuils[1])
        for s in (1, 2, 3):
            self.assertEqual(r[f"personnes_s{s}"], 1)
            self.assertEqual(r[f"personnes_detectees_b5_s{s}"], 1)
        self.assertEqual(r["journees_malveillantes"], 4)
        self.assertLessEqual(r["part_personnes_basse"], r["part_personnes"])
        self.assertLessEqual(r["aucpr_journee_basse"], r["aucpr_journee_haute"])
        self.assertTrue(all(math.isfinite(v) for v in r.values()))

    def test_lignes_de_la_table(self):
        b = bilan.evaluer(self.n, self.seuils, 20, tirages=0)
        self.assertNotIn("aucpr_journee_basse", b.resume)  # pas d'intervalle pour un simple essai de la grille
        lignes = {(m, k, s): (v, bas, haut) for m, k, s, v, bas, haut in b.lignes}
        self.assertEqual(lignes[("aucpr_journee", None, None)], (1.0, None, None))
        self.assertEqual(lignes[("personnes_detectees", 5, 2)][0], 1.0)
        self.assertIn(("part_personnes", 5, None), lignes)
        self.assertTrue(all(math.isfinite(v) for v, _, _ in lignes.values()))
        self.assertEqual(len(lignes), len(b.lignes))  # une seule ligne par mesure, budget et scénario
        self.assertEqual(sorted(b.detections), list(bilan.BUDGETS))
        self.assertEqual(sorted(d.personne for d in b.detections[5]), ["P1", "P2", "P3"])

    def test_valeurs_non_definies_absentes(self):
        n = jeu()
        sans_positif = bilan.notes(n.employes, n.instants.astype("int64"), n.scores, np.zeros(len(n)), n.personnes, n.scenarios)
        r = bilan.evaluer(sans_positif, self.seuils, 20, tirages=0).resume
        self.assertNotIn("aucpr_journee", r)
        self.assertNotIn("delai_median_heures", r)
        self.assertEqual(r["personnes"], 0)
        self.assertTrue(math.isnan(bilan.pour_decision(r)["val_aucpr_journee"]))
        with self.assertRaises(promotion.ControleAbsent):
            promotion.decider(bilan.pour_decision(r), None, {"val_aucpr_journee": 0.1, "val_personnes_detectees": 0},
                              {"nb_evenements": 10 ** 6, "nb_personnes": 10})

    def test_seuil_du_budget_principal_obligatoire(self):
        with self.assertRaises(ValueError):
            bilan.evaluer(self.n, {1: 0.5}, 20)

    def test_courbe_precision_rappel(self):
        lignes = bilan.courbe_pr(self.n).strip().splitlines()
        self.assertEqual(lignes[0], "score,journees_signalees,vraies_alertes,precision,rappel")
        premier, dernier = lignes[1].split(","), lignes[-1].split(",")
        self.assertEqual((float(premier[3]), float(dernier[4])), (1.0, 1.0))
        self.assertEqual(int(dernier[1]), 200)


class TestChoix(unittest.TestCase):
    def test_ordre(self):
        def c(algorithme, aucpr, personnes=3):
            return {"algorithme": algorithme, "val_aucpr_journee": aucpr, "val_personnes_detectees": personnes}

        self.assertEqual(bilan.choisir([c("gradient_boosting", 0.4), c("regression_logistique", 0.4)])["algorithme"],
                         "regression_logistique")  # à égalité, le plus simple
        self.assertEqual(bilan.choisir([c("foret_aleatoire", 0.4, 4), c("regression_logistique", 0.4)])["algorithme"],
                         "foret_aleatoire")
        self.assertEqual(bilan.choisir([c("gradient_boosting", 0.41), c("regression_logistique", 0.4)])["algorithme"],
                         "gradient_boosting")
        self.assertEqual(bilan.choisir([c("regression_logistique", math.nan), c("gradient_boosting", 0.01)])["algorithme"],
                         "gradient_boosting")
        with self.assertRaises(ValueError):
            bilan.choisir([])


class TestLectureDuTest(unittest.TestCase):
    def test_une_lecture_puis_confirmation(self):
        bilan.autoriser_lecture(0, confirmer=False)
        with self.assertRaises(bilan.LectureRefusee):
            bilan.autoriser_lecture(1, confirmer=False)
        bilan.autoriser_lecture(1, confirmer=True)
        self.assertEqual(bilan.lancer("evaluation", bilan.autoriser_lecture, 2, False), 2)


class TestTravaux(unittest.TestCase):
    def test_codes_de_sortie(self):
        def arreter():
            raise bilan.Arret("rien à faire")

        def planter():
            raise KeyError("imprévu")

        self.assertEqual(bilan.lancer("essai", lambda: None), 0)
        self.assertEqual(bilan.lancer("essai", arreter), 2)
        self.assertEqual(bilan.lancer("essai", planter), 2)


class TestMesuresDuRapport(unittest.TestCase):
    def test_formats_acceptes_par_le_rapport(self):
        r = bilan.evaluer(jeu(), bilan.seuils(jeu(), 20), 20, tirages=20).resume
        brutes = {**bilan.avec_prefixe("val", r), "val_vide": None, "val_nan": math.nan, "session": "s1", "promu": True,
                  "nb_lignes": 12, "duree_s": 3.25}
        sortie = bilan.rapport(brutes)
        self.assertNotIn("val_vide", sortie)
        self.assertNotIn("val_nan", sortie)
        self.assertEqual(sortie["promu"], "oui")
        self.assertEqual(sortie["val_personnes_detectees"], 3)
        self.assertEqual(sortie["val_part_personnes"]["pourcent"], True)
        self.assertEqual(sortie["val_delai_median_heures"]["unite"], "h")
        for cle, valeur in sortie.items():
            with self.subTest(cle=cle):
                formater(valeur)


class TestMinimaDePromotion(unittest.TestCase):
    def test_minima_du_jeu(self):
        candidat = {"val_aucpr_journee": 0.5, "val_personnes_detectees": 4}
        regle = {"val_aucpr_journee": 0.2, "val_personnes_detectees": 2}
        controle = {"nb_evenements": 7926, "nb_personnes": 5}
        with self.assertRaises(promotion.ControleAbsent):
            promotion.decider(candidat, None, regle, controle)  # minima de CERT par défaut : 50 000 événements
        self.assertEqual(promotion.decider(candidat, None, regle, controle, minima={"evenements_min": 5000, "personnes_min": 5}),
                         (True, "premier modèle, meilleur que la règle simple"))
        with self.assertRaises(promotion.ControleAbsent):
            promotion.decider(candidat, None, regle, controle, minima={"evenements_min": 5000, "personnes_min": 6})


if __name__ == "__main__":
    unittest.main()
