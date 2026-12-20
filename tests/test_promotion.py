import math
import unittest

from vigie.promotion import ControleAbsent, decider

CONTROLE = {"nb_evenements": 160_000, "nb_personnes": 12}


def mesures(aucpr, personnes=8):
    return {"val_aucpr_journee": aucpr, "val_personnes_detectees": personnes}


class TestPromotion(unittest.TestCase):
    def test_decisions(self):
        regle = mesures(0.30)
        for attendu, candidat, en_service in (
            (False, mesures(0.30), None),              # égal à la règle simple : elle reste en service
            (True, mesures(0.31), None),
            (False, mesures(0.60, 7), mesures(0.40)),  # meilleur score, mais une personne de moins
            (False, mesures(0.405), mesures(0.40)),    # gain trop faible
            (True, mesures(0.42), mesures(0.40)),
        ):
            with self.subTest(candidat=candidat, en_service=en_service):
                self.assertEqual(decider(candidat, en_service, regle, CONTROLE)[0], attendu)

    def test_pas_de_conclusion_sans_controle(self):
        for controle in ({**CONTROLE, "nb_evenements": 0}, {**CONTROLE, "nb_personnes": 4}):
            with self.assertRaises(ControleAbsent):
                decider(mesures(0.9), None, mesures(0.3), controle)
        with self.assertRaises(ControleAbsent):
            decider(mesures(math.nan), None, mesures(0.3), CONTROLE)

    def test_une_mesure_de_test_est_refusee(self):
        with self.assertRaisesRegex(ValueError, "test_aucpr_journee"):
            decider({**mesures(0.9), "test_aucpr_journee": 0.9}, None, mesures(0.3), CONTROLE)


if __name__ == "__main__":
    unittest.main()
