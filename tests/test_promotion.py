import math
import unittest

from vigie.promotion import NE_BAT_PAS_LA_REGLE, ControleAbsent, bat_la_regle, decider, version_a_inscrire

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

    def test_bat_la_regle_d_apres_la_decision(self):
        """Lu par la bascule dans les étiquettes du candidat : seul « ne bat pas la règle simple » l'écarte partout."""
        regle = mesures(0.30)
        refus = [decider(candidat, en_service, regle, CONTROLE)
                 for candidat, en_service in ((mesures(0.30), None), (mesures(0.60, 7), mesures(0.40)),
                                              (mesures(0.405), mesures(0.40)))]
        self.assertEqual([promu for promu, _ in refus], [False, False, False])
        self.assertEqual([bat_la_regle("refuse", motif) for _, motif in refus], [False, True, True])
        self.assertEqual(refus[0][1], NE_BAT_PAS_LA_REGLE)
        self.assertTrue(bat_la_regle("promu", decider(mesures(0.31), None, regle, CONTROLE)[1]))
        self.assertTrue(bat_la_regle("deja_en_service", "déjà en service"))
        self.assertFalse(bat_la_regle(None, None), "sans décision, rien ne prouve qu'il bat la règle")
        self.assertFalse(bat_la_regle("refuse", None))


class TestInscription(unittest.TestCase):
    """Ligne de supervision.versions_actives écrite après une décision (constat : une promotion de la v2 pendant le
    rejeu mettait son modèle en service alors que la v1 notait encore)."""

    @staticmethod
    def decision(reglage="v1", code="promu", avant="regle"):
        return {"reglage": reglage, "decision": code, "candidat": {"version": "4"}, "en_service_avant": avant}

    def test_reglage_en_service(self):
        self.assertEqual(version_a_inscrire(self.decision(), "v1"), "4")
        self.assertEqual(version_a_inscrire(self.decision(avant="3"), "v1"), "4")
        self.assertEqual(version_a_inscrire(self.decision(code="refuse"), "v1"), "regle",
                         "règle gardée : de nouveau inscrite, avec les seuils de la session décidée")
        self.assertIsNone(version_a_inscrire(self.decision(code="refuse", avant="3"), "v1"), "le modèle 3 reste")
        self.assertIsNone(version_a_inscrire({"reglage": "v1", "decision": "deja_en_service", "candidat": {"version": "4"}},
                                             "v1"))

    def test_reglage_hors_service_rien_n_est_ecrit(self):
        for code in ("promu", "refuse", "deja_en_service"):
            for avant in ("regle", "3"):
                with self.subTest(decision=code, en_service_avant=avant):
                    self.assertIsNone(version_a_inscrire(self.decision("v2", code, avant), "v1"))


if __name__ == "__main__":
    unittest.main()
