import unittest

from vigie.profil import avancer
from vigie.regles import action_a_publier, construire_alerte, expliquer, gravite, motifs

NORMAL = {"statut_employe": "actif", "usb_autorise": True}
HABITUE = {"jours_historique": 60, "est_admin": 0, "hors_horaires_inhabituel": 0.95, "rarete_poste": 0.99}


def evt(type_evenement, relation="propre"):
    return {"type_evenement": type_evenement, "relation_poste": relation}


def signal(numero, score, raisons, jour=10, employe="h"):
    return {"id_evenement": f"e{numero}", "employe_pseudo": employe, "ts": jour * 86400 + numero, "score": score, "motifs": raisons}


class TestMotifs(unittest.TestCase):
    def verifier(self, attendu, evenement, variables=None, contexte=None, score=0.1):
        self.assertEqual(motifs(evenement, {**HABITUE, **(variables or {})}, {**NORMAL, **(contexte or {})}, score, seuil=0.8), attendu)

    def test_score_du_modele(self):
        self.verifier(["score_modele"], evt("connexion"), score=0.8)
        self.verifier([], evt("connexion"), score=0.79)
        self.verifier([], evt("connexion"), {"jours_historique": 19}, score=0.99)  # trop peu de recul

    def test_compte_parti(self):
        self.verifier(["compte_parti"], evt("connexion"), contexte={"statut_employe": "parti"})

    def test_usb_sans_habilitation(self):
        self.verifier(["usb_sans_habilitation"], evt("branchement_usb"), contexte={"usb_autorise": False})
        self.verifier([], evt("retrait_usb"), contexte={"usb_autorise": False})
        self.verifier([], evt("branchement_usb"), contexte={"usb_autorise": None})  # droits pas encore décidés

    def test_poste_d_un_collegue_hors_horaires(self):
        self.verifier(["poste_autrui_hors_horaires"], evt("connexion", "autrui"))
        self.verifier([], evt("connexion", "partage"))
        self.verifier([], evt("connexion", "autrui"), {"est_admin": 1})
        self.verifier([], evt("connexion", "autrui"), {"hors_horaires_inhabituel": 0.5})
        self.verifier([], evt("connexion", "autrui"), {"rarete_poste": 0.5})


class TestAlertes(unittest.TestCase):
    def test_gravite(self):
        for attendu, raisons, score in (
            ("critique", ["compte_parti"], 0.1), ("critique", ["score_modele", "usb_sans_habilitation"], 0.98),
            ("elevee", ["score_modele"], 0.98), ("elevee", ["score_modele", "usb_sans_habilitation"], 0.85),
            ("moyenne", ["score_modele"], 0.85), ("moyenne", ["usb_sans_habilitation"], 0.99),
            ("faible", ["poste_autrui_hors_horaires"], 0.99),
        ):
            with self.subTest(raisons=raisons, score=score):
                self.assertEqual(gravite(raisons, score, seuil_critique=0.97), attendu)

    def test_un_message_a_l_ouverture_puis_seulement_si_la_gravite_augmente(self):
        signaux = [signal(0, 0.2, ["poste_autrui_hors_horaires"]), signal(1, 0.85, ["score_modele"]),
                   signal(2, 0.86, ["score_modele"]), signal(3, 0.99, ["score_modele", "usb_sans_habilitation"])]
        publiee, envois = None, []
        for fin in range(1, 5):
            alerte = construire_alerte(signaux[:fin], 0.97, "v1")
            action = action_a_publier(alerte, publiee, {})
            publiee = alerte["gravite"] if action else publiee
            envois.append((alerte["gravite"], action))
        self.assertEqual(envois, [("faible", "ouverture"), ("elevee", "aggravation"), ("elevee", None), ("critique", "aggravation")])

    def test_rejouer_les_memes_signaux_donne_la_meme_alerte(self):
        signaux = [signal(i, 0.9, ["score_modele"]) for i in range(3)]
        alerte = construire_alerte(signaux, 0.97, "v1")
        self.assertEqual(construire_alerte(signaux[::-1] + signaux, 0.97, "v1"), alerte)
        self.assertEqual(alerte["nb_signaux"], 3)
        self.assertNotEqual(construire_alerte(signaux, 0.97, "v2")["id_alerte"], alerte["id_alerte"])

    def test_melange_de_jours_ou_d_employes_refuse(self):
        for autre in (signal(9, 0.9, ["score_modele"], jour=11), signal(9, 0.9, ["score_modele"], employe="autre")):
            with self.assertRaises(ValueError):
                construire_alerte([signal(1, 0.9, ["score_modele"]), autre], 0.97, "v1")

    def test_silence_de_sept_jours_pour_les_regles_seules(self):
        alerte = construire_alerte([signal(1, 0.1, ["usb_sans_habilitation"])], 0.97, "v1")
        self.assertIsNone(action_a_publier(alerte, None, {"usb_sans_habilitation": 4}))
        self.assertEqual(action_a_publier(alerte, None, {"usb_sans_habilitation": 3}), "ouverture")
        self.assertEqual(action_a_publier(alerte, None, {"poste_autrui_hors_horaires": 9}), "ouverture")
        parti = construire_alerte([signal(1, 0.1, ["compte_parti"])], 0.97, "v1")
        self.assertEqual(action_a_publier(parti, None, {"compte_parti": 9}), "ouverture")


class TestExplications(unittest.TestCase):
    def test_trois_raisons_au_plus_et_aucune_si_tout_est_normal(self):
        _, normales = avancer(None, {"id_evenement": "a", "ts": 14613 * 86400 + 36000, "type_evenement": "connexion", "poste": "PC-1"})
        self.assertEqual(expliquer(normales), [])
        suspectes = {**normales, "exces_usb": 4.0, "usb_24h": 9, "usb_habitude": 1.8, "rarete_usb": 0.9,
                     "hors_horaires_inhabituel": 0.9, "exces_copies": 5.0}
        raisons = expliquer(suspectes)
        self.assertEqual([r["variable"] for r in raisons], ["exces_usb", "rarete_usb", "hors_horaires_inhabituel"])
        self.assertIn("9 branchements USB en 24 h, contre 1,8 par jour", raisons[0]["texte"])


if __name__ == "__main__":
    unittest.main()
