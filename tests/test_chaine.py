"""Aides de la chaîne complète (vigie.chaine) : quand le flux est-il à jour ? Aucune base, aucun Kafka : un faux curseur."""
import unittest

from vigie import chaine


class FauxCurseur:
    """Rend, dans l'ordre, les résultats préparés pour chaque requête SQL."""

    def __init__(self, resultats):
        self.resultats = list(resultats)
        self.courant = []

    def execute(self, requete, parametres=None):
        self.courant = self.resultats.pop(0)

    def fetchall(self):
        return self.courant

    def fetchone(self):
        return self.courant[0]


def curseur(lots, maintenant=1000.0, erreur=False):
    """flux_etat, positions de Bronze, derniers lots non vides (flux, début, fin), horloge de la base."""
    etats = [("bronze_activites", "erreur" if erreur else "actif", "q1", "panne" if erreur else ""),
             ("silver_activites", "actif", "q2", ""), ("score", "actif", "q3", "")]
    return FauxCurseur([etats, [({"activites.brutes|0": 10, "activites.brutes|1": 5},)], lots, [(maintenant,)]])


class AttenteDuFlux(unittest.TestCase):
    def test_un_lot_commence_apres_la_fin_du_precedent_a_vu_son_ecriture(self):
        lots = {"bronze_activites": (100.0, 110.0), "silver_activites": (111.0, 130.0), "score": (125.0, 200.0)}
        self.assertTrue(chaine.apres(lots, "silver_activites", "bronze_activites"))
        self.assertFalse(chaine.apres(lots, "score", "silver_activites"))  # commencé avant la fin du lot de Silver
        self.assertFalse(chaine.apres({}, "score", "silver_activites"))

    def test_etat_lu_dans_la_supervision(self):
        etat = chaine.etat_flux(curseur([("bronze_activites", 100, 110), ("silver_activites_v2", 111, 130),
                                         ("score", 131, 900)]))
        self.assertEqual(etat["positions"], {0: 10, 1: 5})
        self.assertEqual(etat["lots"]["silver_activites"], (111.0, 130.0))  # silver_activites_v2 compte comme Silver
        self.assertTrue(chaine.apres(etat["lots"], "score", "silver_activites"))
        self.assertEqual(etat["silence"], 100.0)  # depuis la fin du dernier lot, celui de score
        self.assertEqual(etat["erreurs"], {})

    def test_sans_aucun_lot_le_silence_est_infini_et_les_erreurs_remontent(self):
        etat = chaine.etat_flux(curseur([], erreur=True))
        self.assertGreater(etat["silence"], 1e8)
        self.assertEqual(etat["erreurs"], {"bronze_activites": "panne"})


if __name__ == "__main__":
    unittest.main()
