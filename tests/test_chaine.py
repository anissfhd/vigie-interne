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


def curseur(lots, maintenant=1000.0, erreur=False, repos=None):
    """flux_etat (avec le dernier repos), positions de Bronze, derniers lots non vides (flux, début, fin), horloge."""
    repos = repos or {}
    etats = [("bronze_activites", "erreur" if erreur else "actif", "q1", "panne" if erreur else "",
              repos.get("bronze_activites")),
             ("silver_activites", "actif", "q2", "", repos.get("silver_activites")),
             ("score", "actif", "q3", "", repos.get("score"))]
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

    def test_score_au_repos_apres_le_dernier_lot_de_silver_est_a_jour(self):
        # Le lot de score (125 à 140) a lu les lignes de Silver avant la fin du lot de Silver (bilan écrit après la
        # table) : seule la preuve du repos, à 150, permet de conclure.
        lots = [("bronze_activites", 100, 110), ("silver_activites", 111, 130), ("score", 125, 140)]
        etat = chaine.etat_flux(curseur(lots, repos={"score": 150.0}))
        self.assertFalse(chaine.apres(etat["lots"], "score", "silver_activites"))
        self.assertTrue(chaine.a_jour(etat, "score", "silver_activites"))
        self.assertTrue(chaine.a_jour(etat, "silver_activites", "bronze_activites"))

    def test_un_repos_ancien_ne_prouve_rien(self):
        lots = [("bronze_activites", 100, 110), ("silver_activites", 111, 130), ("score", 125, 140)]
        for instant in (120.0, 135.0):  # avant la fin du lot de Silver, puis avant la fin de son propre lot
            self.assertFalse(chaine.a_jour(chaine.etat_flux(curseur(lots, repos={"score": instant})),
                                           "score", "silver_activites"), instant)
        self.assertFalse(chaine.a_jour(chaine.etat_flux(curseur(lots)), "score", "silver_activites"))

    def test_repos_d_une_requete_arretee_ignore_et_famille_au_plus_lent(self):
        etats = [("silver_activites", "arrete", "q2", "", 500.0), ("silver_activites_v2", "actif", "q4", "", 50.0),
                 ("score", "actif", "q3", "", 300.0)]
        etat = chaine.etat_flux(FauxCurseur([etats, [], [(1000.0,)]]))  # sans Bronze : pas de lecture des positions
        self.assertEqual(etat["repos"], {"silver_activites": 50.0, "score": 300.0})

    def test_sans_aucun_lot_le_silence_est_infini_et_les_erreurs_remontent(self):
        etat = chaine.etat_flux(curseur([], erreur=True))
        self.assertGreater(etat["silence"], 1e8)
        self.assertEqual(etat["erreurs"], {"bronze_activites": "panne"})


if __name__ == "__main__":
    unittest.main()
