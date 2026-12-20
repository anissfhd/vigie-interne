import json
import random
import unittest
from math import log1p

from vigie.profil import CONTROLES, NB_JOURS, NB_POSTES, RANG, REGLAGES, VARIABLES, avancer

PREMIER_JOUR = 14611  # 2 janvier 2010
JOUR = 86400


def evenement(numero, ts, type_evenement="connexion", poste="PC-0001", relation="propre", extension=None, admin=False):
    return {"id_evenement": f"e{numero:06d}", "ts": ts, "type_evenement": type_evenement, "poste": poste,
            "relation_poste": relation, "extension": extension, "est_admin": admin}


def suite(graine, nb_jours=120, nb_postes=4, par_jour=12):
    """Journal aléatoire d'un employé, trié comme le contrat l'exige."""
    hasard, evenements = random.Random(graine), []
    for jour in range(PREMIER_JOUR, PREMIER_JOUR + nb_jours):
        if (jour + 3) % 7 >= 5 and hasard.random() < 0.85:
            continue
        for _ in range(hasard.randint(2, par_jour)):
            ts = jour * JOUR + hasard.choice([hasard.randint(7, 19), hasard.randint(0, 23)]) * 3600 + hasard.randint(0, 3599)
            type_evenement = hasard.choice(list(RANG))
            evenements.append(evenement(
                len(evenements), ts, type_evenement, f"PC-{hasard.randint(1, nb_postes):04d}",
                hasard.choice(["propre", "partage", "autrui"]),
                hasard.choice(["doc", "pdf", "exe"]) if type_evenement == "copie_fichier" else None))
    return sorted(evenements, key=lambda e: (e["ts"], RANG[e["type_evenement"]], e["id_evenement"]))


def derouler(evenements, profil=None, reglage=REGLAGES["v1"]):
    resultats = []
    for e in evenements:
        profil, variables = avancer(profil, e, reglage)
        resultats.append(variables)
    return profil, resultats


class TestAbsenceDeFuite(unittest.TestCase):
    def test_le_futur_ne_change_pas_le_passe(self):
        evenements = suite(1)
        moitie = len(evenements) // 2
        self.assertEqual(derouler(evenements[:moitie])[1], derouler(evenements)[1][:moitie])

    def test_ni_calendrier_ni_identite_du_poste(self):
        evenements = suite(2)
        attendu = derouler(evenements)[1]
        self.assertEqual(derouler([{**e, "ts": e["ts"] + 364 * JOUR} for e in evenements])[1], attendu)
        self.assertEqual(derouler([{**e, "poste": "X" + e["poste"][::-1]} for e in evenements])[1], attendu)

    def test_aucune_variable_interdite(self):
        interdits = ("hash", "compte", "depart", "statut", "date", "mois", "habilit", "autorise", "scenario", "etiquette", "departement")
        self.assertEqual([v for v in VARIABLES if any(mot in v for mot in interdits)], [])
        self.assertEqual(set(VARIABLES) & set(CONTROLES), set())
        self.assertEqual(len(VARIABLES), 24)


class TestLotEtFlux(unittest.TestCase):
    def test_memes_valeurs_en_un_lot_et_en_petits_lots(self):
        for graine in range(4):
            evenements, hasard = suite(graine), random.Random(graine)
            profil, flux, debut = None, [], 0
            while debut < len(evenements):
                taille = hasard.randint(1, 17)
                profil, variables = derouler(evenements[debut:debut + taille], profil)
                profil = json.loads(json.dumps(profil))  # le profil est enregistré entre deux lots
                flux += variables
                debut += taille
            with self.subTest(graine=graine):
                self.assertEqual(flux, derouler(evenements)[1])

    def test_doublon_et_retard_ne_changent_aucun_compteur(self):
        evenements = suite(3)
        profil, _ = derouler(evenements)
        avant = json.dumps(profil)
        for e in (evenements[-1], evenements[-5]):
            profil, variables = avancer(profil, e)
            self.assertEqual(variables["en_retard"], 1)
            self.assertEqual(json.dumps(profil), avant)


class TestValeurs(unittest.TestCase):
    def test_egal_a_un_calcul_qui_relit_tout_l_historique(self):
        vus, profil = [], None
        for e in suite(11, 100):
            profil, v = avancer(profil, e)
            jour, tranche = e["ts"] // JOUR, e["ts"] // 3600
            actives = sorted({x["ts"] // JOUR for x in vus if x["ts"] // JOUR < jour})[-NB_JOURS:]
            passe, n = [x for x in vus if x["ts"] // JOUR in set(actives)], len(actives)

            def rarete(condition):
                return 1 - (len({x["ts"] // JOUR for x in passe if condition(x)}) + 0.5) / (n + 1)

            def hors(x):
                return (x["ts"] // JOUR + 3) % 7 >= 5 or not 8 <= x["ts"] // 3600 % 24 < 18

            def exces(nb, habitude):
                return min(20, max(-5, (nb - habitude) / (habitude + 1) ** 0.5))

            usb = [x["ts"] for x in vus + [e] if x["type_evenement"] == "branchement_usb"]
            habitude = sum(1 for x in passe if x["type_evenement"] == "branchement_usb") / n if n else 0
            semaine = [j for j in actives if j > jour - 7]
            attendu = {
                "rarete_poste": rarete(lambda x: x["poste"] == e["poste"]),
                "rarete_heure": rarete(lambda x: x["ts"] // 3600 % 24 == tranche % 24),
                "hors_horaires_inhabituel": hors(e) * rarete(hors),
                "exces_usb": exces(sum(t // 3600 > tranche - 24 for t in usb), habitude),
                "exces_usb_7j": exces(sum(t // JOUR in {*semaine, jour} for t in usb), habitude * (len(semaine) + 1)),
                "nb_postes_24h": log1p(len({x["poste"] for x in vus + [e] if x["ts"] > e["ts"] - JOUR})),
            }
            for nom, valeur in attendu.items():
                self.assertAlmostEqual(v[nom], valeur, places=9, msg=nom)
            vus.append(e)

    def test_premiere_cle_usb_un_soir(self):
        habitude = [evenement(j * 10 + k, (PREMIER_JOUR + j) * JOUR + h * 3600, t) for j in range(2, 42) if (PREMIER_JOUR + j + 3) % 7 < 5
                    for k, (h, t) in enumerate([(9, "connexion"), (17, "deconnexion")])]
        profil, _ = derouler(habitude)
        _, v = avancer(profil, evenement(999, (PREMIER_JOUR + 45) * JOUR + 22 * 3600, "branchement_usb"))
        self.assertGreater(v["rarete_usb"], 0.95)
        self.assertGreater(v["hors_horaires_inhabituel"], 0.95)
        self.assertEqual((v["usb_24h"], v["usb_habitude"]), (1, 0.0))

    def test_premier_evenement_sans_historique(self):
        _, v = avancer(None, evenement(1, PREMIER_JOUR * JOUR + 10 * 3600))
        self.assertEqual((v["rarete_heure"], v["rarete_poste"], v["jours_historique"]), (0.5, 0.5, 0))

    def test_la_definition_des_heures_ouvrees_change_le_resultat(self):
        soir = evenement(1, (PREMIER_JOUR + 2) * JOUR + 19 * 3600)  # lundi, 19 h
        self.assertEqual(avancer(None, soir, REGLAGES["v1"])[1]["hors_horaires"], 1)
        self.assertEqual(avancer(None, soir, REGLAGES["v2"])[1]["hors_horaires"], 0)
        with self.assertRaisesRegex(ValueError, "refaire le rejeu"):
            avancer(avancer(None, soir, REGLAGES["v1"])[0], soir, REGLAGES["v2"])


class TestBornes(unittest.TestCase):
    def test_taille_du_profil_bornee(self):
        profil, resultats = derouler(suite(5, 150, 300, 120))
        self.assertLessEqual(len(profil["jours"]), NB_JOURS)
        self.assertLessEqual(len(profil["postes"]), NB_POSTES)
        self.assertLessEqual(len(profil["heures"]), 24)
        self.assertLess(len(json.dumps(profil)), 8000)
        for v in resultats:
            for nom in ("rarete_heure", "rarete_poste", "rarete_usb", "rarete_executable", "hors_horaires_inhabituel"):
                self.assertTrue(0 <= v[nom] <= 1)


if __name__ == "__main__":
    unittest.main()
