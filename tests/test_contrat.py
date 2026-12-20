import json
import random
import re
import unittest
from collections import defaultdict
from datetime import date, datetime

from vigie.sources import contrat as c

COPIE = ["{A1B2-C3DE45FG-6789HIJK}", "03/04/2010 08:15:30", "ABC0123", "PC-0001", "X1Y2Z3W4.zip", "50-4B-03-04-14 un deux trois"]
CONNEXION = ["{A1B2-C3DE45FG-6789HIJK}", "03/04/2010 08:15:30", "ABC0123", "PC-0001", "Logon"]
CONNUS = {"ABC0123"}


class TestMessages(unittest.TestCase):
    def test_conversion_a_l_octet_pres(self):
        self.assertEqual(c.encoder(c.vers_message("file", COPIE)).decode(), (
            '{"version":1,"id_evenement":"FIC-A1B2-C3DE45FG-6789HIJK","journal":"fichiers","type_evenement":"copie_fichier",'
            '"horodatage":"2010-03-04T08:15:30","id_employe":"ABC0123","id_poste":"PC-0001","fichier":{"extension":"zip",'
            '"type_reel":"zip","extension_coherente":true,"nb_mots":3},"origine":"rejeu"}'))

    def test_nom_et_contenu_du_fichier_ne_sortent_jamais(self):
        texte = c.encoder(c.vers_message("file", COPIE)).decode()
        self.assertNotIn("X1Y2Z3W4", texte)
        self.assertNotIn("deux", texte)

    def test_fichier_deguise(self):
        self.assertEqual(c.decrire_fichier("notes.txt", "50-4B-03-04-14 a")["extension_coherente"], False)
        self.assertEqual(c.decrire_fichier("notes.txt", "68-65-6C-6C a")["type_reel"], "texte")
        self.assertEqual(c.decrire_fichier("sans_extension", ""), {"extension": "", "type_reel": "inconnu", "extension_coherente": False, "nb_mots": 0})

    def test_chaque_anomalie_donne_son_code(self):
        connexion, copie = c.vers_message("logon", CONNEXION), c.vers_message("file", COPIE)
        self.assertEqual([c.controler(c.encoder(m), CONNUS) for m in (connexion, copie)], [[], []])
        sans_identifiant = {k: v for k, v in connexion.items() if k != "id_evenement"}
        anomalies = {
            "json_illisible": c.encoder(connexion)[:60], "champ_absent": c.encoder(sans_identifiant),
            "employe_invalide": c.encoder({**connexion, "id_employe": "?12"}), "employe_inconnu": c.encoder({**connexion, "id_employe": "ZZZ9999"}),
            "poste_invalide": c.encoder({**connexion, "id_poste": "POSTE-12"}),
            "horodatage_invalide": c.encoder({**connexion, "horodatage": "2011-02-30T25:61:00"}),
            "horodatage_hors_periode": c.encoder({**connexion, "horodatage": "2099-01-01T00:00:00"}),
            "type_inconnu": c.encoder({**connexion, "type_evenement": "teleportation"}),
            "journal_incoherent": c.encoder({**connexion, "journal": "usb"}), "fichier_incoherent": c.encoder({**copie, "fichier": None}),
        }
        for code, brut in anomalies.items():
            with self.subTest(code=code):
                self.assertEqual(c.controler(brut, CONNUS), [code])


class TestPostes(unittest.TestCase):
    def test_attribution_partage_et_conflit(self):
        connexions = [(f"j{j}", e, f"P-{e}") for j in range(5) for e in "ABCDEFGHIJKL"]
        connexions += [(f"j{j}", e, "COMMUN") for j in range(5) for e in "ABCDEFGHIJKL"]
        postes, conflits = c.construire_postes(connexions)
        self.assertEqual((conflits, sum(p["type_poste"] == "attribue" for p in postes)), (0, 12))
        self.assertEqual(next(p for p in postes if p["id_poste"] == "COMMUN")["type_poste"], "partage")
        postes, conflits = c.construire_postes([("j1", "A", "P1"), ("j2", "A", "P1"), ("j1", "B", "P1")])
        self.assertEqual((conflits, postes[0]["id_employe_attribue"]), (1, "A"))

    def test_relation(self):
        poste = {"type_poste": "attribue", "id_employe_attribue": "A", "date_effet": "2010-02-01T00:00:00"}
        self.assertEqual([c.relation_poste(e, poste, h) for e, h in (("A", "2010-02-01T00:00:00"), ("B", "2010-03-01T00:00:00"), ("A", "2010-01-31T23:59:59"))],
                         ["personnel", "autrui", "inconnu"])
        self.assertEqual(c.relation_poste("A", {**poste, "type_poste": "partage"}, "2010-03-01T00:00:00"), "partage")
        self.assertEqual(c.relation_poste("A", None, "2010-03-01T00:00:00"), "inconnu")


class TestSimulation(unittest.TestCase):
    def test_tirage_de_reference(self):
        self.assertEqual(c.tirage("essai", "ABC0123"), 0.488978698556408)
        self.assertEqual(c.identifiant_simule("2011-05-18", "ABC0123", 0, "connexion"), "GEN-289089D88EC1FB26480E")
        self.assertEqual([c.mois_suivant(m) for m in ("2010-01", "2010-11", "2010-12")], ["2010-02", "2010-12", "2011-01"])

    def test_revue_des_droits_sans_regard_vers_le_futur(self):
        hasard, employes, mois = random.Random(3), [f"ABC{i:04d}" for i in range(200)], ["2010-01"]
        while len(mois) < 12:
            mois.append(c.mois_suivant(mois[-1]))
        depart = {e: hasard.choice(mois + [None] * 60) for e in employes}
        presents = {m: {e for e in employes if depart[e] is None or depart[e] > m} for m in mois}
        usages = {m: {e for i, e in enumerate(employes) if (depart[e] is None or depart[e] >= m) and hasard.random() < (0.6 if i % 3 == 0 else 0.02)} for m in mois}

        def derouler(nombre):
            etat, dernier, decisions = {}, {}, []
            for m in mois[:nombre]:
                decisions += [(c.mois_suivant(m), *d) for d in c.revue_usb(m, mois[0], usages[m], presents[m], etat, dernier)]
            return decisions

        toutes = derouler(12)
        self.assertEqual({d[3] for d in toutes}, {"usage_constate", "regularisation", "non_usage", "depart"})
        for k in range(1, 13):
            self.assertEqual(derouler(k), [d for d in toutes if d[0] <= c.mois_suivant(mois[k - 1])])

    def test_journee_simulee(self):
        dernier_jour, modeles = date(2011, 5, 16), defaultdict(list)
        for semaine in range(4):
            jour = date(2011, 4, 25 + 7 * semaine) if semaine == 0 else date(2011, 5, 2 + 7 * (semaine - 1))
            for rang, (h, table, activite) in enumerate(((8, "logon", "Logon"), (10, "device", "Connect"), (17, "logon", "Logoff"))):
                ligne = [f"{{A1B2-C3DE4{semaine}FG-678{rang}HIJK}}", f"{jour:%m/%d/%Y} {h:02d}:30:00", "ABC0123", "PC-0001", activite]
                modeles[jour, "ABC0123"].append(c.vers_message(table, ligne))
        lundi = date(2011, 5, 23)
        sans_droit = c.evenements_du_jour(lundi, modeles, CONNUS, set(), dernier_jour)
        avec_droit = c.evenements_du_jour(lundi, modeles, CONNUS, CONNUS, dernier_jour)
        self.assertEqual([m["type_evenement"] for m in sans_droit], ["connexion", "deconnexion"])
        self.assertEqual([m["type_evenement"] for m in avec_droit], ["connexion", "branchement_usb", "deconnexion"])
        self.assertEqual(avec_droit, c.evenements_du_jour(lundi, modeles, CONNUS, CONNUS, dernier_jour))
        self.assertTrue(all(m["horodatage"].startswith("2011-05-23") and not c.controler(c.encoder(m), CONNUS) for m in avec_droit))

    def test_menace_de_demonstration(self):
        menace = c.scenario_menace("fuite_usb", datetime(2011, 5, 18, 23, 30), "ABC0123", "PC-0001", 18)
        self.assertEqual(len(menace), 22)
        self.assertEqual(menace, sorted(menace, key=c.cle_tri))
        self.assertFalse(any(c.controler(c.encoder(m), CONNUS) for m in menace))
        # Rien dans le message ne dit qu'il s'agit d'une menace.
        self.assertTrue(all(re.fullmatch("GEN-[0-9A-F]{20}", m["id_evenement"]) and m["origine"] == "generateur" for m in menace))
        self.assertNotIn("fuite", json.dumps(menace))

    def test_horloge(self):
        horloge = c.Horloge(datetime(2011, 5, 18), 60, 1000.0)
        self.assertEqual(horloge.lire(1060.0), datetime(2011, 5, 18, 1))
        self.assertEqual(c.prochain(datetime(2011, 5, 18, 22, 30), 22, 30), datetime(2011, 5, 19, 22, 30))


if __name__ == "__main__":
    unittest.main()
