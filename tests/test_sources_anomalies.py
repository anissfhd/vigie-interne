"""Anomalies : chaque type donne exactement son code de rejet, ou le destin annoncé (doublon, conflit, retard)."""
import argparse
import json
import re
import unittest
from datetime import datetime, timedelta

import fabrique
from vigie import pseudo
from vigie.sources import anomalies, contrat
from vigie.sources.base_rh import INCONNU
from vigie.sources.dossier import Dossier

# Contrôle n° 5 de Silver (traitements.md, § 3.4), absent de contrat.controler.
IDENTIFIANT_SILVER = re.compile(r"((CNX|USB|FIC)-[A-Z0-9]{4}-[A-Z0-9]{8}-[A-Z0-9]{8}|GEN-[0-9A-F]{20})")
INSTANT = datetime(2010, 7, 2, 10, 30)


class TestAnomalies(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dossier = Dossier(fabrique.prepare())
        cls.coffre = {**fabrique.coffre(), INCONNU: (pseudo.PSEUDO_INCONNU, bytes(range(100, 132)))}
        statuts = {e: "actif" for e in fabrique.coffre()}
        cls.bases = anomalies.bases_possibles(cls.dossier, statuts, cls.coffre, set())
        cls.fabrique = anomalies.Fabrique(cls.bases, cls.coffre, INSTANT)
        cls.cles = {nom: cle for nom, cle in cls.coffre.values()}
        cls.connus = set(fabrique.coffre())

    def ouvrir(self, envoi):
        return pseudo.ouvrir(envoi.valeur, self.cles[envoi.cle], envoi.cle)

    def test_bases_de_vraies_connexions_d_employes_actifs(self):
        self.assertGreater(len(self.bases), 10)
        self.assertTrue(all(m["type_evenement"] == "connexion" for m in self.bases))
        self.assertEqual(len({m["id_employe"] for m in self.bases}), len(self.bases))

    def test_chaque_defaut_de_la_source_donne_exactement_son_code(self):
        for type_anomalie in ("json_illisible", "champ_absent", "employe_invalide", "employe_inconnu", "poste_invalide",
                              "horodatage_invalide", "horodatage_hors_periode", "type_inconnu", "journal_incoherent",
                              "fichier_incoherent"):
            with self.subTest(type_anomalie):
                envois = self.fabrique.construire(type_anomalie, 0)
                self.assertEqual(len(envois), 1)
                self.assertEqual(contrat.controler(self.ouvrir(envois[0]), self.connus), [type_anomalie])
                self.assertEqual(envois[0].code_attendu, type_anomalie)

    def test_employe_hors_coffre_scelle_avec_la_cle_technique(self):
        for type_anomalie in ("employe_invalide", "employe_inconnu"):
            self.assertEqual(self.fabrique.construire(type_anomalie, 0)[0].cle, pseudo.PSEUDO_INCONNU)

    def test_identifiant_invalide_pour_silver_seulement(self):
        envoi, = self.fabrique.construire("identifiant_invalide", 0)
        message = json.loads(self.ouvrir(envoi))
        self.assertEqual(contrat.controler(self.ouvrir(envoi), self.connus), [])
        self.assertIsNone(IDENTIFIANT_SILVER.fullmatch(message["id_evenement"]))

    def test_doublon_et_conflit(self):
        premier, second = self.fabrique.construire("doublon", 0)
        self.assertEqual(self.ouvrir(premier), self.ouvrir(second))
        self.assertNotEqual(premier.valeur, second.valeur)  # nonce différent, même contenu
        self.assertEqual(contrat.controler(self.ouvrir(premier), self.connus), [])
        a, b = (json.loads(self.ouvrir(e)) for e in self.fabrique.construire("conflit_identifiant", 0))
        self.assertEqual(a["id_evenement"], b["id_evenement"])
        self.assertNotEqual(a["horodatage"], b["horodatage"])
        self.assertEqual(a["horodatage"][:7], b["horodatage"][:7])
        self.assertEqual(contrat.controler(contrat.encoder(b), self.connus), [])

    def test_defauts_de_chiffrement(self):
        absente, = self.fabrique.construire("cle_absente", 0)
        self.assertNotIn(absente.cle, self.cles)
        self.assertRegex(absente.cle, r"^E[0-9a-f]{20}$")
        for type_anomalie in ("mauvaise_cle", "valeur_abimee"):
            envoi, = self.fabrique.construire(type_anomalie, 0)
            self.assertIn(envoi.cle, self.cles)
            with self.assertRaises(Exception):
                self.ouvrir(envoi)
            self.assertEqual(envoi.code_attendu, "dechiffrement_impossible")

    def test_retard_dans_la_meme_partition(self):
        ancre, tardif = self.fabrique.construire("retard", 0)
        self.assertEqual(ancre.cle, tardif.cle)
        a, t = json.loads(self.ouvrir(ancre)), json.loads(self.ouvrir(tardif))
        self.assertEqual(datetime.fromisoformat(a["horodatage"]) - datetime.fromisoformat(t["horodatage"]), timedelta(hours=2))
        self.assertEqual(contrat.controler(self.ouvrir(tardif), self.connus), [])

    def test_identifiants_tous_differents_et_messages_dates_du_temps_choisi(self):
        envois = [e for t in anomalies.GROUPES["tout"] for r in range(3) for e in self.fabrique.construire(t, r)]
        valides = [json.loads(self.ouvrir(e)) for e in envois
                   if e.type_anomalie not in ("json_illisible", "mauvaise_cle", "valeur_abimee", "cle_absente")]
        lisibles = [m for m in valides if "id_evenement" in m]
        attendus = {e.id_evenement for e in envois if e.type_anomalie not in ("doublon", "conflit_identifiant")}
        self.assertEqual(len(attendus), len([e for e in envois if e.type_anomalie not in ("doublon", "conflit_identifiant")]))
        self.assertTrue(all(m["origine"] == "generateur" for m in lisibles))

    def test_choix_des_types(self):
        self.assertEqual(anomalies.types_demandes("defaut"), anomalies.GROUPES["defaut"])
        self.assertNotIn("cle_absente", anomalies.GROUPES["defaut"])
        self.assertNotIn("retard", anomalies.GROUPES["defaut"])
        self.assertEqual(anomalies.types_demandes("doublon,chiffrement,doublon"), ["doublon", "cle_absente", "mauvaise_cle", "valeur_abimee"])
        with self.assertRaises(argparse.ArgumentTypeError):
            anomalies.types_demandes("teleportation")
        self.assertEqual(set(anomalies.GROUPES["tout"]), set(anomalies.TYPES))


if __name__ == "__main__":
    unittest.main()
