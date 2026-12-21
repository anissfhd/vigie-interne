"""Générateur : journées simulées, départ après le temps métier atteint, scénario de menace et vérité de démonstration."""
import argparse
import io
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

import fabrique
from sources_faux import FausseBarriere, FausseBase, FausseMontre, FauxEmetteur, copie_du_jeu, ouvrir
from vigie import pseudo
from vigie.sources import amorcer, contrat, generateur, outils
from vigie.sources.dossier import Dossier
from vigie.sources.topics import Lu, Topics

TOPICS = Topics()


def silence(*_):
    pass


class TestOptions(unittest.TestCase):
    def test_moments(self):
        self.assertEqual(generateur.moment("22:30"), (22, 30))
        self.assertEqual(generateur.moment("prochain:07:05"), (7, 5))
        self.assertEqual(generateur.moment("2011-06-01"), datetime(2011, 6, 1))
        for faux in ("24:00", "prochain:2011-06-01", "demain"):
            with self.assertRaises(argparse.ArgumentTypeError):
                generateur.moment(faux)

    def test_resoudre_une_heure_compte_le_depart_lui_meme(self):
        depart = datetime(2010, 7, 1, 22, 30)
        self.assertEqual(generateur.resoudre((22, 30), depart), depart)
        self.assertEqual(generateur.resoudre((7, 0), depart), datetime(2010, 7, 2, 7, 0))


class TestArret(unittest.TestCase):
    def test_sans_generateur_en_marche(self):
        sortie = io.StringIO()
        with mock.patch.object(generateur, "FICHIER_PID", Path(tempfile.mkdtemp()) / "absent.pid"), redirect_stdout(sortie):
            self.assertEqual(generateur.main(["--arreter"]), 0)
        self.assertIn("aucun générateur", sortie.getvalue())


class TestDepart(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dossier = Dossier(fabrique.prepare())

    def test_jamais_avant_la_fin_des_donnees_ni_avant_le_temps_atteint(self):
        debut = self.dossier.debut_simulation
        self.assertEqual(generateur.depart(self.dossier, None), debut)
        self.assertEqual(generateur.depart(self.dossier, datetime(2010, 5, 3)), debut)
        atteint = datetime(2010, 7, 3, 9, 15, 2)
        self.assertEqual(generateur.depart(self.dossier, atteint), atteint + timedelta(seconds=1))
        self.assertEqual(generateur.depart(self.dossier, atteint, (22, 30)), datetime(2010, 7, 3, 22, 30))
        self.assertEqual(generateur.depart(self.dossier, atteint, datetime(2010, 7, 1), sortie=silence), atteint + timedelta(seconds=1))

    def test_temps_atteint_ignore_les_messages_illisibles_ou_hors_periode(self):
        coffre = {"EMP0001": fabrique.coffre()["EMP0001"], "INCONNU": (pseudo.PSEUDO_INCONNU, bytes(32))}
        nom, cle = coffre["EMP0001"]
        base = {**fabrique.messages()[0], "id_employe": "EMP0001"}

        def lu(message, cle_scellement=cle):
            return Lu("t", 0, 0, nom.encode(), pseudo.sceller(contrat.encoder(message), cle_scellement, nom), 0)

        lus = [lu({**base, "horodatage": "2010-07-02T08:00:00"}), lu({**base, "horodatage": "2099-01-01T00:00:00"}),
               lu({**base, "horodatage": "2010-07-09T08:00:00"}, cle_scellement=bytes(32))]
        self.assertEqual(outils.dernier_temps_metier(lus, coffre), datetime(2010, 7, 2, 8, 0))
        self.assertIsNone(outils.dernier_temps_metier([], coffre))


class TestCible(unittest.TestCase):
    CIBLES = [("EMP0001", "PC-0001"), ("EMP0002", "PC-0002"), ("EMP0003", "PC-0003"), ("EMP0004", "PC-0004")]

    def test_tirage_parmi_les_cibles_permises(self):
        statuts = {e: "actif" for e, _ in self.CIBLES} | {"EMP0004": "parti"}
        choisie = generateur.choisir_cible(self.CIBLES, statuts, usb={"EMP0002"}, exclus=set(), deja={"EMP0003"})
        self.assertEqual(choisie, ("EMP0001", "PC-0001"))
        tous = generateur.choisir_cible(self.CIBLES[:3], {e: "actif" for e, _ in self.CIBLES}, set(), set(), set())
        self.assertEqual(tous, min(self.CIBLES[:3], key=lambda c: contrat.tirage("cible", c[0])))
        with self.assertRaises(generateur.Refus):
            generateur.choisir_cible(self.CIBLES, statuts, {"EMP0001", "EMP0002"}, set(), {"EMP0003"})

    def test_cible_demandee(self):
        statuts = {e: "actif" for e, _ in self.CIBLES}
        self.assertEqual(generateur.choisir_cible(self.CIBLES, statuts, set(), set(), {"EMP0002"}, "EMP0002"), ("EMP0002", "PC-0002"))
        with self.assertRaises(generateur.Refus):
            generateur.choisir_cible(self.CIBLES, statuts, set(), set(), set(), "EMP0090")
        with self.assertRaises(generateur.Refus):
            generateur.choisir_cible(self.CIBLES, statuts | {"EMP0001": "parti"}, set(), set(), set(), "EMP0001")


class TestSimulation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ["VIGIE_CLE_REGISTRE"] = fabrique.CLE_REGISTRE.hex()
        os.environ["VIGIE_JEU"] = "essai"
        cls.dossier = Dossier(copie_du_jeu())
        cls.base = FausseBase()
        amorcer.charger_donnees(cls.base, cls.dossier)
        cls.base.ecrire(changements=cls.dossier.changements())  # état RH à la fin du rejeu
        cls.coffre = cls.base.coffre()
        cls.debut = cls.dossier.debut_simulation              # jeudi 2010-07-01
        cls.fin = cls.debut + timedelta(days=5)
        statuts, usb = cls.base.statuts(), cls.base.droits_usb()
        cls.cible, cls.poste = generateur.choisir_cible(cls.dossier.cibles(), statuts, usb, set(), set())
        cls.menace = contrat.scenario_menace("fuite_usb", datetime(2010, 7, 1, 23, 0), cls.cible, cls.poste, 18)
        cls.emetteur = FauxEmetteur()
        barriere = FausseBarriere(cls.emetteur, TOPICS.activites)
        cls.simulation = generateur.Generateur(cls.dossier, cls.base, cls.emetteur, barriere, TOPICS, cls.debut, cls.fin, 0.0,
                                               cls.coffre, set(), cls.menace, publies={}, sortie=silence)
        cls.bilan = cls.simulation.executer()
        cls.messages = ouvrir(cls.emetteur.du_topic(TOPICS.activites), cls.coffre)

    def test_messages_valides_dans_l_ordre_et_dans_la_periode(self):
        self.assertGreater(len(self.messages), 500)  # trois jours ouvrés et un week-end
        horodatages = [m["horodatage"] for m in self.messages]
        self.assertEqual(horodatages, sorted(horodatages))
        self.assertTrue(outils.texte(self.debut) <= horodatages[0] and horodatages[-1] < outils.texte(self.fin))
        connus = set(self.coffre)
        self.assertEqual([m for m in self.messages if contrat.controler(contrat.encoder(m), connus)], [])
        self.assertEqual({m["origine"] for m in self.messages}, {"generateur"})
        identifiants = [m["id_evenement"] for m in self.messages]
        self.assertEqual(len(set(identifiants)), len(identifiants))
        self.assertTrue(all(i.startswith("GEN-") for i in identifiants))

    def test_journees_rejouees_par_les_seuls_actifs_et_droits_respectes(self):
        statuts, usb = self.base.statuts(), self.base.droits_usb()
        ordinaires = [m for m in self.messages if m["id_evenement"] not in self.simulation.ids_menace]
        self.assertTrue(all(statuts[m["id_employe"]] == "actif" for m in ordinaires))
        self.assertTrue(all(m["journal"] == "connexions" or m["id_employe"] in usb for m in ordinaires))
        par_jour = {}
        for m in ordinaires:
            par_jour.setdefault(m["horodatage"][:10], []).append(m)
        attendu = contrat.evenements_du_jour(self.debut.date(), self.dossier.modeles(),
                                             {e for e in self.dossier.modeles().employes if statuts.get(e) == "actif"}, usb,
                                             self.dossier.dernier_jour_modele)
        self.assertEqual(par_jour["2010-07-01"], attendu)

    def test_menace_entiere_et_verite_ecrite(self):
        menace = [m for m in self.messages if m["id_evenement"] in self.simulation.ids_menace]
        self.assertEqual(menace, self.menace)
        self.assertEqual(len(menace), 22)
        self.assertEqual(self.bilan.menace, 22)
        self.assertNotIn(self.cible, self.base.droits_usb())
        verite = outils.lire_csv(self.dossier.journaux / "verite_demo.csv")
        self.assertEqual([v["id_evenement"] for v in verite], [m["id_evenement"] for m in self.menace])
        self.assertEqual({v["id_employe"] for v in verite}, {self.cible})
        cles_kafka = {c.decode() for (c, _), m in zip(self.emetteur.du_topic(TOPICS.activites), self.messages)
                      if m["id_evenement"] in self.simulation.ids_menace}
        self.assertEqual(cles_kafka, {self.coffre[self.cible][0]})

    def test_l_horloge_commune_fixe_la_cadence(self):
        montre = FausseMontre()
        emetteur = FauxEmetteur(montre)
        debut, fin = datetime(2010, 7, 5, 8, 0), datetime(2010, 7, 5, 14, 0)
        simulation = generateur.Generateur(self.dossier, self.base, emetteur, None, TOPICS, debut, fin, 3600.0, self.coffre,
                                           set(), publies={}, sortie=silence, montre=montre)
        depart = montre()
        bilan = simulation.executer()
        self.assertGreater(bilan.messages, 0)
        ecoule = (datetime.fromisoformat(bilan.dernier) - debut).total_seconds() / 3600.0
        self.assertGreaterEqual(montre() - depart, ecoule)
        self.assertLess(montre() - depart, ecoule + 1.0)


if __name__ == "__main__":
    unittest.main()
