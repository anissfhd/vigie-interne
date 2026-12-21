"""Rejeu et amorçage sur le jeu d'essai, avec une base, un producteur et une barrière en mémoire."""
import contextlib
import io
import json
import os
import unittest
from collections import Counter
from datetime import datetime

import fabrique
from sources_faux import FausseBarriere, FausseBase, FausseMontre, FauxEmetteur, copie_du_jeu, ouvrir
from vigie import pseudo
from vigie.sources import amorcer, contrat
from vigie.sources.base_rh import INCONNU, VERROU
from vigie.sources.dossier import Dossier
from vigie.sources.rejeu import Rejeu
from vigie.sources.topics import Topics

TOPICS = Topics()


def silence(*_):
    pass


def etat_attendu(jusqu_au: str) -> dict:
    """Dernière version de chaque ligne RH dont la date d'effet est au plus `jusqu_au`."""
    etat = {"employes": {}, "habilitations": {}}
    for c in fabrique.changements():
        if c["date_effet"] <= jusqu_au:
            v = c["valeurs"]
            cle = (v["id_employe"],) if c["table"] == "employes" else (v["id_employe"], v["type_habilitation"])
            etat[c["table"]][cle] = v
    return etat


class Rejeux(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ["VIGIE_CLE_REGISTRE"] = fabrique.CLE_REGISTRE.hex()
        os.environ["VIGIE_JEU"] = "essai"
        cls.dossier = Dossier(copie_du_jeu())
        cls.messages = list(fabrique.messages())

    def nouvelle_base(self) -> FausseBase:
        base = FausseBase()
        amorcer.charger_donnees(base, self.dossier)
        return base

    @classmethod
    def rejouer(cls, base, jusqu_au=None, publies=None, facteur=0.0, montre=None):
        emetteur = FauxEmetteur(montre)
        barriere = FausseBarriere(emetteur, TOPICS.activites)
        rejeu = Rejeu(cls.dossier, base, emetteur, barriere, TOPICS, facteur=facteur, jusqu_au=jusqu_au,
                      publies={} if publies is None else publies, sortie=silence, **({"montre": montre} if montre else {}))
        return rejeu, rejeu.executer(), emetteur, barriere


class TestAmorcage(Rejeux):
    def test_une_cle_par_employe_et_l_etat_du_debut(self):
        base = FausseBase()
        bilan = amorcer.charger_donnees(base, self.dossier)
        ids = {c["valeurs"]["id_employe"] for c in fabrique.changements() if c["table"] == "employes"}
        self.assertEqual(set(base.cles), ids | {INCONNU})
        self.assertEqual(base.cles[INCONNU][0], pseudo.PSEUDO_INCONNU)
        for identifiant, (nom, cle) in base.cles.items():
            if identifiant != INCONNU:
                self.assertEqual(nom, pseudo.pseudo_employe(cle, identifiant))
        self.assertEqual(len({cle for _, cle in base.cles.values()}), len(base.cles))  # clés tirées au hasard, toutes différentes
        attendu = etat_attendu(self.dossier.reperes["debut_donnees"])
        self.assertEqual(base.lignes["employes"], attendu["employes"])
        self.assertEqual(base.lignes["habilitations"], attendu["habilitations"])
        self.assertEqual(bilan["cles_creees"], len(ids) + 1)

    def test_relancer_ne_change_rien(self):
        base = self.nouvelle_base()
        avant = (dict(base.cles), {t: dict(l) for t, l in base.lignes.items()})
        bilan = amorcer.charger_donnees(base, self.dossier)
        self.assertEqual((bilan["cles_creees"], bilan["lignes_modifiees"]), (0, 0))
        self.assertEqual((base.cles, base.lignes), avant)

    def test_un_employe_efface_n_est_jamais_recree(self):
        base = self.nouvelle_base()
        base.effacer("EMP0007", "DEM-1", pseudo.empreinte_registre(fabrique.CLE_REGISTRE, "EMP0007"))
        amorcer.charger_donnees(base, self.dossier)
        self.assertNotIn("EMP0007", base.cles)
        self.assertNotIn(("EMP0007",), base.lignes["employes"])

    def test_coffre_charge_sous_le_verrou_des_producteurs(self):
        """Sans le verrou, un effacement validé entre la lecture du registre et l'écriture serait défait : l'amorçage
        saute alors le coffre et l'état RH, sans erreur, et n'écrit rien."""
        occupee = FausseBase()
        occupee.verrous.add(VERROU)  # tenu par un autre programme des sources
        with contextlib.redirect_stdout(io.StringIO()) as sortie:
            self.assertFalse(amorcer.charger_sous_verrou(self.dossier, occupee))
        self.assertEqual((occupee.cles, occupee.lignes), ({}, {"employes": {}, "habilitations": {}}))
        self.assertIn("non rechargés", sortie.getvalue())
        libre = FausseBase()
        with contextlib.redirect_stdout(io.StringIO()) as sortie:
            self.assertTrue(amorcer.charger_sous_verrou(self.dossier, libre))
        self.assertIn(VERROU, libre.verrous)
        self.assertIn(INCONNU, libre.cles)
        self.assertIn("clé(s) créée(s)", sortie.getvalue())


class TestRejeuComplet(Rejeux):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.base = FausseBase()
        amorcer.charger_donnees(cls.base, cls.dossier)
        cls.rejeu, cls.bilan, cls.emetteur, cls.barriere = cls.rejouer(cls.base)
        cls.activites = cls.emetteur.du_topic(TOPICS.activites)

    def test_chaque_message_part_scelle_avec_la_cle_de_son_employe(self):
        self.assertTrue(self.bilan.termine)
        self.assertEqual(ouvrir(self.activites, self.base.coffre()), self.messages)
        par_employe = {nom: identifiant for identifiant, (nom, _) in self.base.cles.items()}
        self.assertEqual([par_employe[c.decode()] for c, _ in self.activites], [m["id_employe"] for m in self.messages])
        self.assertEqual(self.bilan.messages, len(self.messages))

    def test_la_valeur_est_l_encodage_exact_du_contrat(self):
        cles = {nom: cle for nom, cle in self.base.cles.values()}
        for (cle, valeur), message in zip(self.activites[:500], self.messages):
            self.assertEqual(pseudo.ouvrir(valeur, cles[cle.decode()], cle.decode()), contrat.encoder(message))

    def test_garantie_g1_changements_rh_avant_les_activites(self):
        horodatages = [m["horodatage"] for m in self.messages]
        attentes = [(n, modifies) for n, modifies in self.barriere.attentes if modifies]
        self.assertGreater(len(attentes), 3)
        for deja_envoyes, modifies in attentes:
            dates = {m.date_effet for m in modifies}
            self.assertEqual(len(dates), 1)
            date_effet = dates.pop()
            avant = sum(h < date_effet for h in horodatages)
            self.assertEqual(deja_envoyes, avant)  # ni avant, ni après : au moment où le temps métier atteint la date d'effet

    def test_etat_rh_final_et_postes(self):
        attendu = etat_attendu(self.dossier.reperes["debut_simulation"])
        self.assertEqual(self.base.lignes["employes"], attendu["employes"])
        self.assertEqual(self.base.lignes["habilitations"], attendu["habilitations"])
        postes = self.emetteur.du_topic(TOPICS.postes)
        self.assertEqual(sorted(c.decode() for c, _ in postes), sorted(fabrique.postes()))
        self.assertEqual({c.decode(): v for c, v in postes}, {i: contrat.encoder(p) for i, p in fabrique.postes().items()})
        # Les postes partent au premier message daté de leur date d'effet, pas avant.
        premier = next(i for i, (t, _, _) in enumerate(self.emetteur.envois) if t == TOPICS.postes)
        deja = sum(t == TOPICS.activites for t, _, _ in self.emetteur.envois[:premier])
        self.assertEqual(deja, sum(m["horodatage"] < "2010-02-01T00:00:00" for m in self.messages))

    def test_avancement_confirme_chaque_mois(self):
        par_mois = Counter(m["horodatage"][:7] for m in self.messages)
        self.assertEqual(self.base.avancement(), {mois: (n, True) for mois, n in par_mois.items()})
        self.assertEqual(self.barriere.departs, 1)


class TestReprise(Rejeux):
    def test_reprise_sans_doublon_ni_oubli(self):
        base = self.nouvelle_base()
        _, bilan1, e1, _ = self.rejouer(base, jusqu_au="2010-03-17T10:00:00")
        self.assertEqual(bilan1.arret, "2010-03-17T10:00:00")
        self.assertFalse(bilan1.termine)
        premiers = ouvrir(e1.du_topic(TOPICS.activites), base.coffre())
        self.assertEqual(premiers, [m for m in self.messages if m["horodatage"] < "2010-03-17T10:00:00"])
        self.assertEqual(base.avancement()["2010-03"][1], False)
        # Les changements RH de date d'effet <= date d'arrêt sont appliqués, pas les suivants.
        attendu = etat_attendu("2010-03-17T10:00:00")
        self.assertEqual(base.lignes["employes"], attendu["employes"])

        publies = {c.decode(): v for c, v in e1.du_topic(TOPICS.postes)}
        _, bilan2, e2, _ = self.rejouer(base, publies=publies)
        self.assertTrue(bilan2.termine)
        suite = ouvrir(e2.du_topic(TOPICS.activites), base.coffre())
        self.assertEqual(premiers + suite, self.messages)
        self.assertEqual(e2.du_topic(TOPICS.postes), [])  # un poste inchangé ne repart pas

        _, bilan3, e3, _ = self.rejouer(base, publies=publies)
        self.assertEqual((bilan3.messages, e3.envois), (0, []))

    def test_cadence_suit_le_facteur(self):
        base, montre = self.nouvelle_base(), FausseMontre()
        debut = montre()
        _, bilan, _, _ = self.rejouer(base, jusqu_au="2010-01-09T00:00:00", facteur=3600.0, montre=montre)
        envoyes = [m["horodatage"] for m in self.messages if m["horodatage"] < "2010-01-09T00:00:00"]
        duree_metier = (datetime.fromisoformat(envoyes[-1]) - datetime.fromisoformat(envoyes[0])).total_seconds()
        self.assertEqual(bilan.messages, len(envoyes))
        self.assertAlmostEqual(montre() - debut, duree_metier / 3600.0, delta=1.0)


class TestEffacement(Rejeux):
    def test_employe_efface_jamais_envoye(self):
        base = self.nouvelle_base()
        titulaire = next(p["id_employe_attribue"] for p in fabrique.postes().values() if p["id_employe_attribue"])
        base.effacer(titulaire, "DEM-2", pseudo.empreinte_registre(fabrique.CLE_REGISTRE, titulaire))
        _, bilan, emetteur, _ = self.rejouer(base)
        envoyes = ouvrir(emetteur.du_topic(TOPICS.activites), base.coffre())
        self.assertNotIn(titulaire, {m["id_employe"] for m in envoyes})
        self.assertEqual(bilan.ignores, sum(m["id_employe"] == titulaire for m in self.messages))
        self.assertEqual(len(envoyes) + bilan.ignores, len(self.messages))
        self.assertNotIn(titulaire, {cle[0] for cle in base.lignes["employes"]} | {cle[0] for cle in base.lignes["habilitations"]})
        self.assertNotIn(titulaire, {ligne["id_responsable"] for ligne in base.lignes["employes"].values()})
        postes = [json.loads(v) for _, v in emetteur.du_topic(TOPICS.postes)]
        siens = [p for p in postes if fabrique.postes()[p["id_poste"]]["id_employe_attribue"] == titulaire]
        self.assertTrue(siens)
        self.assertTrue(all(p["id_employe_attribue"] is None and p["part_titulaire"] is None for p in siens))
        self.assertEqual(len(postes), len(fabrique.postes()))



class Troncons(unittest.TestCase):
    """Un rejeu au plus vite fait en plusieurs tronçons (--jusqu-au, puis la suite) dépose la somme de leurs chiffres."""

    def setUp(self):
        import tempfile
        from pathlib import Path
        self.dossier = tempfile.TemporaryDirectory()
        self.addCleanup(self.dossier.cleanup)
        self.chemin = Path(self.dossier.name) / "rejeu" / "troncons.json"

    @staticmethod
    def troncon(messages, facteur=0.0, duree=10.0):
        return {"facteur": facteur, "messages": messages, "ignores": 1, "lignes_rh": 2, "postes": 3, "duree_s": duree,
                "attente_depart_s": 4.0, "attente_rh_s": 0.5, "duree_envoi_s": duree / 2, "octets": messages * 100,
                "envoyes": messages}

    def test_deux_troncons_qui_se_suivent(self):
        from vigie.sources.rejeu import cumuler, mesures_rejeu
        vide, milieu, fin = {}, {"2010-01": (900, True), "2010-02": (40, False)}, {"2010-01": (900, True), "2010-02": (75, True)}
        premiers = cumuler(self.chemin, vide, milieu, self.troncon(940))
        self.assertEqual(len(premiers), 1)
        tous = cumuler(self.chemin, milieu, fin, self.troncon(35, duree=4.0))
        self.assertEqual(len(tous), 2)
        m = mesures_rejeu(tous)
        self.assertEqual((m["sources_rejeu_nb_messages"], m["sources_rejeu_nb_ignores_effaces"], m["sources_rejeu_nb_lignes_rh"],
                          m["sources_rejeu_nb_postes"], m["sources_rejeu_nb_troncons"]), (975, 2, 4, 6, 2))
        self.assertEqual(m["sources_rejeu_duree_s"]["valeur"], 14.0)
        self.assertEqual(m["sources_rejeu_attente_depart_s"]["valeur"], 8.0)
        self.assertEqual(m["sources_rejeu_debit"]["valeur"], round(975 / 7.0))
        self.assertEqual(m["sources_rejeu_octets_moyens"]["valeur"], 100.0)

    def test_suite_rompue_apres_une_coupure(self):
        from vigie.sources.rejeu import cumuler
        milieu = {"2010-01": (900, False)}
        self.assertEqual(len(cumuler(self.chemin, {}, milieu, self.troncon(900))), 1)
        # Coupure brutale pendant le tronçon suivant : la reprise ne commence pas où le tronçon noté s'est arrêté.
        self.assertIsNone(cumuler(self.chemin, {"2010-01": (920, False)}, {"2010-01": (950, True)}, self.troncon(30)))
        self.assertFalse(self.chemin.exists())

    def test_troncon_ralenti_ou_reprise_sans_note(self):
        from vigie.sources.rejeu import cumuler
        self.assertIsNone(cumuler(self.chemin, {}, {"2010-01": (10, False)}, self.troncon(10, facteur=60.0)))
        self.assertFalse(self.chemin.exists())
        self.assertIsNone(cumuler(self.chemin, {"2010-01": (10, False)}, {"2010-01": (20, True)}, self.troncon(10)))

    def test_nouveau_rejeu_oublie_les_anciens_troncons(self):
        from vigie.sources.rejeu import cumuler
        cumuler(self.chemin, {}, {"2010-01": (5, False)}, self.troncon(5))
        self.assertEqual(len(cumuler(self.chemin, {}, {"2010-01": (8, True)}, self.troncon(8))), 1)

    def test_passage_a_vide_sans_effet(self):
        """Une relance qui n'a plus rien à envoyer (historique déjà rejoué) ne compte pas comme un tronçon de plus."""
        from vigie.sources.rejeu import cumuler, mesures_rejeu
        milieu, fin = {"2010-01": (900, False)}, {"2010-01": (975, True)}
        cumuler(self.chemin, {}, milieu, self.troncon(900))
        deux = cumuler(self.chemin, milieu, fin, self.troncon(75))
        note = self.chemin.read_text(encoding="utf-8")
        vide = dict(self.troncon(0, duree=0.2), ignores=0, lignes_rh=0, postes=0)
        self.assertEqual(cumuler(self.chemin, fin, fin, vide), deux)
        self.assertEqual(self.chemin.read_text(encoding="utf-8"), note, "fichier inchangé")
        self.assertEqual(mesures_rejeu(deux)["sources_rejeu_nb_troncons"], 2)


class TronconsParMain(Rejeux):
    """Toute la colle de rejeu.main sur le jeu d'essai : avancement relevé au départ et à la fin, tronçon noté, dépôt
    seulement quand l'historique est complet, passage à vide sans effet. VIGIE_JEU vaut cert le temps du test, pour que
    deposer_mesures écrive, dans un dossier de preuves temporaire."""

    def setUp(self):
        import tempfile
        from pathlib import Path
        from unittest import mock
        dossier = tempfile.TemporaryDirectory()
        self.addCleanup(dossier.cleanup)
        self.preuves = Path(dossier.name)
        self.base = self.nouvelle_base()
        self.base.fermer = self.base.verrous.clear  # comme la vraie base, la fermeture libère le verrou des sources
        for patron in (mock.patch.dict(os.environ, {"VIGIE_JEU": "cert", "VIGIE_PREUVES": dossier.name}),
                       mock.patch("vigie.sources.rejeu.BaseRh", return_value=self.base),
                       mock.patch("vigie.sources.topics.etat_compacte", side_effect=lambda topic: dict(self.postes))):
            patron.start()
            self.addCleanup(patron.stop)
        self.postes = {}
        self.jeu = copie_du_jeu()

    def lancer(self, *options):
        from vigie.sources import rejeu
        emetteur = FauxEmetteur()
        with contextlib.redirect_stdout(io.StringIO()) as sortie:
            code = rejeu.main(["--dossier", str(self.jeu), *options], topics=TOPICS, emetteur=emetteur,
                              barriere=FausseBarriere(emetteur, TOPICS.activites))
        self.postes.update({c.decode(): v for c, v in emetteur.du_topic(TOPICS.postes)})
        return code, sortie.getvalue(), emetteur

    def depot(self):
        chemin = self.preuves / "mesures" / "sources_rejeu.json"
        return json.loads(chemin.read_text(encoding="utf-8")) if chemin.exists() else None

    def test_deux_troncons_puis_un_passage_a_vide(self):
        code, sortie, premier = self.lancer("--jusqu-au", "2010-03-17T10:00:00")
        self.assertEqual(code, 0, sortie)
        self.assertIn("tronçon 1 du rejeu noté", sortie)
        self.assertIsNone(self.depot(), "rien n'est déposé avant la fin de l'historique")

        code, sortie, second = self.lancer()
        self.assertEqual(code, 0)
        self.assertIn("historique complet envoyé", sortie)
        depot = self.depot()
        envoyes = len(premier.du_topic(TOPICS.activites)) + len(second.du_topic(TOPICS.activites))
        self.assertEqual(envoyes, len(self.messages))
        self.assertEqual(depot["sources_rejeu_nb_messages"], len(self.messages))
        self.assertEqual(depot["sources_rejeu_nb_troncons"], 2)
        self.assertEqual(depot["sources_rejeu_nb_postes"], len(fabrique.postes()))

        code, sortie, troisieme = self.lancer()
        self.assertEqual((code, troisieme.du_topic(TOPICS.activites)), (0, []))
        self.assertEqual(self.depot(), depot, "le passage à vide redépose les mêmes chiffres")
        self.assertEqual(len(json.loads((self.preuves / "rejeu" / "troncons.json").read_text(encoding="utf-8"))["troncons"]), 2)


if __name__ == "__main__":
    unittest.main()
