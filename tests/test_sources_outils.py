"""Briques des sources : réglages des topics, dossier préparé, connecteur Debezium, lecture du CDC, effacement."""
import argparse
import io
import json
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import fabrique
from sources_faux import FausseBase, FauxEmetteur
from vigie.sources import barriere, connecteur, contrat, effacer, outils
from vigie.sources.base_rh import COLONNES, ECRITURE, BaseRh, EmployeInconnu, Modifie, debut_empreinte
from vigie.sources.dossier import Dossier, DossierRefuse
from vigie.sources.topics import Topics, service_present

RACINE = Path(__file__).resolve().parents[1]


class TestTopics(unittest.TestCase):
    def test_reglages_du_contrat(self):
        t = Topics()
        reglages = t.reglages()
        self.assertEqual(reglages["activites.brutes"], (3, {"cleanup.policy": "delete", "retention.ms": str(365 * 86_400_000)}))
        self.assertEqual(reglages["ref.postes"][1]["cleanup.policy"], "compact")
        self.assertEqual(reglages["alertes.menaces"][1]["message.timestamp.type"], "LogAppendTime")
        for nom in ("cdc.public.employes", "cdc.public.habilitations"):
            self.assertEqual(reglages[nom], (1, {"cleanup.policy": "delete", "retention.ms": "604800000", "segment.ms": "86400000"}))
        self.assertIn("__debezium-heartbeat.cdc", reglages)

    def test_prefixe_pour_les_essais(self):
        t = Topics.avec_prefixe("essai-x.")
        self.assertTrue(all(nom.startswith("essai-x.") for nom in t.reglages()))
        self.assertEqual(t.cdc("habilitations"), "essai-x.cdc.public.habilitations")

    def test_le_topic_cdc_suit_le_prefixe_du_connecteur(self):
        conf = connecteur.lire_configuration(RACINE / "infra" / "debezium" / "rh.json")
        tables = conf["table.include.list"].split(",")
        self.assertEqual(sorted(f"{conf['topic.prefix']}.{t}" for t in tables), sorted([Topics().employes, Topics().habilitations]))
        self.assertEqual(f"__debezium-heartbeat.{conf['topic.prefix']}", Topics().battement)
        self.assertEqual(conf["slot.name"], barriere.SLOT)

    def test_service_present(self):
        self.assertTrue(service_present("localhost:9092"))
        self.assertTrue(service_present("http://localhost:8083"))


class TestDossier(unittest.TestCase):
    def copie(self) -> Path:
        dossier = Path(tempfile.mkdtemp(prefix="vigie_dossier_"))
        self.addCleanup(shutil.rmtree, dossier)
        shutil.copytree(fabrique.prepare(), dossier / "prepare")
        return dossier / "prepare"

    def test_dossier_valide(self):
        d = Dossier(fabrique.prepare())
        self.assertEqual(d.mois(), ["2010-01", "2010-02", "2010-03", "2010-04", "2010-05", "2010-06"])
        lignes = [json.loads(ligne) for mois in d.mois() for ligne in d.lignes(mois)]
        self.assertEqual(lignes, list(fabrique.messages()))
        self.assertEqual(str(d.dernier_jour_modele), "2010-06-29")
        self.assertTrue(d.modeles().employes)

    def test_refus(self):
        with self.assertRaisesRegex(DossierRefuse, "absent"):
            Dossier(Path(tempfile.gettempdir()) / "vigie_rien_ici")
        prepare = self.copie()
        manifeste = json.loads((prepare / "manifeste.json").read_text(encoding="utf-8"))
        (prepare / "manifeste.json").write_text(json.dumps({**manifeste, "valide": False}), encoding="utf-8")
        with self.assertRaisesRegex(DossierRefuse, "valide"):
            Dossier(prepare)
        (prepare / "manifeste.json").write_text("{pas du json", encoding="utf-8")
        with self.assertRaisesRegex(DossierRefuse, "illisible"):
            Dossier(prepare)

    def test_fichier_change_depuis_la_preparation(self):
        prepare = self.copie()
        with open(prepare / "changements_rh.jsonl", "a", encoding="utf-8") as flux:
            flux.write("\n")
        with self.assertRaisesRegex(DossierRefuse, "changements_rh.jsonl"):
            Dossier(prepare)


class TestOutils(unittest.TestCase):
    def test_filtrer_un_efface_et_son_role_de_responsable(self):
        changements = [{"date_effet": "d", "table": "employes", "valeurs": {"id_employe": "A", "id_responsable": None}},
                       {"date_effet": "d", "table": "employes", "valeurs": {"id_employe": "B", "id_responsable": "A"}},
                       {"date_effet": "d", "table": "habilitations", "valeurs": {"id_employe": "A", "type_habilitation": "usb"}}]
        filtres = outils.filtrer_changements(changements, {"A"})
        self.assertEqual(filtres, [{"date_effet": "d", "table": "employes", "valeurs": {"id_employe": "B", "id_responsable": None}}])
        self.assertEqual(changements[1]["valeurs"]["id_responsable"], "A")  # l'original n'est pas modifié

    def test_grouper_garde_l_ordre_interne(self):
        objets = [{"date_effet": "2", "n": 1}, {"date_effet": "1", "n": 2}, {"date_effet": "2", "n": 3}]
        self.assertEqual(outils.grouper(objets), [("1", [objets[1]]), ("2", [objets[0], objets[2]])])

    def test_calendrier_sans_debezium_publie_quand_meme_les_postes(self):
        emetteur = FauxEmetteur()
        postes = list(fabrique.postes().values())
        c = outils.Calendrier(None, emetteur, None, Topics(), list(fabrique.changements()), postes, {})
        c.atteindre("2010-01-31T23:59:59")
        self.assertEqual(emetteur.envois, [])
        c.atteindre("2010-02-01T00:00:00")
        self.assertEqual(len(emetteur.envois), len(postes))
        self.assertEqual(c.prochaine_date(), None)
        self.assertEqual(c.lignes_rh, 0)

    def test_requete_ecriture_gardee_par_la_date_d_effet(self):
        self.assertIn("WHERE public.employes.date_effet < EXCLUDED.date_effet", ECRITURE["employes"])
        self.assertNotIn("unite_activite", ECRITURE["employes"])
        self.assertEqual(ECRITURE["habilitations"].count("%s"), len(COLONNES["habilitations"]))
        valeurs = fabrique.changements()[0]["valeurs"]
        self.assertTrue(set(COLONNES["employes"]) <= set(valeurs))

    def test_date_metier(self):
        self.assertEqual(outils.date_metier("2010-03-01"), "2010-03-01T00:00:00")
        with self.assertRaises(argparse.ArgumentTypeError):
            outils.date_metier("2010-03-01T00:00:00+02:00")


class TestCdc(unittest.TestCase):
    def test_lecture_des_messages_debezium(self):
        b = barriere.BarriereCdc(None, Topics())
        cle = json.dumps({"id_employe": "EMP0001", "type_habilitation": "usb"}).encode()
        apres = {"id_employe": "EMP0001", "type_habilitation": "usb", "statut": "active", "date_effet": 1267401600000}
        maj = json.dumps({"before": None, "after": apres, "op": "u"}).encode()
        self.assertEqual(b.lire_cdc("cdc.public.habilitations", cle, maj),
                         ("cdc.public.habilitations", ("EMP0001", "usb"), barriere.date_ms("2010-03-01T00:00:00")))
        suppression = json.dumps({"before": {"id_employe": "EMP0001"}, "after": None, "op": "d"}).encode()
        self.assertEqual(b.lire_cdc("cdc.public.employes", b'{"id_employe":"EMP0001"}', suppression),
                         ("cdc.public.employes", ("EMP0001",), None))
        self.assertIsNone(b.lire_cdc("autre", cle, maj))

    def test_dates_en_millisecondes_utc(self):
        self.assertEqual(barriere.date_ms("1970-01-02T00:00:00"), 86_400_000)

    def test_sans_changement_rien_a_attendre(self):
        barriere.BarriereCdc(None, Topics()).attendre([])

    def test_barriere_non_franchie_sans_identifiant(self):
        """La clé d'une ligne RH porte l'identifiant en clair : le message d'échec ne donne que les topics et les nombres."""
        class Muet:
            def assign(self, _):
                pass

            def unassign(self):
                pass

            def poll(self, _):
                return None

        b = barriere.BarriereCdc(None, Topics(), delai=0.0)
        b.consommateur = Muet()
        modifies = [Modifie("habilitations", ("EMP0042", "usb"), None), Modifie("habilitations", ("EMP0042", "administration"), None),
                    Modifie("employes", ("EMP0042",), None)]
        with mock.patch.dict(sys.modules, {"confluent_kafka": mock.MagicMock()}), \
                self.assertRaises(barriere.BarriereNonFranchie) as echec:
            b.attendre(modifies)
        message = str(echec.exception)
        self.assertFalse("EMP0042" in message, "identifiant dans le message")
        self.assertIn("3 changement(s)", message)
        self.assertIn("cdc.public.employes : 1, cdc.public.habilitations : 2", message)


class FauxConnect:
    """API REST de Kafka Connect réduite à ce qu'utilise connecteur.installer."""

    def __init__(self, etats=("RUNNING",), config=None):
        self.config, self.etats, self.appels = config, list(etats), []

    def __call__(self, methode, chemin, corps=None, delai=10.0):
        self.appels.append((methode, chemin))
        if chemin.endswith("/config") and methode == "GET":
            return (200, dict(self.config)) if self.config is not None else (404, {"message": "absent"})
        if chemin.endswith("/config") and methode == "PUT":
            code = 201 if self.config is None else 200
            self.config = {**corps, "name": "vigie-rh"}
            return code, self.config
        if chemin.endswith("/status"):
            etat = self.etats.pop(0) if len(self.etats) > 1 else self.etats[0]
            return 200, {"connector": {"state": etat}, "tasks": [{"id": 0, "state": etat, "trace": "pile" if etat == "FAILED" else ""}]}
        return 404, None


class TestConnecteur(unittest.TestCase):
    CONF = {"connector.class": "io.debezium.connector.postgresql.PostgresConnector", "database.password": "${env:MDP_PG_CDC}"}

    def installer(self, faux, **options):
        with mock.patch.object(connecteur, "appeler", faux), mock.patch.object(connecteur.time, "sleep"):
            return connecteur.installer(self.CONF, sortie=lambda *_: None, **options)

    def test_creation_puis_attente_de_l_etat_running(self):
        faux = FauxConnect(etats=("UNASSIGNED", "RUNNING"))
        self.assertTrue(self.installer(faux))
        self.assertIn(("PUT", "/connectors/vigie-rh/config"), faux.appels)
        self.assertEqual(faux.config["database.password"], "${env:MDP_PG_CDC}")  # le secret reste chez Connect

    def test_configuration_identique_non_renvoyee(self):
        faux = FauxConnect(config={**self.CONF, "name": "vigie-rh"})
        self.assertFalse(self.installer(faux))
        self.assertNotIn("PUT", [m for m, _ in faux.appels])

    def test_echec_avec_sa_trace(self):
        with self.assertRaisesRegex(connecteur.ConnecteurEnEchec, "pile"):
            self.installer(FauxConnect(etats=("FAILED",)))


class TestEffacer(unittest.TestCase):
    def test_postes_republies_sans_titulaire(self):
        etat = {i: contrat.encoder(p) for i, p in fabrique.postes().items()}
        titulaire = fabrique.postes()["PC-0001"]["id_employe_attribue"]
        postes = effacer.postes_sans_titulaire(etat, titulaire)
        self.assertEqual([p["id_poste"] for p in postes], [i for i, p in sorted(fabrique.postes().items()) if p["id_employe_attribue"] == titulaire])
        self.assertTrue(all(p["id_employe_attribue"] is None and p["part_titulaire"] is None for p in postes))
        self.assertEqual(effacer.postes_sans_titulaire(etat, "ZZZ0000"), [])

    def test_identifiant_lu_sur_l_entree_standard(self):
        with mock.patch.object(sys, "stdin", io.StringIO("EMP0042\n")):
            self.assertEqual(effacer.identifiant("-"), "EMP0042")
        with self.assertRaises(argparse.ArgumentTypeError):
            effacer.identifiant("emp42")
        with self.assertRaises(argparse.ArgumentTypeError):
            effacer.demande("x" * 41)

    def test_modifie_d_une_suppression(self):
        self.assertIsNone(Modifie("employes", ("EMP0001",), None).date_effet)

    def test_employe_inconnu_sans_identifiant(self):
        """Le message finit dans les journaux : il cite le début de l'empreinte du registre, jamais l'identifiant."""
        class Curseur:
            def execute(self, *_):
                pass

            def fetchone(self):
                return None  # ni demande au registre, ni clé au coffre

            def close(self):
                pass

        class Connexion:
            def cursor(self):
                return Curseur()

            def commit(self):
                pass

            def rollback(self):
                pass

        empreinte = "0123456789ab" + "f" * 52
        for base in (BaseRh(Connexion()), FausseBase()):
            with self.subTest(base=type(base).__name__), self.assertRaises(EmployeInconnu) as echec:
                base.effacer("EMP0042", "DEM-1", empreinte)
            self.assertFalse("EMP0042" in str(echec.exception), "identifiant dans le message")
            self.assertIn(debut_empreinte(empreinte), str(echec.exception))
            self.assertFalse(empreinte in str(echec.exception), "empreinte entière dans le message")

    def test_consigne_bronze_avant_l_effacement(self):
        """Bronze copie d'abord les suppressions portées par Debezium, puis le travail effacement purge le lac."""
        for sans_debezium in (False, True):
            texte = effacer.consigne("E" + "0" * 20, sans_debezium=sans_debezium)
            self.assertLess(texte.index("./vigie.sh travail bronze"), texte.index("./vigie.sh travail effacement"))
            self.assertIn("travail silver reglage=v1", texte)
            self.assertEqual("Debezium relancé" in texte, sans_debezium)


if __name__ == "__main__":
    unittest.main()
