"""Exportateur contre un vrai PostgreSQL et un vrai Kafka (job « spark » de GitHub Actions, sans Spark).

Vérifie ce qu'une fausse connexion ne peut pas montrer : les droits du rôle vigie_lecture (lecture seule, vue des slots
de réplication, pg_current_wal_lsn), le délai de requête, les offsets réels de Kafka, la date LogAppendTime du topic des
alertes et la lecture incrémentale d'une collecte à l'autre. Topics et lignes portent un nom unique et sont retirés à la fin.
"""
import json
import os
import sys
import time
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

RACINE = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RACINE / "src"))
os.environ.setdefault("VIGIE_PG_LECTURE_MDP", "essai")

import psycopg2  # noqa: E402
from confluent_kafka import Producer  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402

from vigie import config  # noqa: E402
from vigie.restitution import exportateur as ex  # noqa: E402

KAFKA = os.environ.get("VIGIE_KAFKA", "127.0.0.1:9092")
SUFFIXE = uuid.uuid4().hex[:8]
T_ACTIVITES, T_ALERTES = f"essai.restitution.activites.{SUFFIXE}", f"essai.restitution.alertes.{SUFFIXE}"
FLUX, SLOT = f"essai_restitution_{SUFFIXE}", f"essai_restitution_{SUFFIXE}"


def executer(sql, parametres=(), role=None, mdp=None):
    with config.pg("analytics", role=role, mdp=mdp) as connexion, connexion.cursor() as curseur:
        curseur.execute(sql, parametres)
    connexion.close()


def administrateur():
    connexion = config.pg("analytics", role="vigie_admin", mdp=os.environ.get("VIGIE_PG_MDP_ADMIN", "essai"))
    connexion.autocommit = True
    return connexion


def alerte(gravite, action, origine, il_y_a=2.0):
    recue = (datetime.now(timezone.utc) - timedelta(seconds=il_y_a)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    return json.dumps({"version_schema": 1, "id_alerte": uuid.uuid4().hex[:16], "action": action, "gravite": gravite,
                       "origine": origine, "recue_le": recue, "employe_pseudo": "0" * 64}).encode()


def valeurs(familles, nom):
    return {etiquettes: valeur for f in familles if f.nom == nom for etiquettes, valeur in f.echantillons}


class TestExportateurReel(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        admin = AdminClient({"bootstrap.servers": KAFKA})
        futurs = admin.create_topics([
            NewTopic(T_ACTIVITES, num_partitions=2, replication_factor=1),
            NewTopic(T_ALERTES, num_partitions=1, replication_factor=1, config={"message.timestamp.type": "LogAppendTime"})])
        for futur in futurs.values():
            futur.result(30)
        cls.producteur = Producer({"bootstrap.servers": KAFKA})
        for partition, nombre in ((0, 3), (1, 2)):
            for i in range(nombre):
                cls.producteur.produce(T_ACTIVITES, value=f"message {i}".encode(), partition=partition)
        for valeur in (alerte("critique", "ouverture", "generateur"), alerte("critique", "ouverture", "generateur"),
                       alerte("elevee", "aggravation", "rejeu"), b"{illisible"):
            cls.producteur.produce(T_ALERTES, value=valeur, partition=0)
        cls.producteur.flush(30)
        executer("INSERT INTO supervision.flux_etat (flux, etat, id_requete, demarre_le, battement_le) "
                 "VALUES (%s, 'actif', %s, now(), now())", (FLUX, FLUX))
        executer("INSERT INTO supervision.lots_flux (id_requete, id_lot, flux, debut_le, duree_ms, nb_lus, offsets_fin) "
                 "VALUES (%s, 0, %s, now(), 2500, 1, %s)", (FLUX, FLUX, json.dumps({f"{T_ACTIVITES}|0": 1})))
        with administrateur() as connexion, connexion.cursor() as curseur:
            curseur.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (SLOT,))
        cls.exportateur = ex.Exportateur(ex.SourcePostgres(), ex.SourceKafka(
            adresse=KAFKA, topics=(T_ACTIVITES, T_ALERTES), topic_alertes=T_ALERTES))
        cls.exportateur.rattraper(30)

    @classmethod
    def tearDownClass(cls):
        cls.exportateur.postgres.fermer()
        cls.exportateur.kafka.fermer()
        executer("DELETE FROM supervision.lots_flux WHERE flux = %s", (FLUX,))
        executer("DELETE FROM supervision.flux_etat WHERE flux = %s", (FLUX,))
        with administrateur() as connexion, connexion.cursor() as curseur:
            curseur.execute("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = %s", (SLOT,))
        admin = AdminClient({"bootstrap.servers": KAFKA})  # garder le client : sans lui, les futurs sont abandonnés
        for futur in admin.delete_topics([T_ACTIVITES, T_ALERTES]).values():
            futur.result(30)

    def test_1_collecte(self):
        familles = self.exportateur.collecter()
        self.assertEqual(valeurs(familles, "vigie_collecte_ok"),
                         {("postgres",): 1.0, ("cdc",): 1.0, ("kafka",): 1.0, ("alertes",): 1.0})
        self.assertEqual(valeurs(familles, "vigie_kafka_messages_total"), {(T_ACTIVITES,): 5.0, (T_ALERTES,): 4.0})
        self.assertEqual(valeurs(familles, "vigie_flux_retard_messages")[(FLUX, T_ACTIVITES)], 2.0 + 2.0)
        self.assertEqual(valeurs(familles, "vigie_flux_attendu")[(FLUX,)], 1.0)
        self.assertEqual(valeurs(familles, "vigie_flux_duree_lot_seconds")[(FLUX,)], 2.5)
        self.assertAlmostEqual(valeurs(familles, "vigie_flux_battement_timestamp_seconds")[(FLUX,)], time.time(), delta=600)
        self.assertGreaterEqual(valeurs(familles, "vigie_cdc_retard_bytes")[(SLOT,)], 0.0)

    def test_2_alertes_et_latence(self):
        familles = self.exportateur.collecter()
        self.assertEqual(valeurs(familles, "vigie_alertes_total"), {
            ("critique", "ouverture", "generateur"): 2.0, ("elevee", "aggravation", "rejeu"): 1.0})
        self.assertEqual(valeurs(familles, "vigie_alertes_illisibles_total"), {(): 1.0})
        latence = valeurs(familles, "vigie_latence_alerte_seconds")[("generateur",)]
        self.assertEqual(latence.nombre, 2)
        self.assertTrue(1.0 <= latence.somme / latence.nombre < 60.0, latence.somme)  # recue_le 2 s avant l'envoi

    def test_3_lecture_incrementale(self):
        avant = valeurs(self.exportateur.collecter(), "vigie_alertes_total")
        self.producteur.produce(T_ALERTES, value=alerte("moyenne", "ouverture", "generateur"), partition=0)
        self.producteur.flush(30)
        apres = valeurs(self.exportateur.collecter(), "vigie_alertes_total")
        self.assertEqual(apres[("moyenne", "ouverture", "generateur")], 1.0)
        self.assertEqual(apres[("critique", "ouverture", "generateur")], avant[("critique", "ouverture", "generateur")])

    def test_4_lecture_seule(self):
        source = ex.SourcePostgres()
        self.assertEqual(source.lire({"delai": "SHOW statement_timeout"})["delai"], [("3s",)])
        with self.assertRaises(psycopg2.Error):
            source.lire({"ecriture": "INSERT INTO supervision.cibles (positions) VALUES ('{}')"})
        with self.assertRaises(psycopg2.Error):
            source.lire({"enquete": "SELECT count(*) FROM enquete.decisions"})  # schéma enquete : jamais lu
        source.fermer()

    def test_5_exposition(self):
        from prometheus_client import CollectorRegistry, generate_latest

        registre = CollectorRegistry()
        registre.register(ex.Collecteur(self.exportateur))
        texte = generate_latest(registre).decode()
        self.assertIn(f'vigie_flux_retard_messages{{flux="{FLUX}",topic="{T_ACTIVITES}"}} 4.0', texte)
        self.assertIn(f'vigie_cdc_retard_bytes{{slot="{SLOT}"}}', texte)
        self.assertIn('vigie_latence_alerte_seconds_bucket{le="+Inf",origine="generateur"}', texte)


if __name__ == "__main__":
    unittest.main(verbosity=2)
