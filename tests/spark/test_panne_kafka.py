"""Lecture de la fenêtre de la panne provoquée avec le vrai Kafka du workflow. Pendant l'essai, une partition peut ne
recevoir aucun message (la clé est le pseudonyme : un employé tombe toujours dans la même partition). La lecture des
autres partitions doit marcher quand même : avec l'option « subscribe », Spark exige des positions pour toutes les
partitions du topic ; « assign » ne lit que celles de la fenêtre."""
import unittest
import uuid

from commun import session
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from vigie import config
from vigie.traitements import panne


class TestFenetreKafka(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session()
        cls.topic = f"essai.panne.{uuid.uuid4().hex[:10]}"
        admin = AdminClient({"bootstrap.servers": config.kafka()})
        for futur in admin.create_topics([NewTopic(cls.topic, num_partitions=3, replication_factor=1)],
                                         operation_timeout=30).values():
            futur.result(60)
        cls.addClassCleanup(lambda: [f.result(60) for f in admin.delete_topics([cls.topic], operation_timeout=30).values()])
        producteur = Producer({"bootstrap.servers": config.kafka(), "enable.idempotence": True})
        for n in range(5):  # tout dans la partition 1 ; les partitions 0 et 2 restent vides
            producteur.produce(cls.topic, value=f"m{n}".encode(), key=b"meme-employe", partition=1)
        if producteur.flush(60):
            raise AssertionError("envoi incomplet")

    def test_une_seule_partition_servie(self):
        # Relevés de l'essai : la partition 1 a reçu les messages 1 à 3, les deux autres rien.
        essai = {"avant": {self.topic: {"0": 0, "1": 1, "2": 0}}, "apres": {self.topic: {"0": 0, "1": 4, "2": 0}}}
        fenetre = panne.bornes(essai, self.topic)
        self.assertEqual(fenetre, {1: (1, 4)})
        lus = panne.lire_kafka(self.spark, self.topic, fenetre).collect()
        self.assertEqual(sorted((r.kafka_partition, r.kafka_offset) for r in lus), [(1, 1), (1, 2), (1, 3)])
        self.assertEqual(sorted(r.valeur for r in lus), ["m1", "m2", "m3"])

    def test_fenetre_vide(self):
        self.assertEqual(panne.lire_kafka(self.spark, self.topic, {}).count(), 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
