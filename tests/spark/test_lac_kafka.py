"""Bronze et Silver avec le vrai Kafka du workflow : topics créés pour l'essai, messages scellés produits, copie exacte
dans Bronze (availableNow), positions relevées pour la porte, puis Silver relu directement depuis Kafka (--depuis kafka)."""
import shutil
import unittest
import uuid
from unittest import mock

from commun import lac_temporaire, remplir_coffre, session
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from test_lac_commun import (IGNORER_ACTIVITES, IGNORER_POSTES, bilans, comparer, executer, maintenant_pg, messages_activites,
                             messages_cdc, messages_postes, nettoyer_supervision, reference)

from vigie import config
from vigie.traitements import bronze, commun, silver
from vigie.traitements.schemas import BRONZE

COPIE = ("topic", "kafka_partition", "kafka_offset", "kafka_cle", "valeur")


def produire(messages: list[dict]) -> dict:
    """Envoie chaque message dans sa partition (producteur idempotent : l'ordre est gardé). Rend {(topic, partition,
    position de l'essai): position donnée par Kafka}."""
    producteur = Producer({"bootstrap.servers": config.kafka(), "enable.idempotence": True, "linger.ms": 20,
                           "message.timeout.ms": 60000})
    rapports, erreurs = {}, []

    def noter(erreur, recu, attendu):
        if erreur is not None:
            erreurs.append(str(erreur))
        else:
            rapports[(attendu["topic"], attendu["kafka_partition"], attendu["kafka_offset"])] = recu.offset()

    for m in messages:
        producteur.produce(m["topic"], value=m["valeur"], key=m["kafka_cle"].encode(), partition=m["kafka_partition"],
                           on_delivery=lambda erreur, recu, attendu=m: noter(erreur, recu, attendu))
        producteur.poll(0)
    if producteur.flush(120) or erreurs:
        raise AssertionError(f"envoi incomplet : {erreurs[:3]}")
    return rapports


class TestKafka(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session()
        cls.dossier = lac_temporaire()
        cls.addClassCleanup(shutil.rmtree, cls.dossier, True)
        cls.debut = maintenant_pg()
        cls.addClassCleanup(nettoyer_supervision, cls.debut)
        remplir_coffre()
        racine = f"essai.lac.{uuid.uuid4().hex[:10]}"
        cls.topics = {"activites": f"{racine}.activites", "employes": f"{racine}.employes",
                      "habilitations": f"{racine}.habilitations", "postes": f"{racine}.postes"}
        admin = AdminClient({"bootstrap.servers": config.kafka()})
        nouveaux = [NewTopic(cls.topics["activites"], num_partitions=3, replication_factor=1)]
        nouveaux += [NewTopic(cls.topics[t], num_partitions=1, replication_factor=1) for t in ("employes", "habilitations", "postes")]
        for futur in admin.create_topics(nouveaux, operation_timeout=30).values():
            futur.result(60)
        cls.addClassCleanup(lambda: [f.result(60) for f in admin.delete_topics(list(cls.topics.values()), operation_timeout=30).values()])

        cls.activites = messages_activites(topic=cls.topics["activites"])
        cls.cdc = messages_cdc(topics=cls.topics)
        cls.postes = messages_postes(cls.topics["postes"])
        cls.messages = cls.activites + cls.cdc + cls.postes
        cls.rapports = produire(cls.messages)

        cls.flux = {"bronze_activites": ((cls.topics["activites"],), "activites"),
                    "bronze_cdc": ((cls.topics["employes"], cls.topics["habilitations"]), "cdc_rh"),
                    "bronze_postes": ((cls.topics["postes"],), "postes")}
        rh = {cls.topics["employes"]: "employes", cls.topics["habilitations"]: "habilitations"}
        for correctif in (mock.patch.dict(bronze.FLUX, cls.flux), mock.patch.object(silver, "TOPIC_ACTIVITES", cls.topics["activites"]),
                          mock.patch.dict(silver.TOPICS_RH, rh, clear=True)):
            correctif.start()
            cls.addClassCleanup(correctif.stop)
        cls.sortie_bronze = bronze.main([])

    def test_a_positions_de_kafka(self):
        """Topics neufs, producteur idempotent : Kafka donne les positions prévues par l'essai."""
        self.assertEqual(len(self.rapports), len(self.messages))
        self.assertEqual(sorted(self.rapports.values()), sorted(m["kafka_offset"] for m in self.messages))
        self.assertTrue(all(k[2] == v for k, v in self.rapports.items()))

    def test_bronze_copie_exacte(self):
        self.assertEqual(self.sortie_bronze, 0)
        for table, messages in (("activites", self.activites), ("cdc_rh", self.cdc), ("postes", self.postes)):
            with self.subTest(table=table):
                attendu = self.spark.createDataFrame([tuple(m[c] for c in COPIE) for m in messages],
                                                     ", ".join(c for c in BRONZE.split(", ") if c.split()[0] in COPIE))
                lu = commun.lire(self.spark, "bronze", table)
                comparer(self, lu, attendu, nom=f"bronze.{table}")
                self.assertEqual(lu.where("kafka_horodatage IS NULL OR jour_ingestion <> to_date(ingere_le)").count(), 0)

    def test_cibles_relevees(self):
        fins = {}
        for m in self.messages:
            cle = f"{m['topic']}|{m['kafka_partition']}"
            fins[cle] = max(fins.get(cle, 0), m["kafka_offset"] + 1)
        relevees = executer("analytics", "SELECT positions FROM supervision.cibles WHERE releve_le >= %s ORDER BY releve_le DESC LIMIT 1",
                            (self.debut,))
        self.assertEqual(relevees[0][0], fins)
        historique = self.spark.sql(f"DESCRIBE HISTORY delta.`{commun.chemin('bronze', 'activites')}`").where(
            "operation = 'STREAMING UPDATE'").collect()
        self.assertEqual(sum(int(h["operationMetrics"]["numOutputRows"]) for h in historique), len(self.activites))

    def test_silver_relu_depuis_kafka(self):
        self.assertEqual(silver.main(["--reglage", "v1", "--depuis", "kafka"]), 0)
        comparer(self, commun.lire(self.spark, "silver", "activites"), reference(self.spark, "activites", "v1"), IGNORER_ACTIVITES,
                 "silver.activites depuis Kafka")
        for table in ("employes", "habilitations"):
            comparer(self, commun.lire(self.spark, "silver", table), reference(self.spark, table), nom=f"silver.{table}")
        comparer(self, commun.lire(self.spark, "silver", "postes"), reference(self.spark, "postes"), IGNORER_POSTES, "silver.postes")
        lot = [b for b in bilans(self.debut, "v1", "activites") if b["id_lot"] >= 0]
        self.assertEqual([(b["nb_lus"], b["nb_valides"]) for b in lot], [(len(self.activites), len(self.activites))])
        self.assertEqual(set(lot[0]["offsets_fin"]), {f"{self.topics['activites']}|{p}" for p in range(3)})


if __name__ == "__main__":
    unittest.main(verbosity=2)
