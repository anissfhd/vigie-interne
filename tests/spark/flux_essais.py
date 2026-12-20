"""Outils des essais Spark du flux (tests/spark/test_flux_*.py) : faux modèle, topic Kafka à usage unique, lignes Silver."""
import json
import time
import uuid
from datetime import datetime

from pyspark.sql import functions as F

from vigie import config

FIN_DES_TEMPS = datetime(2200, 1, 1)


class FauxModele:
    """Remplace le PipelineModel de MLflow : même contrat (colonne `probability`), score donné par une expression Spark.

    `score` est une fonction sans argument qui rend une colonne : elle n'est construite qu'au moment de noter, quand la
    session Spark existe.
    """

    def __init__(self, score):
        self.score = score

    def transform(self, df):
        from pyspark.ml.functions import array_to_vector

        s = self.score().cast("double")
        return df.withColumn("probability", array_to_vector(F.array(F.lit(1.0) - s, s)))


def nouveau_topic(prefixe: str) -> str:
    """Topic à une partition, horodaté par le broker comme alertes.menaces. La création automatique est coupée."""
    from confluent_kafka.admin import AdminClient, NewTopic

    nom = f"{prefixe}.{uuid.uuid4().hex[:10]}"
    admin = AdminClient({"bootstrap.servers": config.kafka()})
    nouveau = NewTopic(nom, num_partitions=1, replication_factor=1, config={"message.timestamp.type": "LogAppendTime"})
    for futur in admin.create_topics([nouveau]).values():
        futur.result(timeout=30)
    return nom


def supprimer_topic(nom: str) -> None:
    from confluent_kafka.admin import AdminClient

    for futur in AdminClient({"bootstrap.servers": config.kafka()}).delete_topics([nom]).values():
        try:
            futur.result(timeout=30)
        except Exception:  # noqa: BLE001 - nettoyage au mieux
            pass


def lire_topic(nom: str, attente_s: float = 20.0) -> list[dict]:
    """Tous les messages du topic, dans l'ordre : {"position", "cle", "valeur" (JSON lu), "horodatage_ms"}."""
    from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition

    consommateur = Consumer({"bootstrap.servers": config.kafka(), "group.id": f"essai-{uuid.uuid4().hex}",
                             "enable.auto.commit": False, "enable.partition.eof": True})
    consommateur.assign([TopicPartition(nom, 0, OFFSET_BEGINNING)])
    messages, limite = [], time.monotonic() + attente_s
    try:
        while time.monotonic() < limite:
            m = consommateur.poll(1.0)
            if m is None:
                continue
            if m.error():
                if m.error().code() == KafkaError._PARTITION_EOF:
                    return messages
                raise RuntimeError(m.error())
            messages.append({"position": m.offset(), "cle": m.key().decode(), "valeur": json.loads(m.value()),
                             "horodatage_ms": m.timestamp()[1]})
    finally:
        consommateur.close()
    raise TimeoutError(f"fin du topic {nom} non atteinte en {attente_s} s")


def ligne_silver(numero: int, employe: str, quand: datetime, type_evenement: str, recu: datetime, poste: str = "P-A",
                 relation: str = "personnel", origine: str = "generateur", partition: int = 0) -> dict:
    """Une ligne de silver.activites inventée. `numero` sert d'identifiant, de position Kafka et d'empreinte."""
    journal = {"connexion": "connexions", "deconnexion": "connexions", "branchement_usb": "usb", "retrait_usb": "usb",
               "copie_fichier": "fichiers"}[type_evenement]
    return {
        "id_evenement": f"ESSAI-{numero:05d}", "journal": journal, "type_evenement": type_evenement, "horodatage": quand,
        "mois": quand.strftime("%Y-%m"), "jour": quand.date(), "heure": quand.hour, "jour_semaine": quand.isoweekday(),
        "hors_horaires": quand.isoweekday() > 5 or not 8 <= quand.hour < 18, "employe_pseudo": employe, "poste": poste,
        "relation_poste": relation, "extension": None, "type_reel": None, "extension_coherente": None, "nb_mots": None,
        "origine": origine, "avertissements": [], "retard_s": 0, "empreinte": f"empreinte-{numero}",
        "kafka_partition": partition, "kafka_offset": numero, "kafka_horodatage": recu, "id_lot": 0, "traite_le": recu,
    }


def employe(pseudo: str, du: datetime, statut: str = "actif", fonction: str = "Salesman") -> dict:
    return {"employe_pseudo": pseudo, "fonction": fonction, "departement": "Ventes", "unite_fonctionnelle": "U1",
            "statut": statut, "valide_du": du, "valide_au": FIN_DES_TEMPS, "est_courant": True}


def habilitation(pseudo: str, du: datetime, statut: str = "active", type_habilitation: str = "usb") -> dict:
    return {"employe_pseudo": pseudo, "type_habilitation": type_habilitation, "statut": statut, "motif": "essai",
            "valide_du": du, "valide_au": FIN_DES_TEMPS, "est_courant": True}
