"""Topics Kafka du contrat (docs/CONTRAT.md, § 2) et clients confluent_kafka réglés une seule fois pour les sources.

Les noms sont réunis dans `Topics` : un essai leur ajoute un préfixe et ne touche jamais aux vrais topics.
Le temps métier (2010-2011) n'est jamais donné comme horodatage Kafka : la rétention se calcule sur l'horodatage du message,
et des messages datés de 2010 seraient effacés aussitôt.
"""
from __future__ import annotations

import socket
import time
from dataclasses import dataclass, fields
from urllib.parse import urlsplit

from vigie import config

JOUR_MS = 86_400_000
LECTURE_MAX_S = 120.0  # au-delà, une lecture jusqu'à la fin d'un topic est considérée comme bloquée


@dataclass(frozen=True)
class Topics:
    activites: str = "activites.brutes"
    employes: str = "cdc.public.employes"
    habilitations: str = "cdc.public.habilitations"
    postes: str = "ref.postes"
    alertes: str = "alertes.menaces"
    battement: str = "__debezium-heartbeat.cdc"  # écrit par Debezium : Kafka ne crée aucun topic tout seul

    @classmethod
    def avec_prefixe(cls, prefixe: str) -> Topics:
        return cls(**{champ.name: prefixe + champ.default for champ in fields(cls)})

    def cdc(self, table: str) -> str:
        """Topic CDC d'une table de la base RH."""
        return {"employes": self.employes, "habilitations": self.habilitations}[table]

    def reglages(self) -> dict[str, tuple[int, dict[str, str]]]:
        """{topic : (partitions, configuration)}. Un topic en clair vit environ une semaine ; le seul topic long est chiffré.

        Le segment actif n'est jamais nettoyé : segment.ms à un jour fait respecter la durée annoncée aux topics courts.
        """
        cdc = {"cleanup.policy": "delete", "retention.ms": str(7 * JOUR_MS), "segment.ms": str(JOUR_MS)}
        return {
            self.activites: (3, {"cleanup.policy": "delete", "retention.ms": str(365 * JOUR_MS)}),
            self.employes: (1, dict(cdc)),
            self.habilitations: (1, dict(cdc)),
            self.postes: (1, {"cleanup.policy": "compact", "max.compaction.lag.ms": str(5 * JOUR_MS),
                              "segment.ms": str(JOUR_MS), "delete.retention.ms": str(JOUR_MS)}),
            self.alertes: (1, {"cleanup.policy": "delete", "retention.ms": str(30 * JOUR_MS), "segment.ms": str(JOUR_MS),
                               "message.timestamp.type": "LogAppendTime"}),  # latence mesurée avec la seule horloge du broker
            self.battement: (1, {"cleanup.policy": "delete", "retention.ms": str(JOUR_MS), "segment.ms": str(JOUR_MS)}),
        }


def service_present(adresse: str) -> bool:
    """Faux si aucun hôte de l'adresse ne se résout : le service ne fait pas partie du groupe démarré.

    `adresse` : liste « hôte:port » de Kafka, ou adresse http de Kafka Connect.
    """
    if "://" in adresse:
        hotes = [urlsplit(adresse).hostname]
    else:
        hotes = [partie.strip().rsplit(":", 1)[0].strip("[]") for partie in adresse.split(",") if partie.strip()]
    for hote in hotes:
        try:
            socket.getaddrinfo(hote, None)
            return True
        except (socket.gaierror, UnicodeError, TypeError):
            continue
    return False


# --- Clients ------------------------------------------------------------------------------------------------------------

def creer_producteur(**reglages):
    """Producteur des sources. Les réglages viennent de donnees.md, § 7."""
    from confluent_kafka import Producer

    return Producer({
        "bootstrap.servers": config.kafka(), "client.id": "vigie-sources",
        "enable.idempotence": True, "acks": "all",            # ni perte ni doublon pendant une session
        "partitioner": "murmur2_random",                      # même partition par clé que les clients Java (Spark)
        "compression.type": "none",                           # un contenu chiffré ne se compresse pas
        "linger.ms": 50, "queue.buffering.max.kbytes": 65536,  # le conteneur outils a peu de mémoire
        **reglages})


def creer_consommateur(**reglages):
    """Consommateur sans groupe actif : les partitions sont choisies à la main et aucune position n'est enregistrée."""
    from confluent_kafka import Consumer

    return Consumer({
        "bootstrap.servers": config.kafka(), "group.id": "vigie-sources-lecture", "enable.auto.commit": False,
        "enable.partition.eof": True, "auto.offset.reset": "earliest", **reglages})


def creer_admin():
    from confluent_kafka.admin import AdminClient

    return AdminClient({"bootstrap.servers": config.kafka()})


class EnvoiEchoue(RuntimeError):
    """Kafka n'a pas confirmé tous les messages : les positions ne doivent pas avancer."""


class Emetteur:
    """Producteur qui compte les accusés de réception. Une position n'est confirmée qu'après un vidage sans échec."""

    def __init__(self, producteur=None):
        self.producteur = producteur if producteur is not None else creer_producteur()
        self.envoyes = 0
        self.octets = 0
        self.echecs = 0
        self.erreur = None

    def _accuser(self, erreur, _message) -> None:
        if erreur is not None:
            self.echecs += 1
            self.erreur = self.erreur or erreur

    def envoyer(self, topic: str, cle: bytes | None, valeur: bytes | None, rappel=None) -> None:
        """Envoi asynchrone. `rappel(erreur, message)` reçoit en plus l'accusé de réception (partition et position)."""
        if rappel is None:
            accuser = self._accuser
        else:
            def accuser(erreur, message):
                self._accuser(erreur, message)
                rappel(erreur, message)
        while True:
            try:
                self.producteur.produce(topic, value=valeur, key=cle, on_delivery=accuser)
                break
            except BufferError:  # file d'attente pleine : laisser partir des messages avant de réessayer
                self.producteur.poll(0.2)
        self.producteur.poll(0)
        self.envoyes += 1
        self.octets += len(valeur or b"")

    def attendre(self, secondes: float) -> None:
        """Attente qui continue de traiter les accusés de réception."""
        self.producteur.poll(max(secondes, 0.0))

    def vider(self, delai: float = 120.0) -> None:
        restants = self.producteur.flush(delai)
        if restants or self.echecs:
            raise EnvoiEchoue(f"{restants} message(s) sans réponse et {self.echecs} refusé(s) par Kafka ; première erreur : {self.erreur}")


# --- Lecture -------------------------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Lu:
    topic: str
    partition: int
    position: int
    cle: bytes | None
    valeur: bytes | None
    horodatage_ms: int


def partitions(consommateur, topic: str, delai: float = 30.0) -> list[int]:
    meta = consommateur.list_topics(topic, timeout=delai).topics.get(topic)
    if meta is None or meta.error is not None or not meta.partitions:
        raise RuntimeError(f"topic {topic} absent : lancer d'abord « python -m vigie.sources.amorcer »")
    return sorted(meta.partitions)


def fins(topic: str, consommateur=None) -> dict[int, int]:
    """Prochaine position de chaque partition : ce qui sera écrit ensuite commencera là."""
    from confluent_kafka import TopicPartition

    c = consommateur if consommateur is not None else creer_consommateur()
    try:
        return {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=30, cached=False)[1] for p in partitions(c, topic)}
    finally:
        if consommateur is None:
            c.close()


def lire(topic: str, debuts: dict[int, int] | None = None, derniers: int | None = None, consommateur=None,
         delai: float = LECTURE_MAX_S) -> list[Lu]:
    """Messages du topic jusqu'à sa fin au moment de l'appel, dans l'ordre de chaque partition.

    `debuts` : position de départ par partition (début du topic sinon) ; `derniers` : seulement les n derniers de chaque
    partition. Un topic compacté a des trous dans ses positions : la fin d'une partition est signalée par Kafka.
    """
    from confluent_kafka import KafkaError, KafkaException, TopicPartition

    c = consommateur if consommateur is not None else creer_consommateur()
    try:
        bornes = {}
        for p in partitions(c, topic):
            bas, haut = c.get_watermark_offsets(TopicPartition(topic, p), timeout=30, cached=False)
            debut = bas if debuts is None else max(bas, debuts.get(p, bas))
            if derniers is not None:
                debut = max(debut, haut - derniers)
            if haut > debut:
                bornes[p] = (debut, haut)
        if not bornes:
            return []
        c.assign([TopicPartition(topic, p, debut) for p, (debut, _) in bornes.items()])
        restantes, lus, limite = set(bornes), [], time.monotonic() + delai
        while restantes:
            if time.monotonic() > limite:
                raise TimeoutError(f"lecture de {topic} inachevée après {delai:.0f} s")
            message = c.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    restantes.discard(message.partition())
                    continue
                raise KafkaException(message.error())
            p = message.partition()
            if p in restantes and message.offset() < bornes[p][1]:
                lus.append(Lu(topic, p, message.offset(), message.key(), message.value(), message.timestamp()[1]))
            if message.offset() + 1 >= bornes[p][1]:
                restantes.discard(p)
        c.unassign()
        return lus
    finally:
        if consommateur is None:
            c.close()


def etat_compacte(topic: str, consommateur=None) -> dict[str, bytes]:
    """Dernière valeur de chaque clé d'un topic compacté (ref.postes) : ce que verrait un nouveau lecteur."""
    etat = {}
    for lu in lire(topic, consommateur=consommateur):
        if lu.cle is not None:
            etat[lu.cle.decode()] = lu.valeur
    return etat
