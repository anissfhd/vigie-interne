"""Barrière CDC : une activité ne part qu'une fois visibles dans Kafka les changements RH qui la précèdent (garantie G1).

Deux preuves, selon le moment :
- après une transaction, chaque ligne modifiée est lue dans son topic CDC avec sa date d'effet (environ une seconde) ;
- au départ d'un rejeu, le slot de Debezium a confirmé la position actuelle du journal de PostgreSQL. Cette preuve couvre
  ce qu'un programme précédent a écrit avant une coupure, même au-delà des 7 jours de rétention des topics CDC. Elle est
  lente, car Kafka Connect ne confirme ses positions que toutes les 60 secondes : elle ne sert qu'au départ.
"""
from __future__ import annotations

import json
import time
from collections import Counter
from collections.abc import Iterable
from datetime import datetime, timezone

from vigie.sources import topics as kafka
from vigie.sources.base_rh import CLES, Modifie

SLOT = "vigie_rh"  # slot.name de infra/debezium/rh.json
ATTENTE_S = 120.0


class BarriereNonFranchie(RuntimeError):
    """Debezium n'a pas porté les changements dans Kafka à temps : continuer casserait l'ordre promis aux lecteurs."""


def date_ms(texte: str) -> int:
    """Date métier telle que Debezium l'écrit (time.precision.mode=connect) : millisecondes depuis 1970, lue en UTC."""
    return int(datetime.fromisoformat(texte).replace(tzinfo=timezone.utc).timestamp()) * 1000


def manquants(attendus: Iterable[tuple]) -> str:
    """« topic : nombre » pour chaque topic CDC où des changements manquent. La clé d'une ligne RH porte l'identifiant de
    l'employé en clair : elle ne figure jamais dans un message d'erreur, qui finit dans les journaux."""
    par_topic = Counter(topic for topic, _, _ in attendus)
    return ", ".join(f"{topic} : {nombre}" for topic, nombre in sorted(par_topic.items()))


class SansBarriere:
    """Pour les essais sans Kafka Connect : ne vérifie rien. Jamais utilisée par les programmes eux-mêmes."""

    def au_depart(self) -> None:
        pass

    def noter(self) -> None:
        pass

    def attendre(self, modifies: Iterable[Modifie]) -> None:
        pass

    def fermer(self) -> None:
        pass


class BarriereCdc:
    def __init__(self, base, topics: kafka.Topics, delai: float = ATTENTE_S, slot: str = SLOT):
        self.base, self.topics, self.delai, self.slot = base, topics, delai, slot
        self.tables = {topics.employes: "employes", topics.habilitations: "habilitations"}
        self.consommateur = None
        self.debuts: dict[str, dict[int, int]] = {}

    def _consommateur(self):
        if self.consommateur is None:
            self.consommateur = kafka.creer_consommateur(**{"enable.partition.eof": False})
        return self.consommateur

    def fermer(self) -> None:
        if self.consommateur is not None:
            self.consommateur.close()
            self.consommateur = None

    def au_depart(self) -> None:
        """Tout ce qui est déjà validé dans la base doit être dans Kafka avant le premier message d'activité."""
        cible, limite = self.base.lsn_courant(), time.monotonic() + self.delai
        while True:
            atteint = self.base.lsn_confirme(self.slot, cible)
            if atteint is None:
                raise BarriereNonFranchie(f"slot {self.slot} absent : le connecteur Debezium n'a jamais démarré "
                                          "(lancer « python -m vigie.sources.amorcer » avec Kafka Connect allumé)")
            if atteint:
                return
            if time.monotonic() > limite:
                raise BarriereNonFranchie(f"Debezium n'a pas confirmé la position {cible} du journal en {self.delai:.0f} s")
            time.sleep(2)

    def noter(self) -> None:
        """Fin actuelle des topics CDC, relevée AVANT une transaction : ses messages arriveront après."""
        self.debuts = {topic: kafka.fins(topic, self._consommateur()) for topic in self.tables}

    def attendre(self, modifies: Iterable[Modifie]) -> None:
        """Lit les topics CDC depuis les positions notées, jusqu'à voir chaque ligne modifiée avec sa date d'effet."""
        attendus = {(self.topics.cdc(m.table), m.cle, None if m.date_effet is None else date_ms(m.date_effet)) for m in modifies}
        if not attendus:
            return
        from confluent_kafka import KafkaException, TopicPartition

        c = self._consommateur()
        c.assign([TopicPartition(topic, p, position) for topic, fins in self.debuts.items() for p, position in fins.items()])
        limite = time.monotonic() + self.delai
        try:
            while attendus:
                if time.monotonic() > limite:
                    raise BarriereNonFranchie(f"{len(attendus)} changement(s) RH absents des topics CDC après {self.delai:.0f} s "
                                              f"({manquants(attendus)}) : Debezium tourne-t-il ?")
                message = c.poll(1.0)
                if message is None:
                    continue
                if message.error():
                    raise KafkaException(message.error())
                vu = self.lire_cdc(message.topic(), message.key(), message.value())
                if vu is not None:
                    attendus.discard(vu)
        finally:
            c.unassign()

    def lire_cdc(self, topic: str, cle: bytes | None, valeur: bytes | None) -> tuple | None:
        """(topic, clé, date d'effet en ms ou None pour une suppression) d'un message Debezium, ou None s'il est sans intérêt."""
        table = self.tables.get(topic)
        if table is None or cle is None or valeur is None:
            return None
        cle_json, enveloppe = json.loads(cle), json.loads(valeur)
        identite = tuple(cle_json.get(c) for c in CLES[table])
        if enveloppe.get("op") == "d":
            return topic, identite, None
        apres = enveloppe.get("after") or {}
        return topic, identite, apres.get("date_effet")
