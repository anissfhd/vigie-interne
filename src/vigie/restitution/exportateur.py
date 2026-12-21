"""Exportateur Prometheus de la plateforme, lancé dans le conteneur outils : python -m vigie.restitution.exportateur 9108

Quatre sources, lues l'une après l'autre à chaque collecte de Prometheus :
- postgres : le schéma supervision et des agrégats de public (base analytics, rôle en lecture seule vigie_lecture) ;
- cdc : le retard des slots de réplication logique (vue système pg_replication_slots, même connexion) ;
- kafka : l'offset de fin de chaque topic du contrat, et le retard de chaque flux continu sur ses topics ;
- alertes : les messages de alertes.menaces, relus depuis le début du topic (nombre d'alertes, latence).

Une source en échec fait passer vigie_collecte_ok{source} à 0 et ses métriques disparaissent : on ne publie jamais 0 à la
place d'une valeur inconnue, sinon une panne ressemblerait à une plateforme calme. Une source dont le service n'existe pas
dans le groupe lancé (Kafka est absent du groupe « restitution ») n'est pas lue et n'a pas de vigie_collecte_ok : son
absence est voulue, ce n'est pas une panne.

Le calcul (lignes SQL et offsets vers des familles de métriques) est du Python pur, testé avec de fausses connexions.
prometheus_client ne sert qu'à l'exposition, et confluent_kafka qu'à la lecture de Kafka : tous deux sont importés tard.
"""
from __future__ import annotations

import argparse
import json
import logging
import socket
import sys
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone

from vigie import config

JOURNAL = logging.getLogger("vigie.exportateur")

# --- Catalogue des métriques ------------------------------------------------------------------------------------------
# Une seule liste : l'exposition, les tests, les panneaux Grafana et les règles Prometheus s'y réfèrent.
METRIQUES = {
    "vigie_flux_attendu": ("gauge", ("flux",),
                           "1 si le flux continu doit tourner (actif ou en erreur), 0 s'il a été arrêté volontairement"),
    "vigie_flux_battement_timestamp_seconds": ("gauge", ("flux",), "Dernier battement du flux, en secondes depuis 1970"),
    "vigie_flux_lignes_total": ("counter", ("flux",), "Lignes lues par le flux, somme de supervision.lots_flux"),
    "vigie_flux_duree_lot_seconds": ("gauge", ("flux",), "Durée du dernier micro-lot du flux"),
    "vigie_flux_retard_messages": ("gauge", ("flux", "topic"), "Messages Kafka que le flux n'a pas encore lus"),
    "vigie_kafka_messages_total": ("counter", ("topic",), "Messages écrits dans le topic : somme des offsets de fin"),
    "vigie_qualite_lignes_total": ("counter", ("source", "issue", "reglage"),
                                   "Lignes jugées par Silver, par issue (valide, quarantaine, doublon, efface)"),
    "vigie_qualite_rejets_total": ("counter", ("source", "regle", "criticite", "reglage"),
                                   "Lignes rejetées par chaque règle de qualité"),
    "vigie_porte_qualite_verdict": ("gauge", ("reglage", "verdict"),
                                    "1 pour le dernier verdict de la porte qualité, 0 pour les autres codes"),
    "vigie_table_ecriture_timestamp_seconds": ("gauge", ("couche", "table"), "Dernière écriture de la table Delta"),
    "vigie_publication_timestamp_seconds": ("gauge", ("table",), "Dernière publication de la table dans analytics"),
    "vigie_cdc_retard_bytes": ("gauge", ("slot",), "Journal (WAL) écrit mais pas encore confirmé par le slot"),
    "vigie_alertes_total": ("counter", ("gravite", "action", "origine"), "Messages lus dans alertes.menaces"),
    "vigie_alertes_illisibles_total": ("counter", (), "Messages de alertes.menaces impossibles à lire"),
    "vigie_latence_alerte_seconds": ("histogram", ("origine",),
                                     "Date Kafka du message d'alerte moins recue_le, date Kafka de l'événement déclencheur"),
    "vigie_collecte_ok": ("gauge", ("source",), "1 si la source a été lue pendant cette collecte, sinon 0"),
}
# Jusqu'à 2 h : au rattrapage de la période de test, les alertes de CERT sortent plusieurs minutes après leur premier
# signal ; un quantile au-delà du dernier seau fini vaudrait sa borne (tests/integration/chaine.sh ne l'écrit pas).
SEAUX = (1.0, 2.0, 5.0, 10.0, 15.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1200.0, 1800.0, 3600.0, 7200.0)

TOPIC_ALERTES = "alertes.menaces"
TOPICS = ("activites.brutes", "cdc.public.employes", "cdc.public.habilitations", "ref.postes", TOPIC_ALERTES)
# Topics lus par chaque requête continue qui lit Kafka. « score » lit Silver, mais note la position atteinte dans les
# activités : son retard se compte donc sur activites.brutes. Les requêtes silver_* lisent Delta : pas de retard Kafka.
TOPICS_DES_FLUX = {
    "bronze_activites": ("activites.brutes",),
    "bronze_cdc": ("cdc.public.employes", "cdc.public.habilitations"),
    "bronze_postes": ("ref.postes",),
    "score": ("activites.brutes",),
}
CODES_VERDICT = ("conforme", "derogation", "aucune_nouveaute", "incomplet", "rien_controle", "bilan_faux", "non_conforme")
GRAVITES = ("faible", "moyenne", "elevee", "critique")
ACTIONS = ("ouverture", "aggravation")
ORIGINES = ("rejeu", "generateur")

REQUETES_PG = {
    "flux_etat": "SELECT flux, etat, EXTRACT(EPOCH FROM battement_le)::float8 FROM supervision.flux_etat",
    "lignes_flux": "SELECT flux, SUM(nb_lus)::float8 FROM supervision.lots_flux GROUP BY flux",
    "dernier_lot": ("SELECT DISTINCT ON (flux) flux, duree_ms FROM supervision.lots_flux "
                    "ORDER BY flux, debut_le DESC, id_lot DESC"),
    "positions": ("SELECT DISTINCT ON (flux) flux, offsets_fin FROM supervision.lots_flux WHERE offsets_fin IS NOT NULL "
                  "ORDER BY flux, debut_le DESC, id_lot DESC"),
    "bilans": ("SELECT source, reglage, SUM(nb_valides)::float8, SUM(nb_quarantaine)::float8, SUM(nb_doublons)::float8, "
               "SUM(nb_effaces)::float8 FROM supervision.bilans_lots GROUP BY source, reglage"),
    "rejets": ("SELECT c.source, c.regle, c.criticite, b.reglage, SUM(c.nb_rejets)::float8 "
               "FROM supervision.controles_qualite c JOIN supervision.bilans_lots b USING (id_requete, id_lot, source) "
               "GROUP BY c.source, c.regle, c.criticite, b.reglage"),
    "verdicts": "SELECT DISTINCT ON (reglage) reglage, code FROM supervision.verdicts_qualite ORDER BY reglage, rendu_le DESC",
    "ecritures": ("SELECT couche, nom_table, EXTRACT(EPOCH FROM MAX(ecrit_le))::float8 FROM supervision.ecritures_tables "
                  "GROUP BY couche, nom_table"),
    "publications": ("SELECT table_publiee, EXTRACT(EPOCH FROM MAX(publiee_le))::float8 FROM public.publications "
                     "GROUP BY table_publiee"),
}
# Slots logiques seulement : un slot physique n'a pas de confirmed_flush_lsn.
REQUETE_CDC = ("SELECT slot_name, pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::float8 "
               "FROM pg_replication_slots WHERE confirmed_flush_lsn IS NOT NULL")
DELAI_REQUETE_MS = 3000   # une requête lente ne doit pas faire échouer toute la collecte (scrape_timeout de 10 s)
DELAI_KAFKA_S = 3.0
BUDGET_ALERTES_S = 4.0    # temps de lecture de alertes.menaces pendant une collecte
BUDGET_DEPART_S = 60.0    # au démarrage : relire tout le topic avant d'ouvrir le port


# --- Familles de métriques (Python pur) -------------------------------------------------------------------------------

@dataclass
class Famille:
    """Une métrique et ses échantillons : [(valeurs des étiquettes, valeur)]. Pour un histogramme, la valeur est un
    Histogramme."""
    nom: str
    echantillons: list = field(default_factory=list)

    def ajouter(self, etiquettes: tuple, valeur) -> None:
        self.echantillons.append((tuple(str(e) for e in etiquettes), valeur))


class Histogramme:
    """Seaux cumulés à la manière de Prometheus : chaque seau compte les valeurs inférieures ou égales à sa borne."""

    def __init__(self, seaux=SEAUX):
        self.bornes = tuple(seaux)
        self.comptes = [0] * len(self.bornes)
        self.nombre = 0
        self.somme = 0.0

    def observer(self, valeur: float) -> None:
        for i, borne in enumerate(self.bornes):
            if valeur <= borne:
                self.comptes[i] += 1
        self.nombre += 1
        self.somme += valeur

    def seaux_cumules(self) -> list[tuple[str, int]]:
        return [(repr(b), c) for b, c in zip(self.bornes, self.comptes)] + [("+Inf", self.nombre)]


def _nombre(valeur) -> float | None:
    return None if valeur is None else float(valeur)


def _famille(nom: str, lignes, etiquettes=lambda l: l[:-1], valeur=lambda l: l[-1]) -> Famille:
    """Famille dont chaque ligne donne un échantillon ; une valeur NULL ne donne rien (jamais un faux zéro)."""
    f = Famille(nom)
    for ligne in lignes:
        v = _nombre(valeur(ligne))
        if v is not None:
            f.ajouter(etiquettes(ligne), v)
    return f


def familles_postgres(lignes: dict[str, list[tuple]]) -> list[Famille]:
    """Métriques tirées des résultats de REQUETES_PG (une liste de tuples par requête)."""
    attendu = Famille("vigie_flux_attendu")
    for flux, etat, _ in lignes["flux_etat"]:
        # un flux en erreur reste attendu : sans battement depuis deux minutes, l'alerte VigieFluxMuet le signale
        attendu.ajouter((flux,), 0.0 if etat == "arrete" else 1.0)
    battement = _famille("vigie_flux_battement_timestamp_seconds", lignes["flux_etat"],
                         etiquettes=lambda l: l[:1], valeur=lambda l: l[2])
    duree = _famille("vigie_flux_duree_lot_seconds", lignes["dernier_lot"],
                     valeur=lambda l: None if l[1] is None else l[1] / 1000.0)
    qualite = Famille("vigie_qualite_lignes_total")
    for source, reglage, *nombres in lignes["bilans"]:
        for issue, nombre in zip(("valide", "quarantaine", "doublon", "efface"), nombres):
            if nombre is not None:
                qualite.ajouter((source, issue, reglage), float(nombre))
    verdict = Famille("vigie_porte_qualite_verdict")
    for reglage, code in lignes["verdicts"]:
        for possible in CODES_VERDICT + ((code,) if code not in CODES_VERDICT else ()):
            verdict.ajouter((reglage, possible), 1.0 if possible == code else 0.0)
    return [attendu, battement, _famille("vigie_flux_lignes_total", lignes["lignes_flux"]), duree, qualite,
            _famille("vigie_qualite_rejets_total", lignes["rejets"]), verdict,
            _famille("vigie_table_ecriture_timestamp_seconds", lignes["ecritures"]),
            _famille("vigie_publication_timestamp_seconds", lignes["publications"])]


def familles_cdc(lignes: list[tuple]) -> list[Famille]:
    return [_famille("vigie_cdc_retard_bytes", lignes)]


def positions_des_flux(lignes: list[tuple]) -> dict[str, dict[tuple[str, int], int]]:
    """{flux: {(topic, partition): prochain offset}} à partir de offsets_fin ({"topic|partition": offset})."""
    sortie = {}
    for flux, offsets in lignes:
        if isinstance(offsets, (str, bytes)):
            offsets = json.loads(offsets)
        positions = {}
        for cle, offset in (offsets or {}).items():
            topic, _, partition = str(cle).rpartition("|")
            positions[(topic, int(partition))] = int(offset)
        sortie[flux] = positions
    return sortie


def retards(bornes: dict[str, dict[int, tuple[int, int]]], positions: dict[str, dict[tuple[str, int], int]],
            flux_connus) -> Famille:
    """Σ par partition de max(fin - lu, 0). Une partition jamais lue part du premier offset encore disponible : les
    messages déjà effacés par la durée de conservation ne sont plus un retard rattrapable."""
    f = Famille("vigie_flux_retard_messages")
    for flux in sorted(flux_connus):
        lus = positions.get(flux, {})
        topics = TOPICS_DES_FLUX.get(flux) or tuple(sorted({t for t, _ in lus}))
        for topic in topics:
            if topic not in bornes:
                continue  # topic absent : retard inconnu, donc pas d'échantillon
            total = 0
            for partition, (bas, haut) in bornes[topic].items():
                total += max(haut - max(lus.get((topic, partition), bas), bas), 0)
            f.ajouter((flux, topic), float(total))
    return f


def familles_kafka(bornes: dict[str, dict[int, tuple[int, int]]]) -> list[Famille]:
    f = Famille("vigie_kafka_messages_total")
    for topic in sorted(bornes):
        f.ajouter((topic,), float(sum(haut for _, haut in bornes[topic].values())))
    return [f]


def instant(texte: str) -> float:
    """Secondes depuis 1970 d'une date ISO 8601 ; une date sans fuseau est en UTC (contrat : recue_le en UTC)."""
    moment = datetime.fromisoformat(str(texte).replace("Z", "+00:00"))
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.timestamp()


class LecteurAlertes:
    """Compte les messages de alertes.menaces depuis le début du topic. L'état reste en mémoire entre deux collectes."""

    def __init__(self):
        self.oublier()

    def oublier(self) -> None:
        """Topic recréé (ses offsets repartent de zéro) : tout recompter depuis le début."""
        self.positions: dict[int, int] = {}
        self.compteurs: Counter = Counter()
        self.latences: dict[str, Histogramme] = {}
        self.illisibles = 0

    def lire(self, valeur: bytes | None, horodatage: tuple[int, int] | None) -> None:
        """`horodatage` : (type, millisecondes) de confluent_kafka ; type 0 = pas de date."""
        try:
            message = json.loads(valeur)
            gravite, action, origine = message["gravite"], message["action"], message["origine"]
            recue = instant(message["recue_le"])
            if gravite not in GRAVITES or action not in ACTIONS or origine not in ORIGINES:
                raise ValueError("valeur hors contrat")
        except (TypeError, ValueError, KeyError):
            self.illisibles += 1
            return
        self.compteurs[(gravite, action, origine)] += 1
        if horodatage and horodatage[0] != 0 and horodatage[1] > 0:
            # emise_le : date du courtier (LogAppendTime) ; recue_le : date Kafka du premier signal, posée par le producteur des
            # activités (CreateTime). Tous les conteneurs partagent l'horloge de la machine : pas de dérive
            self.latences.setdefault(origine, Histogramme()).observer(max(horodatage[1] / 1000.0 - recue, 0.0))

    def familles(self) -> list[Famille]:
        alertes = Famille("vigie_alertes_total")
        for etiquettes in sorted(self.compteurs):
            alertes.ajouter(etiquettes, float(self.compteurs[etiquettes]))
        latence = Famille("vigie_latence_alerte_seconds")
        for origine in sorted(self.latences):
            latence.ajouter((origine,), self.latences[origine])
        illisibles = Famille("vigie_alertes_illisibles_total")
        illisibles.ajouter((), float(self.illisibles))
        return [alertes, latence, illisibles]


# --- Accès aux sources -------------------------------------------------------------------------------------------------

def connecter_analytics():
    """Connexion en lecture seule, rôle vigie_lecture : l'exportateur ne peut rien modifier."""
    connexion = config.pg("analytics", role="vigie_lecture", mdp=config.variable("VIGIE_PG_LECTURE_MDP"))
    connexion.set_session(readonly=True, autocommit=True)
    with connexion.cursor() as curseur:
        curseur.execute(f"SET statement_timeout = {DELAI_REQUETE_MS}")
    return connexion


class SourcePostgres:
    """Une connexion gardée d'une collecte à l'autre ; refaite après une erreur."""

    def __init__(self, connecter=connecter_analytics):
        self.connecter = connecter
        self.connexion = None

    def lire(self, requetes: dict[str, str]) -> dict[str, list[tuple]]:
        try:
            if self.connexion is None or self.connexion.closed:
                self.connexion = self.connecter()
            resultats = {}
            with self.connexion.cursor() as curseur:
                for nom, sql in requetes.items():
                    curseur.execute(sql)
                    resultats[nom] = curseur.fetchall()
            return resultats
        except Exception:
            self.fermer()
            raise

    def fermer(self) -> None:
        if self.connexion is not None:
            try:
                self.connexion.close()
            except Exception:  # noqa: BLE001 - connexion déjà perdue
                pass
        self.connexion = None


def hote_resolu(adresse: str) -> bool:
    """Vrai si le nom du serveur Kafka existe sur le réseau. Docker ne nomme que les conteneurs lancés : un service hors
    du groupe démarré n'a pas de nom, et sa source n'est alors pas lue."""
    hote, _, port = adresse.split(",")[0].strip().rpartition(":")
    if not hote:
        hote, port = port, "9092"
    try:
        socket.getaddrinfo(hote, int(port))
        return True
    except (OSError, ValueError):
        return False


class SourceKafka:
    """Offsets de fin des topics et lecture de alertes.menaces, sans jamais valider d'offset (aucun effet sur Kafka)."""

    def __init__(self, adresse: str | None = None, fabrique=None, topics=TOPICS, topic_alertes: str = TOPIC_ALERTES):
        self.adresse = adresse or config.kafka()
        self.fabrique = fabrique or self._consommateur
        self.topics, self.topic_alertes = tuple(topics), topic_alertes
        self.consommateur = None

    def _consommateur(self):
        from confluent_kafka import Consumer

        return Consumer({"bootstrap.servers": self.adresse, "group.id": "vigie-exportateur", "client.id": "vigie-exportateur",
                         "enable.auto.commit": False, "enable.auto.offset.store": False, "auto.offset.reset": "earliest",
                         "socket.timeout.ms": int(DELAI_KAFKA_S * 1000), "reconnect.backoff.max.ms": 10000,
                         "log.connection.close": False})

    def present(self) -> bool:
        if hote_resolu(self.adresse):
            return True
        self.fermer()  # le service a disparu : arrêter le consommateur évite un journal rempli d'échecs de connexion
        return False

    def _client(self):
        if self.consommateur is None:
            self.consommateur = self.fabrique()
        return self.consommateur

    def bornes(self, topics=None) -> dict[str, dict[int, tuple[int, int]]]:
        """{topic: {partition: (premier offset, offset de fin)}} des topics qui existent."""
        from confluent_kafka import TopicPartition

        topics = self.topics if topics is None else topics
        client = self._client()
        meta = client.list_topics(timeout=DELAI_KAFKA_S)
        sortie = {}
        for topic in topics:
            t = meta.topics.get(topic)
            if t is None or t.error is not None:
                continue
            sortie[topic] = {p: tuple(client.get_watermark_offsets(TopicPartition(topic, p), timeout=DELAI_KAFKA_S,
                                                                     cached=False)) for p in sorted(t.partitions)}
        return sortie

    def avancer(self, lecteur: LecteurAlertes, budget: float, bornes: dict | None = None) -> bool:
        """Lit alertes.menaces à partir des positions du lecteur. Rend vrai si la fin du topic est atteinte."""
        from confluent_kafka import TopicPartition

        topic = self.topic_alertes
        bornes = (bornes if bornes is not None else self.bornes((topic,))).get(topic)
        if bornes is None:
            raise RuntimeError(f"topic {topic} absent")
        if any(lecteur.positions.get(p, 0) > haut for p, (_, haut) in bornes.items()):
            JOURNAL.warning("%s a été recréé : les alertes sont recomptées depuis le début", topic)
            lecteur.oublier()
        a_lire = {}
        for partition, (bas, haut) in bornes.items():
            position = max(lecteur.positions.get(partition, bas), bas)
            lecteur.positions[partition] = position
            if position < haut:
                a_lire[partition] = haut
        if not a_lire:
            return True
        client = self._client()
        client.assign([TopicPartition(topic, p, lecteur.positions[p]) for p in a_lire])
        fin = time.monotonic() + budget
        try:
            while a_lire and time.monotonic() < fin:
                for message in client.consume(num_messages=500, timeout=min(1.0, max(fin - time.monotonic(), 0.01))):
                    if message.error() is not None:
                        continue  # fin de partition ou erreur passagère : librdkafka réessaie seul
                    lecteur.lire(message.value(), message.timestamp())
                    lecteur.positions[message.partition()] = message.offset() + 1
                    if message.offset() + 1 >= a_lire.get(message.partition(), float("inf")):
                        a_lire.pop(message.partition(), None)
        finally:
            client.unassign()
        return not a_lire

    def fermer(self) -> None:
        if self.consommateur is not None:
            try:
                self.consommateur.close()
            except Exception:  # noqa: BLE001
                pass
        self.consommateur = None


# --- Collecte ----------------------------------------------------------------------------------------------------------

class Exportateur:
    """Lit chaque source séparément ; une source en échec n'empêche pas de publier les autres."""

    def __init__(self, postgres: SourcePostgres, kafka: SourceKafka | None, lecteur: LecteurAlertes | None = None):
        self.postgres, self.kafka = postgres, kafka
        self.lecteur = lecteur or LecteurAlertes()
        self.verrou = threading.Lock()
        self.etats: dict[str, bool] = {}

    def _noter(self, source: str, reussi: bool, erreur: Exception | None = None) -> int:
        """Écrit dans le journal seulement quand l'état d'une source change : pas une ligne par collecte."""
        if self.etats.get(source) != reussi:
            if reussi:
                JOURNAL.info("source %s : lue", source)
            else:
                JOURNAL.warning("source %s : lecture impossible (%s: %s)", source, type(erreur).__name__, erreur)
        self.etats[source] = reussi
        return 1 if reussi else 0

    def collecter(self) -> list[Famille]:
        with self.verrou:
            return self._collecter()

    def _collecter(self) -> list[Famille]:
        familles, ok, lignes = [], {}, None
        try:
            lignes = self.postgres.lire(REQUETES_PG)
            familles += familles_postgres(lignes)
            ok["postgres"] = self._noter("postgres", True)
        except Exception as erreur:  # noqa: BLE001 - toute erreur rend la source inconnue, jamais fausse
            lignes = None
            ok["postgres"] = self._noter("postgres", False, erreur)
        try:
            if lignes is None:  # base injoignable : ne pas attendre une seconde fois la fin du délai de connexion
                raise RuntimeError("base analytics injoignable")
            familles += familles_cdc(self.postgres.lire({"cdc": REQUETE_CDC})["cdc"])
            ok["cdc"] = self._noter("cdc", True)
        except Exception as erreur:  # noqa: BLE001
            ok["cdc"] = self._noter("cdc", False, erreur)
        if self.kafka is not None and self.kafka.present():
            bornes = None
            try:
                bornes = self.kafka.bornes()
                familles += familles_kafka(bornes)
                if lignes is not None:  # le retard a besoin des positions lues dans PostgreSQL
                    flux = {l[0] for l in lignes["flux_etat"]}
                    familles.append(retards(bornes, positions_des_flux(lignes["positions"]), flux))
                ok["kafka"] = self._noter("kafka", True)
            except Exception as erreur:  # noqa: BLE001
                ok["kafka"] = self._noter("kafka", False, erreur)
            try:
                if bornes is None:
                    raise RuntimeError("offsets de fin inconnus")
                self.kafka.avancer(self.lecteur, BUDGET_ALERTES_S, bornes)
                familles += self.lecteur.familles()
                ok["alertes"] = self._noter("alertes", True)
            except Exception as erreur:  # noqa: BLE001
                ok["alertes"] = self._noter("alertes", False, erreur)
        collecte = Famille("vigie_collecte_ok")
        for source in sorted(ok):
            collecte.ajouter((source,), float(ok[source]))
        return [f for f in familles if f.echantillons] + [collecte]

    def rattraper(self, budget: float = BUDGET_DEPART_S) -> None:
        """Relit tout alertes.menaces avant l'ouverture du port : sinon les compteurs partiraient de zéro puis
        sauteraient, et Prometheus croirait à une rafale d'alertes."""
        if self.kafka is None or not self.kafka.present():
            return
        fin = time.monotonic() + budget
        try:
            while time.monotonic() < fin:
                if self.kafka.avancer(self.lecteur, max(fin - time.monotonic(), 0.1)):
                    break
            JOURNAL.info("%s relu : %d messages", self.kafka.topic_alertes, sum(self.lecteur.compteurs.values()))
        except Exception as erreur:  # noqa: BLE001 - Kafka pas encore prêt : la lecture reprendra à la collecte suivante
            JOURNAL.warning("%s pas encore relu (%s)", self.kafka.topic_alertes, erreur)


# --- Exposition --------------------------------------------------------------------------------------------------------

def vers_prometheus(famille: Famille):
    """Famille -> objet de prometheus_client (importé ici : le calcul ne dépend pas de la bibliothèque)."""
    from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, HistogramMetricFamily

    genre, etiquettes, aide = METRIQUES[famille.nom]
    if genre == "histogram":
        sortie = HistogramMetricFamily(famille.nom, aide, labels=etiquettes)
        for valeurs, h in famille.echantillons:
            sortie.add_metric(list(valeurs), buckets=h.seaux_cumules(), sum_value=h.somme)
        return sortie
    classe = CounterMetricFamily if genre == "counter" else GaugeMetricFamily
    sortie = classe(famille.nom, aide, labels=etiquettes)
    for valeurs, valeur in famille.echantillons:
        sortie.add_metric(list(valeurs), valeur)
    return sortie


class Collecteur:
    """Collecteur de prometheus_client : la lecture des sources a lieu à chaque requête sur /metrics."""

    def __init__(self, exportateur: Exportateur):
        self.exportateur = exportateur

    def describe(self):
        return []  # rien à lire à l'enregistrement : les sources ne sont interrogées qu'aux collectes

    def collect(self):
        for famille in self.exportateur.collecter():
            yield vers_prometheus(famille)


def main(argv=None) -> int:
    parseur = argparse.ArgumentParser(prog="python -m vigie.restitution.exportateur",
                                      description="Expose les métriques de VigieInterne pour Prometheus.")
    parseur.add_argument("port", nargs="?", type=int, default=9108, help="port HTTP de /metrics (défaut : 9108)")
    parseur.add_argument("--adresse", default="0.0.0.0", help="adresse d'écoute (défaut : toutes)")
    args = parseur.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s")

    from prometheus_client import REGISTRY, start_http_server

    exportateur = Exportateur(SourcePostgres(), SourceKafka())
    exportateur.rattraper()
    REGISTRY.register(Collecteur(exportateur))
    start_http_server(args.port, addr=args.adresse)
    JOURNAL.info("exportateur prêt : http://%s:%d/metrics", args.adresse, args.port)
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
