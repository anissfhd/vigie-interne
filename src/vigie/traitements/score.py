"""Notation en continu : la requête « score ».

Elle lit silver.activites en flux à partir de la coupure de gold.profils, ajoute à chaque événement l'état RH valable à sa
date, fait avancer le profil de chaque employé dans l'état Spark (etat.calculer_variables, amorcé par gold.profils), note
l'événement (service.noter), puis enregistre scores, signaux et alertes dans gold.scores_flux, gold.signaux_flux et
gold.alertes_flux. L'ouverture d'une alerte, puis chaque aggravation, part dans le topic Kafka alertes.menaces.

Ordre des écritures dans un micro-lot (modele.md 10.4) : scores, signaux, alertes recalculées sur TOUS les signaux des
journées touchées, messages Kafka, puis alertes avec leur gravité publiée ; Spark valide l'état (les profils) en dernier.
Un lot rejoué après une panne redonne donc les mêmes tables : chaque ajout porte le numéro du lot et Delta ignore un ajout
déjà fait. Au pire, un message Kafka part deux fois ; le consommateur le reconnaît à (id_alerte, gravite).

Rattrapage sans le flux continu (même point de reprise, donc même verrou) :
    python -m vigie.traitements.score [--reglage v1|v2] [--amorcer]
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from vigie import config, regles
from vigie.modele import service
from vigie.traitements import commun, etat, signaux
from vigie.traitements.flux import decider, en_cles, partitions, retenir

NOM = "score"
TOPIC_ALERTES = "alertes.menaces"   # lu à chaque démarrage : un essai le remplace par un topic à lui
DECLENCHEUR = {"processingTime": "5 seconds"}
# Fichiers de Silver lus par micro-lot. Assez grand pour ne pas couper un ajout de Silver en deux lots : les événements
# d'un employé arrivent alors dans l'ordre, ce que demande son profil (sinon : en_retard = 1, etat.py).
MAX_FICHIERS = 1000
AMORCE = "vigie_amorce.json"        # dans le dossier de reprise : supprimer ce dossier, c'est aussi oublier l'amorce
POSITIONS = "vigie_positions.json"
TABLES = ("scores_flux", "signaux_flux", "alertes_flux")
FORMAT_METIER = "yyyy-MM-dd'T'HH:mm:ss"          # temps métier, sans fuseau (CONTRAT.md, section 2)
FORMAT_REEL = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"     # temps réel, en UTC (session Spark en UTC)

# Lu par l'écouteur de vigie.traitements.flux : version du modèle et positions atteintes à la fin des derniers lots.
SUIVI: dict = {}
LOTS_SUIVIS = 50


def numero_jour(jour: str) -> F.Column:
    """Jours depuis le 1er janvier 1970 : le « jour » de vigie.regles."""
    return F.datediff(jour, F.lit("1970-01-01").cast("date"))


def au_dela(positions: dict[int, int]) -> F.Column:
    """Vrai pour une ligne placée à cette position de sa partition, ou après. Une partition absente compte depuis 0."""
    condition = F.lit(True)
    for partition, position in sorted(positions.items()):
        condition = F.when(F.col("kafka_partition") == partition, F.col("kafka_offset") >= position).otherwise(condition)
    return condition


# --- Amorçage : coupure de gold.profils, démarrage muet, nettoyage ----------------------------------------------------

@dataclass
class Amorce:
    """Point de départ d'un dossier de reprise, écrit au premier démarrage puis relu à chaque reprise.

    `id` nomme les ajouts idempotents dans Delta (txnAppId) : il naît et meurt avec le dossier de reprise, comme les
    numéros de lot de Spark. `coupure` : première position lue, par partition ; ce qui précède est déjà dans les profils.
    `muet` : sous ces positions, une alerte est notée publiée sans être envoyée, car un flux précédent l'a déjà envoyée
    (celui de l'autre réglage avant une bascule, ou celui d'un ancien dossier de reprise).
    """
    id: str
    coupure: dict[int, int]
    muet: dict[int, int]
    cree_le: str

    @classmethod
    def lire(cls, chemin: Path) -> Amorce:
        brut = json.loads(chemin.read_text(encoding="utf-8"))
        return cls(brut["id"], partitions(brut["coupure"]), partitions(brut["muet"]), brut["cree_le"])

    def ecrire(self, chemin: Path) -> None:
        ecrire_json(chemin, {**asdict(self), "coupure": en_cles(self.coupure), "muet": en_cles(self.muet)})


def ecrire_json(chemin: Path, contenu) -> None:
    chemin.parent.mkdir(parents=True, exist_ok=True)
    temporaire = chemin.with_name(chemin.name + ".tmp")
    temporaire.write_text(json.dumps(contenu, ensure_ascii=False), encoding="utf-8")
    os.replace(temporaire, chemin)


def deja_lance(dossier: Path) -> bool:
    """Spark a déjà inscrit au moins un lot dans ce dossier : une reprise garde l'amorce du premier démarrage."""
    offsets = dossier / "offsets"
    return offsets.is_dir() and any(f.name.isdigit() for f in offsets.iterdir())


def premier_lot_valide(dossier: Path) -> bool:
    """Spark ne lit l'état initial qu'au lot 0 : tant que ce lot n'est pas validé, une reprise doit le redonner."""
    return (dossier / "commits" / "0").exists()


def profils(spark: SparkSession, reglage: str) -> tuple[DataFrame, dict[int, int]]:
    """Profils de gold.profils au format etat.SCHEMA_AMORCE, et leur coupure. Sans profils, Silver est lu en entier."""
    if not commun.existe(spark, "gold", "profils", reglage):
        return spark.createDataFrame([], etat.SCHEMA_AMORCE), {}
    table = commun.lire(spark, "gold", "profils", reglage)
    coupures = [ligne["coupure"] for ligne in table.select("coupure").distinct().limit(2).collect()]
    if len(coupures) > 1:
        raise ValueError("gold.profils mélange plusieurs coupures : relancer le travail variables")
    colonnes = [definition.split()[0] for definition in etat.SCHEMA_AMORCE.split(", ")]
    return table.select(*colonnes), (partitions(json.loads(coupures[0])) if coupures else {})


def muet_automatique() -> dict[int, int]:
    """Positions atteintes par le dernier lot connu de la requête « score », quel que soit son réglage."""
    if not config.suivi_actif():
        return {}
    lignes = commun.executer("analytics", "SELECT offsets_fin FROM supervision.lots_flux WHERE flux = %s "
                                          "AND offsets_fin IS NOT NULL ORDER BY debut_le DESC LIMIT 1", (NOM,))
    return partitions(lignes[0][0]) if lignes else {}


def oublier_au_dela(spark: SparkSession, reglage: str, coupure: dict[int, int]) -> None:
    """Retire des tables du flux les événements que le nouvel amorçage va noter à nouveau : sans cela, ils y seraient
    deux fois. Les alertes restent : leur gravité publiée évite de renvoyer un message déjà parti."""
    if not commun.existe(spark, "gold", "scores_flux", reglage):
        return
    from delta.tables import DeltaTable

    scores = DeltaTable.forPath(spark, commun.chemin("gold", "scores_flux", reglage))
    a_refaire = scores.toDF().where(au_dela(coupure)).select("id_evenement")
    if commun.existe(spark, "gold", "signaux_flux", reglage):
        (DeltaTable.forPath(spark, commun.chemin("gold", "signaux_flux", reglage)).alias("t")
         .merge(a_refaire.alias("s"), "t.id_evenement = s.id_evenement").whenMatchedDelete().execute())
    scores.delete(au_dela(coupure))


def preparer(spark: SparkSession, reglage: str, dossier: Path, muet: dict[str, int] | None) -> tuple[Amorce, DataFrame]:
    """Amorce du dossier de reprise et état initial à donner à Spark (vide pour une reprise : Spark relit son état).

    gold.profils peut avoir été recalculé depuis le premier démarrage : une reprise ne le relit que si le lot 0 n'a jamais
    été validé, et refuse alors une autre coupure que celle de l'amorce.
    """
    vide = spark.createDataFrame([], etat.SCHEMA_AMORCE)
    if deja_lance(dossier):
        if not (dossier / AMORCE).exists():
            raise RuntimeError(f"{dossier} : point de reprise sans amorce ; le supprimer pour réamorcer le flux")
        amorce = Amorce.lire(dossier / AMORCE)
        if premier_lot_valide(dossier):
            return amorce, vide
        initial, coupure = profils(spark, reglage)
        if coupure != amorce.coupure:
            raise RuntimeError(f"{dossier} : gold.profils a changé avant la fin du premier lot ; supprimer le point de reprise")
        return amorce, initial
    initial, coupure = profils(spark, reglage)
    amorce = Amorce(uuid.uuid4().hex, coupure, muet_automatique() if muet is None else partitions(muet),
                    datetime.now(timezone.utc).isoformat())
    oublier_au_dela(spark, reglage, coupure)
    (dossier / POSITIONS).unlink(missing_ok=True)
    amorce.ecrire(dossier / AMORCE)
    print(f"score : amorçage {amorce.id} ({reglage}), coupure {en_cles(coupure)}, muet jusqu'à {en_cles(amorce.muet)}",
          flush=True)
    return amorce, initial


# --- Calculs du micro-lot ------------------------------------------------------------------------------------------------

def contexte_rh(spark: SparkSession) -> tuple[DataFrame, DataFrame]:
    return commun.lire(spark, "silver", "employes"), commun.lire(spark, "silver", "habilitations")


def entree(evenements: DataFrame, employes: DataFrame, habilitations: DataFrame) -> DataFrame:
    """Lignes de silver.activites -> colonnes etat.CONTEXTE. est_admin dépend de la fonction à la date de l'événement."""
    return commun.a_la_date(evenements, employes, habilitations).select(
        "employe_pseudo", "id_evenement", F.expr("unix_seconds(horodatage)").alias("ts"), "type_evenement", "poste",
        "relation_poste", "extension", "est_admin", "origine", "kafka_partition", "kafka_offset",
        F.expr("unix_millis(kafka_horodatage)").alias("recu_ms"))


def noter_lot(variables: DataFrame, en_service: service.EnService, employes: DataFrame, habilitations: DataFrame) -> DataFrame:
    """Sortie de l'état (etat.SCHEMA_SORTIE) -> mêmes lignes, plus horodatage, recu_le, statut_employe, usb_autorise, score.

    Le statut et les droits USB ne traversent pas l'état : on les reprend ici, à la date de l'événement. La variable
    est_admin, elle, vient du profil : c'est celle que le modèle a reçue.
    """
    evenements = (variables.withColumn("horodatage", F.timestamp_seconds("ts"))
                  .withColumn("recu_le", F.expr("timestamp_millis(recu_ms)"))
                  .withColumnRenamed("est_admin", "_est_admin"))
    contexte = (commun.a_la_date(evenements, employes, habilitations)
                .drop("est_admin", "fonction", "departement").withColumnRenamed("_est_admin", "est_admin"))
    return service.noter(contexte, en_service)


def recalculer(nouveaux: DataFrame, anciens: DataFrame, existantes: DataFrame, en_service: service.EnService,
               reglage: str, muet: dict[int, int]) -> DataFrame:
    """Alerte de chaque journée touchée par le lot, recalculée sur TOUS ses signaux, avec son état de publication.

    `nouveaux` : signaux du lot (signaux.signaux) ; `anciens` : gold.signaux_flux ; `existantes` : gold.alertes_flux.
    L'explication n'est pas gardée avec les signaux. Celle d'un ancien signal vient de son alerte s'il en est le
    déclencheur ; or seul le déclencheur sert à l'alerte : le résultat est le même que sur tout l'historique.
    Colonnes ajoutées aux colonnes de signaux.alertes : _type_declencheur, _poste_declencheur, l'état de publication
    actuel (gravite_publiee, action, recue_le, emise_le), _recue_le (arrivée du premier signal du lot dans Kafka) et
    _hors_muet (au moins un signal du lot au-delà des positions du démarrage muet).
    """
    colonnes = ["id_alerte", "employe_pseudo", "horodatage", "id_evenement", "motifs", "score", "explication", "origine",
                "type_evenement", "poste"]
    touchees = nouveaux.select("id_alerte").distinct()
    connues = existantes.select("id_alerte", F.col("id_evenement_declencheur").alias("_declencheur"),
                                F.col("explication").alias("_explication"))
    tous = (anciens.join(F.broadcast(touchees), "id_alerte", "left_semi")
            .join(nouveaux.select("id_evenement"), "id_evenement", "left_anti")  # lot rejoué : déjà dans la table
            .join(connues, "id_alerte", "left")
            .withColumn("explication", F.when(F.col("id_evenement") == F.col("_declencheur"), F.col("_explication")))
            .select(colonnes)
            .unionByName(nouveaux.select(colonnes)))
    declencheurs = tous.select(F.col("id_evenement").alias("id_evenement_declencheur"),
                               F.col("type_evenement").alias("_type_declencheur"),
                               F.col("poste").alias("_poste_declencheur")).dropDuplicates(["id_evenement_declencheur"])
    publication = existantes.select("id_alerte", "gravite_publiee", "action", "recue_le", "emise_le")
    du_lot = nouveaux.groupBy("id_alerte").agg(
        F.min("recu_le").alias("_recue_le"), F.max(au_dela(muet).cast("int")).cast("boolean").alias("_hors_muet"))
    return (signaux.alertes(tous, en_service, reglage)
            .join(declencheurs, "id_evenement_declencheur", "left")
            .join(publication, "id_alerte", "left")
            .join(du_lot, "id_alerte", "left"))


def publiees(existantes: DataFrame, alertes: list[dict]) -> dict[str, dict[str, list[int]]]:
    """Jours déjà publiés, par employé et par motif, sur la fenêtre utile au silence (regles.JOURS_SILENCE)."""
    employes = sorted({a["employe_pseudo"] for a in alertes})
    debut = min(a["numero_jour"] for a in alertes) - regles.JOURS_SILENCE
    numero = numero_jour("jour")
    lignes = (existantes.where(F.col("gravite_publiee").isNotNull() & F.col("employe_pseudo").isin(employes)
                               & (numero >= debut))
              .select("employe_pseudo", numero.alias("numero_jour"), F.explode("motifs").alias("motif"))
              .distinct().collect())
    sortie: dict[str, dict[str, list[int]]] = {}
    for ligne in lignes:
        sortie.setdefault(ligne["employe_pseudo"], {}).setdefault(ligne["motif"], []).append(ligne["numero_jour"])
    return sortie


def appliquer(calculees: DataFrame, decisions: DataFrame) -> DataFrame:
    """Nouvel état de publication : celui de la décision s'il y en a une, sinon l'état actuel de l'alerte."""
    decidee = F.col("_gravite_publiee").isNotNull()
    envoyee = F.coalesce(F.col("_envoye"), F.lit(False))
    return (calculees.join(F.broadcast(decisions), "id_alerte", "left")
            .withColumn("gravite_publiee", F.when(decidee, F.col("_gravite_publiee")).otherwise(F.col("gravite_publiee")))
            .withColumn("action", F.when(decidee, F.col("_action")).otherwise(F.col("action")))
            .withColumn("recue_le", F.when(envoyee, F.col("_recue_le")).when(decidee, F.lit(None))
                        .otherwise(F.col("recue_le")))
            .withColumn("emise_le", F.when(envoyee, F.expr("timestamp_millis(_emise_ms)")).when(decidee, F.lit(None))
                        .otherwise(F.col("emise_le")))
            .withColumn("calcule_le", F.current_timestamp()))


# --- Écritures --------------------------------------------------------------------------------------------------------

def _noter(spark: SparkSession, table: str, reglage: str) -> None:
    """Même suivi que commun.ecrire : une ligne de supervision.ecritures_tables par version écrite."""
    if not config.suivi_actif():
        return
    derniere = spark.sql(f"DESCRIBE HISTORY delta.`{commun.chemin('gold', table, reglage)}` LIMIT 1").first()
    lignes = int((derniere["operationMetrics"] or {}).get("numOutputRows", 0))
    commun.noter_ecriture("gold", table + commun.suffixe("gold", table, reglage), derniere["version"], lignes)


def ajouter_une_fois(df: DataFrame, table: str, reglage: str, application: str, id_lot: int) -> None:
    """Ajout idempotent : Delta ignore un second ajout avec la même application et le même numéro de lot."""
    destination = commun.creer(df.sparkSession, "gold", table, reglage)
    (commun.conformer(df, "gold", table).write.format("delta").mode("append")
     .option("txnAppId", application).option("txnVersion", int(id_lot)).save(destination))
    _noter(df.sparkSession, table, reglage)


def fusionner_alertes(source: DataFrame, reglage: str) -> None:
    """Insère les alertes nouvelles ; ne réécrit une alerte connue que si elle a changé : rejouer un lot ne touche à rien."""
    from delta.tables import DeltaTable

    spark = source.sparkSession
    cible = DeltaTable.forPath(spark, commun.creer(spark, "gold", "alertes_flux", reglage))
    source = commun.conformer(source, "gold", "alertes_flux")
    changee = " OR ".join(f"NOT (t.`{c}` <=> s.`{c}`)" for c in source.columns if c != "calcule_le")
    (cible.alias("t").merge(source.alias("s"), "t.id_alerte = s.id_alerte")
     .whenMatchedUpdateAll(condition=changee).whenNotMatchedInsertAll().execute())
    _noter(spark, "alertes_flux", reglage)


def ligne_modele() -> tuple:
    """(version, active_depuis) de la ligne en service du domaine « modele » dans supervision.versions_actives."""
    if not config.suivi_actif():
        return commun.version_active("modele"), None
    lignes = commun.executer("analytics", "SELECT version, active_depuis FROM supervision.versions_actives "
                                          "WHERE domaine = 'modele' ORDER BY active_depuis DESC LIMIT 1")
    if not lignes:
        raise RuntimeError("aucune version en service pour modele")
    return tuple(lignes[0])


# --- Micro-lot ---------------------------------------------------------------------------------------------------------

class Lot:
    """Traitement d'un micro-lot, appelé par Spark (foreachBatch) avec les variables des événements nouveaux."""

    def __init__(self, reglage: str, amorce: Amorce, topic: str, dossier: Path):
        self.reglage, self.amorce, self.topic, self.dossier = reglage, amorce, topic, dossier
        self.en_service: service.EnService | None = None
        self.ligne_demandee: tuple | None = None   # (version, active_depuis) de la ligne chargée
        self.producteur = None
        chemin = dossier / POSITIONS
        self.positions = partitions(json.loads(chemin.read_text(encoding="utf-8"))) if chemin.exists() else dict(amorce.coupure)

    def traiter(self, lot: DataFrame, id_lot: int) -> None:
        caches = [lot.persist()]  # sans cache, chaque action referait passer les événements dans l'état
        try:
            if lot.count():  # 0 : tout était avant la coupure, ou déjà vu
                self._noter_lot(lot, id_lot, caches)
            self._avancer(lot, id_lot)
        finally:
            for df in caches:
                df.unpersist()

    def _noter_lot(self, lot: DataFrame, id_lot: int, caches: list) -> None:
        spark, en_service = lot.sparkSession, self._modele()
        notees = noter_lot(lot, en_service, *contexte_rh(spark)).persist()
        caches.append(notees)
        scores = notees.select("id_evenement", "employe_pseudo", "horodatage", "score",
                               F.lit(en_service.version_modele).alias("version_modele"), "kafka_partition", "kafka_offset",
                               "recu_le", F.current_timestamp().alias("calcule_le"))
        ajouter_une_fois(scores, "scores_flux", self.reglage, self.amorce.id, id_lot)
        nouveaux = signaux.signaux(notees, en_service, self.reglage).persist()
        caches.append(nouveaux)
        if not nouveaux.count():
            return
        ajouter_une_fois(nouveaux.withColumn("calcule_le", F.current_timestamp()), "signaux_flux", self.reglage,
                         self.amorce.id, id_lot)
        self._alerter(nouveaux, en_service, caches)

    def _modele(self) -> service.EnService:
        """Modèle en service, relu à chaque lot : une promotion prend effet au lot suivant, sans redémarrer le flux.

        Une nouvelle ligne de supervision.versions_actives fait relire le modèle même si la version ne change pas : la
        règle simple gardée par une décision prend les seuils de la session décidée, comme la notation par lot.
        Pendant une bascule, le nouveau modèle peut attendre d'autres variables que ce flux, qui va être relancé avec le
        nouveau réglage : on garde alors l'ancien modèle, et on réessaie au lot suivant.
        """
        ligne = ligne_modele()
        version = ligne[0]
        if self.en_service is None or ligne != self.ligne_demandee:
            try:
                self.en_service, self.ligne_demandee = service.charger(self.reglage, version), ligne
                print(f"score : modèle {self.en_service.version_modele} en service ({self.reglage})", flush=True)
            except Exception as erreur:  # noqa: BLE001
                if self.en_service is None:
                    raise
                print(f"score : modèle {version} non chargé ({erreur}) ; {self.en_service.version_modele} reste",
                      flush=True)
        SUIVI["version_modele"] = self.en_service.version_modele
        return self.en_service

    def _alerter(self, nouveaux: DataFrame, en_service: service.EnService, caches: list) -> None:
        spark = nouveaux.sparkSession
        existantes = commun.lire(spark, "gold", "alertes_flux", self.reglage)
        anciens = commun.lire(spark, "gold", "signaux_flux", self.reglage)
        calculees = recalculer(nouveaux, anciens, existantes, en_service, self.reglage, self.amorce.muet).persist()
        caches.append(calculees)
        alertes = [ligne.asDict() for ligne in calculees.select(
            "id_alerte", "employe_pseudo", F.date_format("jour", "yyyy-MM-dd").alias("jour"),
            numero_jour("jour").alias("numero_jour"),
            F.date_format("premier_signal_le", FORMAT_METIER).alias("premier_signal_le"),
            F.date_format("dernier_signal_le", FORMAT_METIER).alias("dernier_signal_le"),
            "gravite", "motifs", "score_max", "seuil", "nb_signaux", "id_evenement_declencheur",
            F.col("_type_declencheur").alias("type_declencheur"), F.col("_poste_declencheur").alias("poste_declencheur"),
            "explication", "version_modele", "origine", F.date_format("_recue_le", FORMAT_REEL).alias("recue_le"),
            "gravite_publiee", F.coalesce("_hors_muet", F.lit(True)).alias("hors_muet")).collect()]
        decisions, messages = decider(alertes, publiees(existantes, alertes), self.reglage)
        self._publier(messages)  # avant d'écrire gravite_publiee : une panne entre les deux renvoie, sans rien perdre
        choix = spark.createDataFrame(
            [(i, d["gravite_publiee"], d["action"], d["emise_ms"], d["envoye"]) for i, d in decisions.items()],
            "id_alerte STRING, _gravite_publiee STRING, _action STRING, _emise_ms BIGINT, _envoye BOOLEAN")
        fusionner_alertes(appliquer(calculees, choix), self.reglage)

    def _publier(self, messages: list[dict]) -> None:
        """Envoie les messages et attend l'accusé de réception : une alerte n'est notée publiée qu'une fois livrée."""
        if not messages:
            return
        if self.producteur is None:
            from confluent_kafka import Producer

            self.producteur = Producer({"bootstrap.servers": config.kafka(), "enable.idempotence": True, "acks": "all",
                                        "linger.ms": 0, "client.id": "vigie-score"})
        erreurs = []
        for m in messages:
            self.producteur.produce(self.topic, key=m["employe_pseudo"].encode(),
                                    value=json.dumps(m, ensure_ascii=False).encode("utf-8"),
                                    on_delivery=lambda erreur, _message: erreur and erreurs.append(erreur))
            self.producteur.poll(0)
        restants = self.producteur.flush(30)
        if erreurs or restants:
            raise RuntimeError(f"alertes non livrées à Kafka : {restants} en attente, erreurs {erreurs[:3]}")
        print(f"score : {len(messages)} message(s) envoyé(s) dans {self.topic}", flush=True)

    def _avancer(self, lot: DataFrame, id_lot: int) -> None:
        """Positions Kafka atteintes : gardées sur disque pour la reprise, et lues par l'écouteur (supervision.lots_flux)."""
        avant = dict(self.positions)
        for ligne in lot.groupBy("kafka_partition").agg(F.max("kafka_offset").alias("fin")).collect():
            partition = int(ligne["kafka_partition"])
            self.positions[partition] = max(self.positions.get(partition, 0), int(ligne["fin"]) + 1)
        if self.positions != avant:
            ecrire_json(self.dossier / POSITIONS, en_cles(self.positions))
        retenir(SUIVI.setdefault("positions", {}), int(id_lot), en_cles(self.positions), LOTS_SUIVIS)


# --- Requête continue ---------------------------------------------------------------------------------------------------

def requete(spark: SparkSession, reglage: str = "v1", *, declencheur: dict | None = None, topic: str | None = None,
            max_fichiers: int | None = None, muet: dict[str, int] | None = None) -> StreamingQuery:
    """Démarre la requête « score ».

    `declencheur` : options de trigger (5 s par défaut ; {"availableNow": True} pour un rattrapage). `topic` : topic des
    alertes (TOPIC_ALERTES par défaut). `muet` : positions du démarrage muet, lues au premier démarrage seulement ; par
    défaut, celles du dernier lot de « score » noté dans supervision.lots_flux.
    """
    for couche, table, selon in (("silver", "activites", True), ("silver", "employes", False),
                                 ("silver", "habilitations", False), *(("gold", t, True) for t in TABLES)):
        commun.creer(spark, couche, table, reglage if selon else "v1")  # le flux peut partir avant les autres travaux
    dossier = Path(commun.point_reprise(NOM, reglage))
    amorce, initial = preparer(spark, reglage, dossier, muet)
    source = (spark.readStream.format("delta")
              .option("skipChangeCommits", "true")  # un effacement réécrit des fichiers de Silver : rien à noter
              .option("maxFilesPerTrigger", max_fichiers or MAX_FICHIERS)
              .load(commun.chemin("silver", "activites", reglage))
              .where(au_dela(amorce.coupure)))
    variables = etat.calculer_variables(entree(source, *contexte_rh(spark)), reglage, initial)
    lot = Lot(reglage, amorce, topic or TOPIC_ALERTES, dossier)
    return (variables.writeStream.queryName(NOM).outputMode("append").foreachBatch(lot.traiter)
            .option("checkpointLocation", str(dossier)).trigger(**(declencheur or DECLENCHEUR)).start())


def flux_actif(battement_max_s: int = 120) -> bool:
    """Le flux continu bat encore (supervision.flux_etat) : c'est lui qui tient le verrou et fait déjà le travail."""
    if not config.suivi_actif():
        return False
    lignes = commun.executer("analytics", "SELECT etat = 'actif' AND battement_le > now() - make_interval(secs => %s) "
                                          "FROM supervision.flux_etat WHERE flux = %s", (battement_max_s, NOM))
    return bool(lignes and lignes[0][0])


def main(argv=None) -> int:
    parseur = argparse.ArgumentParser(description="Rattrapage de la notation continue, sans le flux continu.")
    parseur.add_argument("--reglage", choices=("v1", "v2"), help="réglage des heures ouvrées (défaut : celui en service)")
    parseur.add_argument("--amorcer", action="store_true", help="oublier le point de reprise et repartir de gold.profils")
    options = parseur.parse_args(argv)
    reglage = commun.reglage_demande(options.reglage)
    spark = commun.session("score")
    try:
        with commun.verrou(Path(commun.point_reprise(NOM, reglage)).name):
            if options.amorcer:
                shutil.rmtree(commun.point_reprise(NOM, reglage), ignore_errors=True)
            en_cours = requete(spark, reglage, declencheur={"availableNow": True})
            en_cours.awaitTermination()
    except commun.Occupe:
        if flux_actif():
            print("score : le flux continu tient le point de reprise et il bat : il fait déjà ce rattrapage")
            return 0
        print("score : point de reprise tenu par un autre programme, et le flux continu ne bat plus")
        return 2
    except Exception as erreur:  # noqa: BLE001 - la requête a échoué : code 2 pour le lanceur
        print(f"score : rattrapage en échec ({erreur})")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
