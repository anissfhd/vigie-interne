"""Silver : activités déchiffrées, contrôlées et pseudonymisées ; historique RH ; référentiel des postes.

Trois requêtes, chacune avec son point de reprise :
- silver_rh : bronze.cdc_rh -> silver.employes et silver.habilitations, recalculées en entier à chaque lot ;
- silver_postes : bronze.postes -> silver.postes, dernière valeur de chaque poste ;
- silver_activites : bronze.activites (ou Kafka avec --depuis kafka) -> silver.activites et silver.quarantaine.

Chaque lot écrit dans cet ordre : la quarantaine, les tables Silver, puis une transaction PostgreSQL avec son bilan
(supervision.bilans_lots) et un contrôle par règle (supervision.controles_qualite). Un bilan présent prouve donc que le lot
est complet. foreachBatch peut rejouer un lot après une panne : chaque écriture est répétable (anti-jointure avant
l'ajout, remplacement complet, ON CONFLICT DO UPDATE des seuls comptes). Un seul programme écrit à la fois dans une table
(commun.verrou) : une anti-jointure suivie d'un ajout suffit, sans MERGE.

Bilan d'un lot : nb_lus = nb_valides + nb_quarantaine + nb_doublons + nb_effaces. Chaque ligne a un seul destin :
effacée (employé au registre d'effacement), quarantaine (défaut bloquant ou majeur), nouvelle (ajoutée), déjà écrite
(lot rejoué : comptée comme valide, pas réécrite) ou doublon (même identifiant, même contenu).

`python -m vigie.traitements.silver --reglage v1|v2 [--depuis bronze|kafka]` est le travail « silver » : les trois
requêtes en availableNow, dans l'ordre RH, postes, activités. Une requête sans donnée nouvelle écrit quand même un bilan
(id_lot = -1, nb_lus = 0) : la porte qualité distingue ainsi « rien de nouveau » de « Silver n'a pas tourné ». Si le flux
continu tient déjà une table (verrou pris, battement récent), le travail n'ouvre pas de requête : il attend, 600 s au
plus, que les bilans du flux couvrent ce que Bronze contenait au départ.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
import traceback
import uuid
from contextlib import closing

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

from vigie import config
from vigie.profil import REGLAGES
from vigie.traitements import bronze, commun, qualite

TOPIC_ACTIVITES = "activites.brutes"
TOPICS_RH = {"cdc.public.employes": "employes", "cdc.public.habilitations": "habilitations"}
REQUETES = ("silver_rh", "silver_postes", "silver_activites")
SOURCES = {"silver_rh": ("employes", "habilitations"), "silver_postes": ("postes",), "silver_activites": ("activites",)}
TABLES_BRONZE = {"silver_rh": "cdc_rh", "silver_postes": "postes", "silver_activites": "activites"}
DELAIS = {"silver_rh": "5 seconds", "silver_postes": "30 seconds", "silver_activites": "30 seconds"}
OCTETS_PAR_LOT = {"leger": "32m", "complet": "64m"}   # lecture de Bronze ; depuis Kafka : limite de bronze_activites
DESTINS_VALIDES = ("nouvelle", "deja_ecrite", "valide")
ATTENTE_FLUX_S = 600  # travail en lot pendant que le flux tourne : attente au plus, puis échec
PAS_ATTENTE_S = 5

FORMAT_HORODATAGE = "yyyy-MM-dd'T'HH:mm:ss"
FORMAT_PSEUDO = "^E[0-9a-f]{20}$"
DECHIFFRER = "try_aes_decrypt(valeur, _cle, 'GCM', 'DEFAULT', CAST(kafka_cle AS BINARY))"
# JSON lu tout en texte, puis converti avec try_cast : _illisible ne signale qu'un JSON cassé, jamais une erreur de type.
OPTIONS_JSON = {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_illisible"}
SCHEMA_ACTIVITE = (
    "version STRING, id_evenement STRING, journal STRING, type_evenement STRING, horodatage STRING, id_employe STRING, "
    "id_poste STRING, fichier STRUCT<extension: STRING, type_reel: STRING, extension_coherente: STRING, nb_mots: STRING>, "
    "origine STRING, _illisible STRING")
# Enveloppe de Debezium sans schéma ; date_effet en millisecondes (time.precision.mode=connect). Une suppression n'a pas
# de partie « after » : son identifiant se lit dans la clé du message.
ENVELOPPE_RH = (
    "op STRING, source STRUCT<lsn: BIGINT>, after STRUCT<id_employe: STRING, type_habilitation: STRING, fonction: STRING, "
    "unite_fonctionnelle: STRING, departement: STRING, statut: STRING, motif: STRING, date_effet: BIGINT>, _illisible STRING")
CLE_RH = "id_employe STRING, type_habilitation STRING"
SCHEMA_POSTE = "version STRING, id_poste STRING, type_poste STRING, id_employe_attribue STRING, date_effet STRING, _illisible STRING"

SQL_BILAN = """
INSERT INTO supervision.bilans_lots (id_requete, id_lot, source, reglage, nb_lus, nb_valides, nb_quarantaine, nb_doublons,
                                     nb_effaces, nb_tardifs, offsets_fin)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
ON CONFLICT (id_requete, id_lot, source) DO UPDATE SET
    reglage = EXCLUDED.reglage, nb_lus = EXCLUDED.nb_lus, nb_valides = EXCLUDED.nb_valides,
    nb_quarantaine = EXCLUDED.nb_quarantaine, nb_doublons = EXCLUDED.nb_doublons, nb_effaces = EXCLUDED.nb_effaces,
    nb_tardifs = EXCLUDED.nb_tardifs, offsets_fin = EXCLUDED.offsets_fin"""
SQL_CONTROLE = """
INSERT INTO supervision.controles_qualite (id_requete, id_lot, source, regle, criticite, nb_controles, nb_rejets)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (id_requete, id_lot, source, regle) DO UPDATE SET
    criticite = EXCLUDED.criticite, nb_controles = EXCLUDED.nb_controles, nb_rejets = EXCLUDED.nb_rejets"""
SQL_ATTEINTES = """
SELECT j.cle, max(j.valeur::bigint)
FROM supervision.bilans_lots b, jsonb_each_text(b.offsets_fin) AS j(cle, valeur)
WHERE b.source = ANY(%s) AND (b.source <> 'activites' OR b.reglage = %s)
GROUP BY j.cle"""


# --- Suivi dans PostgreSQL ----------------------------------------------------------------------------------------------

def enregistrer_lot(id_requete: str, id_lot: int, reglage: str, bilans: list[dict], controles: list[dict]) -> None:
    """Bilans et contrôles d'un lot dans une seule transaction. Rejouer le lot remplace les comptes, jamais id_verdict."""
    if not config.suivi_actif():
        return
    with closing(config.pg("analytics")) as connexion, connexion, connexion.cursor() as curseur:
        for b in bilans:
            curseur.execute(SQL_BILAN, (id_requete, id_lot, b["source"], reglage, b["nb_lus"], b["nb_valides"], b["nb_quarantaine"],
                                        b["nb_doublons"], b["nb_effaces"], b["nb_tardifs"], json.dumps(b["offsets_fin"], sort_keys=True)))
        for c in controles:
            curseur.execute(SQL_CONTROLE, (id_requete, id_lot, c["source"], c["regle"], c["criticite"], c["nb_controles"], c["nb_rejets"]))


def positions_atteintes(sources, reglage: str) -> dict[str, int]:
    """Plus grande position que les bilans de ces sources disent avoir traitée : {"topic|partition": position}."""
    return {cle: int(fin) for cle, fin in commun.executer("analytics", SQL_ATTEINTES, (list(sources), reglage))}


def bilan_vide(source: str) -> dict:
    return {"source": source, "nb_lus": 0, "nb_valides": 0, "nb_quarantaine": 0, "nb_doublons": 0, "nb_effaces": 0,
            "nb_tardifs": 0, "offsets_fin": {}}


def lire_id_requete(spark: SparkSession, point: str) -> str:
    """Identifiant de la requête, écrit par Spark dans <point de reprise>/metadata avant le premier lot et relu à chaque
    redémarrage : un lot rejoué garde donc la même clé (id_requete, id_lot) dans le suivi."""
    try:
        with open(os.path.join(point, "metadata"), encoding="utf-8") as fichier:
            return json.loads(fichier.readline())["id"]
    except OSError:  # point de reprise hors du disque local : lecture par Spark
        return json.loads(spark.read.text(point.rstrip("/") + "/metadata").first()[0])["id"]


class Traitement:
    """Fonction appelée par foreachBatch pour une requête : garde le réglage, le point de reprise et le nombre de lots."""

    def __init__(self, nom: str, reglage: str, point: str):
        self.nom, self.reglage, self.point = nom, reglage, point
        self.lots = 0
        self._id_requete = None

    def id_requete(self, spark: SparkSession) -> str:
        if self._id_requete is None:
            self._id_requete = lire_id_requete(spark, self.point)
        return self._id_requete

    def __call__(self, lot: DataFrame, id_lot: int) -> None:
        TRAITEMENTS[self.nom](lot.sparkSession, lot, int(id_lot), self)
        self.lots += 1


# --- Outils communs aux trois requêtes ----------------------------------------------------------------------------------

def compter(classe: DataFrame, sources) -> tuple[dict, list[dict]]:
    """Comptes du bilan et des règles de chaque source, en une seule agrégation (une ligne rapatriée)."""
    destin = F.col("_destin")
    colonnes = []
    for s in sources:
        dans = F.col("_source") == s
        colonnes += [
            F.count_if(dans).alias(f"{s}__nb_lus"),
            F.count_if(dans & destin.isin(*DESTINS_VALIDES)).alias(f"{s}__nb_valides"),
            F.count_if(dans & (destin == "quarantaine")).alias(f"{s}__nb_quarantaine"),
            F.count_if(dans & (destin == "doublon")).alias(f"{s}__nb_doublons"),
            F.count_if(dans & (destin == "efface")).alias(f"{s}__nb_effaces"),
            F.count_if(dans & (destin == "nouvelle")).alias(f"{s}__nb_nouvelles"),
        ]
    tardif = qualite.drapeau(qualite.regle("activites", "evenement_tardif"), "d")
    if "activites" in sources:
        colonnes.append(F.count_if(F.col(tardif)).alias("activites__nb_tardifs"))
    ligne = classe.agg(*colonnes, *qualite.comptes(sources)).first()
    bilans = {}
    for s in sources:
        bilans[s] = {"source": s, "nb_tardifs": int(ligne["activites__nb_tardifs"]) if s == "activites" else 0}
        for nom in ("nb_lus", "nb_valides", "nb_quarantaine", "nb_doublons", "nb_effaces", "nb_nouvelles"):
            bilans[s][nom] = int(ligne[f"{s}__{nom}"])
    return bilans, [c for s in sources for c in qualite.controles(ligne, s)]


def offsets_par_source(classe: DataFrame, source_du_topic) -> dict[str, dict]:
    """Prochaine position Kafka à lire après ce lot, par source : {"topic|partition": position}."""
    rangees: dict[str, dict] = {}
    for cle, fin in commun.positions(classe).items():
        rangees.setdefault(source_du_topic(cle.rsplit("|", 1)[0]), {})[cle] = fin
    return rangees


def ajouter_quarantaine(spark: SparkSession, rejets: DataFrame, reglage: str) -> None:
    """Ajoute les lignes rejetées absentes de la quarantaine : un lot rejoué n'y ajoute rien."""
    commun.creer(spark, "silver", "quarantaine", reglage)
    deja = commun.lire(spark, "silver", "quarantaine", reglage).select("source", "topic", "kafka_partition", "kafka_offset")
    nouvelles = rejets.join(deja, ["source", "topic", "kafka_partition", "kafka_offset"], "left_anti")
    if not nouvelles.isEmpty():
        commun.ecrire(nouvelles, "silver", "quarantaine", reglage, mode="append")


def lignes_quarantaine(classe: DataFrame, id_lot: int, employe, id_evenement, journal, valeurs) -> DataFrame:
    """Lignes de silver.quarantaine. Jamais d'identifiant d'employé ou de poste en clair : le message d'origine reste dans
    Bronze, retrouvable par ses coordonnées Kafka."""
    return (classe.where(F.col("_destin") == "quarantaine").select(
        F.col("_source").alias("source"), "topic", "kafka_partition", "kafka_offset", employe.alias("employe_pseudo"),
        id_evenement.alias("id_evenement"), journal.alias("journal"), F.col("_motifs").alias("motifs"),
        valeurs.alias("valeurs_fautives"), F.lit(id_lot).cast("long").alias("id_lot"), F.current_timestamp().alias("rejete_le"))
        .withColumn("jour_rejet", F.to_date("rejete_le")))


def valeurs_fautives(lisible, colonnes: dict):
    """Carte des valeurs non nulles utiles pour comprendre un rejet ; NULL quand le message n'a pas pu être lu."""
    carte = F.create_map(*[valeur for nom, colonne in colonnes.items() for valeur in (F.lit(nom), colonne.cast("string"))])
    return F.when(lisible, F.map_filter(carte, lambda cle, valeur: valeur.isNotNull()))


def sans_texte() -> F.Column:
    return F.lit(None).cast("string")


# --- Activités ----------------------------------------------------------------------------------------------------------

def preparer_activites(lot: DataFrame, coffre: DataFrame, effaces: DataFrame, postes: DataFrame, employes: DataFrame,
                       reglage: str) -> DataFrame:
    """Étape 1 : clé du coffre, déchiffrement, lecture du JSON, colonnes de silver.activites et règles sur le message seul.

    Les colonnes en clair (clé, message déchiffré, identifiants d'employé et de poste) sont retirées à la fin.
    """
    heures = REGLAGES[reglage]
    cles = coffre.select(F.col("employe_pseudo").alias("_pseudo_coffre"), F.col("id_employe").alias("_id_coffre"),
                         F.col("cle").alias("_cle"))
    retires = effaces.select(F.col("employe_pseudo").alias("_pseudo_efface")).distinct()
    df = (lot.select("topic", "kafka_partition", "kafka_offset", "kafka_cle", "valeur", "kafka_horodatage")
          .join(F.broadcast(cles), F.col("kafka_cle") == F.col("_pseudo_coffre"), "left")
          .join(F.broadcast(retires), F.col("kafka_cle") == F.col("_pseudo_efface"), "left")
          .withColumn("_efface", F.col("_pseudo_efface").isNotNull()))
    df = (df.withColumn("_charge", F.when(F.col("_cle").isNotNull() & ~F.col("_efface"), F.expr(DECHIFFRER)))
          .withColumn("_m", F.from_json(F.col("_charge").cast("string"), SCHEMA_ACTIVITE, OPTIONS_JSON))
          .withColumn("_illisible", F.col("_m._illisible"))
          .withColumn("_horodatage", F.try_to_timestamp(F.col("_m.horodatage"), F.lit(FORMAT_HORODATAGE))))
    df = df.withColumns({
        "id_evenement": F.col("_m.id_evenement"), "journal": F.col("_m.journal"), "type_evenement": F.col("_m.type_evenement"),
        "horodatage": F.col("_horodatage"), "employe_pseudo": F.col("kafka_cle"), "_id_poste": F.col("_m.id_poste"),
        "extension": F.col("_m.fichier.extension"), "type_reel": F.col("_m.fichier.type_reel"),
        "extension_coherente": F.expr("try_cast(_m.fichier.extension_coherente AS BOOLEAN)"),
        "nb_mots": F.expr("try_cast(_m.fichier.nb_mots AS INT)"), "origine": F.col("_m.origine"),
    })
    h = F.col("horodatage")
    df = df.withColumns({"mois": F.date_format(h, "yyyy-MM"), "jour": F.to_date(h), "heure": F.hour(h),
                         "jour_semaine": F.expr("weekday(horodatage) + 1")})  # 1 = lundi, comme isoweekday
    df = df.withColumn("hors_horaires", (F.col("jour_semaine") > 5) | (F.col("heure") < heures["debut"]) | (F.col("heure") >= heures["fin"]))
    df = commun.avec_pseudo_poste(df, "_id_poste", "poste")
    # Toujours sur le poste pseudonymisé : sur id_poste, 10 000 essais suffiraient pour le retrouver.
    df = df.withColumn("empreinte", F.sha2(F.concat_ws(
        "|", F.col("journal"), F.col("type_evenement"), F.date_format(h, "yyyyMMddHHmmss"), F.col("employe_pseudo"),
        F.col("poste"), F.col("extension"), F.col("type_reel"), F.col("nb_mots").cast("string")), 256))

    p = postes.select(F.col("poste").alias("_p_poste"), F.col("type_poste").alias("_p_type"),
                      F.col("titulaire_pseudo").alias("_p_titulaire"), F.col("date_effet").alias("_p_date"))
    v = employes.select(F.col("employe_pseudo").alias("_v_pseudo"), F.col("valide_du").alias("_v_du"), F.col("valide_au").alias("_v_au"))
    debut = postes.agg(F.min("date_effet").alias("_debut_postes"))
    df = (df.join(F.broadcast(p), F.col("poste") == F.col("_p_poste"), "left")
          .join(F.broadcast(v), (F.col("employe_pseudo") == F.col("_v_pseudo")) & (h >= F.col("_v_du")) & (h < F.col("_v_au")), "left")
          .crossJoin(F.broadcast(debut)))
    # <=> : après un effacement, le titulaire vaut NULL et le poste devient celui d'autrui.
    relation = (F.when(F.col("_p_poste").isNull() | (h < F.col("_p_date")), F.lit("inconnu"))
                .when(F.col("_p_type") == "partage", F.lit("partage"))
                .when(F.col("_p_titulaire").eqNullSafe(F.col("employe_pseudo")), F.lit("personnel"))
                .otherwise(F.lit("autrui")))
    df = df.withColumn("relation_poste", relation).withColumn("_historique", F.col("_v_pseudo").isNotNull())

    df = qualite.evaluer(df, "activites", "message", ~F.col("_efface"))
    df = df.withColumn("_motifs", qualite.en_defaut(("activites",), ("bloquante", "majeure"), ("message",)))
    df = df.withColumn("_candidat", ~F.col("_efface") & (F.size("_motifs") == 0))
    lisible = F.col("_m").isNotNull() & F.col("_illisible").isNull()
    df = df.withColumns({
        "_q_valeurs": valeurs_fautives(lisible, {n: F.col(f"_m.{n}") for n in ("version", "journal", "type_evenement", "horodatage")}),
        "_q_id": F.when(lisible, F.col("id_evenement")), "_q_journal": F.when(lisible, F.col("journal")),
    })
    return df.drop("valeur", "_cle", "_charge", "_m", "_illisible", "_id_coffre", "_pseudo_coffre", "_pseudo_efface", "_horodatage",
                   "_id_poste", "_p_poste", "_p_type", "_p_titulaire", "_p_date", "_v_pseudo", "_v_du", "_v_au")


def classer_activites(etape1: DataFrame, table: DataFrame) -> DataFrame:
    """Étape 2 : destin de chaque ligne. Référence d'un identifiant : sa ligne dans Silver, sinon la première ligne valide
    du lot dans l'ordre (partition, position). Même position que la référence : lot rejoué, ligne déjà écrite."""
    position = F.struct("kafka_partition", "kafka_offset", "empreinte")
    candidats = etape1.where(F.col("_candidat"))
    ids = candidats.select("id_evenement").distinct()
    refs = (table.select("id_evenement", "kafka_partition", "kafka_offset", "empreinte")
            .join(F.broadcast(ids), "id_evenement", "left_semi")
            .groupBy("id_evenement").agg(F.min(position).alias("_ref")))
    premiers = candidats.groupBy("id_evenement").agg(F.min(position).alias("_premier"))
    df = (etape1.join(refs, "id_evenement", "left").join(premiers, "id_evenement", "left")
          .withColumn("_reference", F.coalesce(F.col("_ref"), F.col("_premier"))))
    meme = (F.col("_reference.kafka_partition") == F.col("kafka_partition")) & (F.col("_reference.kafka_offset") == F.col("kafka_offset"))
    df = (df.withColumn("_meme_position", F.coalesce(meme, F.lit(False)))
          .withColumn("_conflit", F.col("_candidat") & ~F.col("_meme_position")
                      & F.coalesce(F.col("_reference.empreinte") != F.col("empreinte"), F.lit(False))))
    df = qualite.evaluer(df, "activites", "reference", ~F.col("_efface"))
    destin = (F.when(F.col("_efface"), F.lit("efface"))
              .when(~F.col("_candidat") | F.col("_conflit"), F.lit("quarantaine"))
              .when(F.col("_meme_position"), F.when(F.col("_ref").isNull(), F.lit("nouvelle")).otherwise(F.lit("deja_ecrite")))
              .otherwise(F.lit("doublon")))
    return (df.withColumn("_destin", destin)
            .withColumn("_motifs", qualite.en_defaut(("activites",), ("bloquante", "majeure"), ("message", "reference"))))


def avec_retard(df: DataFrame, table: DataFrame, etape1: DataFrame) -> DataFrame:
    """retard_s = horloge - horodatage, en secondes métier, au moins 0. L'horloge d'une partition Kafka est la plus grande
    date des lignes valides placées avant, dans Silver puis dans le lot. Une date rejetée (2099) ne l'avance jamais.

    Les lignes de Silver lues ici sont celles des positions antérieures au lot : un lot rejoué calcule le même retard.
    """
    inseree = F.col("_destin").isin("nouvelle", "deja_ecrite")
    debuts = etape1.groupBy("kafka_partition").agg(F.min("kafka_offset").alias("_debut"))
    avant = (table.select("kafka_partition", "kafka_offset", "horodatage").join(F.broadcast(debuts), "kafka_partition")
             .where(F.col("kafka_offset") < F.col("_debut"))
             .groupBy("kafka_partition").agg(F.max("horodatage").alias("_horloge_avant")))
    precedentes = Window.partitionBy("kafka_partition").orderBy("kafka_offset").rowsBetween(Window.unboundedPreceding, -1)
    horloge = F.greatest(F.col("_horloge_avant"), F.max(F.when(inseree, F.col("horodatage"))).over(precedentes))
    retard = F.coalesce(F.expr("unix_seconds(_horloge) - unix_seconds(horodatage)"), F.lit(0).cast("long"))
    return (df.join(F.broadcast(avant), "kafka_partition", "left")
            .withColumn("_horloge", horloge)
            .withColumn("retard_s", F.when(inseree, F.greatest(retard, F.lit(0).cast("long"))).otherwise(F.lit(0)).cast("long")))


def classer_lot_activites(spark: SparkSession, lot: DataFrame, reglage: str) -> DataFrame:
    """Les trois étapes, chacune matérialisée : le lot n'est déchiffré qu'une fois, et le classement ne change plus une fois
    les écritures commencées (il lit silver.activites, que ce même lot complète)."""
    for table in ("postes", "employes"):
        commun.creer(spark, "silver", table)
    commun.creer(spark, "silver", "activites", reglage)
    etape1 = preparer_activites(lot, commun.coffre(spark), commun.effaces(spark), commun.lire(spark, "silver", "postes"),
                                commun.lire(spark, "silver", "employes"), reglage).localCheckpoint(eager=True)
    table = commun.lire(spark, "silver", "activites", reglage)
    df = avec_retard(classer_activites(etape1, table), table, etape1)
    df = qualite.evaluer(df, "activites", "nouvelle", ~F.col("_efface"))
    df = (df.withColumn("avertissements", F.array_sort(qualite.en_defaut(("activites",), ("mineure",), ("nouvelle",))))
          .withColumn("_source", F.lit("activites")))
    return df.localCheckpoint(eager=True)


def traiter_activites(spark: SparkSession, lot: DataFrame, id_lot: int, t: Traitement) -> None:
    classe = classer_lot_activites(spark, lot, t.reglage)
    bilans, controles = compter(classe, ("activites",))
    bilans["activites"]["offsets_fin"] = offsets_par_source(classe, lambda topic: "activites").get("activites", {})
    employe = F.when(F.col("kafka_cle").rlike(FORMAT_PSEUDO), F.col("kafka_cle"))
    ajouter_quarantaine(spark, lignes_quarantaine(classe, id_lot, employe, F.col("_q_id"), F.col("_q_journal"), F.col("_q_valeurs")),
                        t.reglage)
    if bilans["activites"]["nb_nouvelles"]:
        nouvelles = (classe.where(F.col("_destin") == "nouvelle")
                     .withColumn("id_lot", F.lit(id_lot).cast("long")).withColumn("traite_le", F.current_timestamp()))
        commun.ecrire(nouvelles, "silver", "activites", t.reglage, mode="append")
    enregistrer_lot(t.id_requete(spark), id_lot, t.reglage, list(bilans.values()), controles)


# --- Historique RH ------------------------------------------------------------------------------------------------------

def source_rh() -> F.Column:
    colonne = None
    for topic, source in TOPICS_RH.items():
        colonne = (F.when if colonne is None else colonne.when)(F.col("topic") == topic, F.lit(source))
    return colonne


def classer_rh(base: DataFrame, coffre: DataFrame) -> DataFrame:
    """Lit chaque message de Debezium et lui donne un destin. Un employé qui a reçu une suppression (op = d) a été effacé :
    toutes ses lignes, et celles de ses habilitations, sont ignorées (sa clé a quitté le coffre)."""
    df = (base.withColumn("_source", source_rh()).where(F.col("_source").isNotNull())
          .withColumn("_v", F.from_json(F.col("valeur").cast("string"), ENVELOPPE_RH, OPTIONS_JSON))
          .withColumn("_k", F.from_json(F.col("kafka_cle"), CLE_RH)))
    df = df.withColumns({
        "op": F.col("_v.op"), "_illisible": F.col("_v._illisible"), "_lsn": F.col("_v.source.lsn"),
        "_id": F.coalesce(F.col("_v.after.id_employe"), F.col("_k.id_employe")),
        "type_habilitation": F.coalesce(F.col("_v.after.type_habilitation"), F.col("_k.type_habilitation")),
        "fonction": F.col("_v.after.fonction"), "departement": F.col("_v.after.departement"),
        "unite_fonctionnelle": F.col("_v.after.unite_fonctionnelle"), "statut": F.col("_v.after.statut"),
        "motif": F.col("_v.after.motif"), "date_effet": F.expr("timestamp_millis(_v.after.date_effet)"),
    })
    retires = (df.where((F.col("_source") == "employes") & (F.col("op") == "d") & F.col("_id").isNotNull())
               .select(F.col("_id").alias("_id_retire")).distinct())
    cles = coffre.select(F.col("id_employe").alias("_id_coffre"), F.col("employe_pseudo").alias("_pseudo"))
    df = (df.join(F.broadcast(retires), F.col("_id") == F.col("_id_retire"), "left")
          .withColumn("_efface", F.col("_id_retire").isNotNull())
          .join(F.broadcast(cles), F.col("_id") == F.col("_id_coffre"), "left"))
    # Debezium peut livrer deux fois le même changement après une panne : même opération, même LSN.
    meme_changement = Window.partitionBy("topic", "kafka_cle", "op", "_lsn").orderBy("kafka_partition", "kafka_offset")
    avant = (Window.partitionBy("_source", "_id", "type_habilitation").orderBy("_lsn", "kafka_offset")
             .rowsBetween(Window.unboundedPreceding, -1))
    modifie = F.col("op").isin("r", "c", "u")
    df = (df.withColumn("_doublon", F.col("_lsn").isNotNull() & (F.row_number().over(meme_changement) > 1))
          .withColumn("_date_max_avant", F.max(F.when(modifie & ~F.col("_efface"), F.col("date_effet"))).over(avant)))
    for source in TOPICS_RH.values():
        df = qualite.evaluer(df, source, None, (F.col("_source") == source) & ~F.col("_efface"))
    df = df.withColumn("_motifs", qualite.en_defaut(tuple(TOPICS_RH.values()), ("bloquante", "majeure")))
    destin = (F.when(F.col("_efface"), F.lit("efface")).when(F.size("_motifs") > 0, F.lit("quarantaine"))
              .when(F.col("_doublon"), F.lit("doublon")).otherwise(F.lit("valide")))
    lisible = F.col("_v").isNotNull() & F.col("_illisible").isNull()
    valeurs = {n: F.col(n) for n in ("op", "statut", "type_habilitation", "motif", "date_effet")}
    return (df.withColumn("_destin", destin).withColumn("_q_valeurs", valeurs_fautives(lisible, valeurs))
            .drop("_v", "_k", "_id_retire", "_id_coffre"))


def versions(valides: DataFrame, cle: list[str], contenu: list[str]) -> DataFrame:
    """Versions successives valide_du <= t < valide_au, recalculées depuis tous les changements.

    valide_du = plus grande date d'effet reçue jusque-là, dans l'ordre (LSN, position) : une date qui recule est ramenée
    à la dernière date connue. À date égale, le dernier changement gagne. Un contenu identique au précédent (photo
    refaite, message livré deux fois) ne crée pas de version. Trier par LSN, jamais par ts_ms, qui est une date réelle.
    """
    ordre = Window.partitionBy(*cle).orderBy("_lsn", "kafka_offset").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    derniere = Window.partitionBy(*cle, "valide_du").orderBy(F.col("_lsn").desc(), F.col("kafka_offset").desc())
    suite = Window.partitionBy(*cle).orderBy("valide_du")
    fin = F.lit(commun.FIN_DES_TEMPS).cast("timestamp")
    df = (valides.withColumn("valide_du", F.max("date_effet").over(ordre))
          .withColumn("_rang", F.row_number().over(derniere)).where(F.col("_rang") == 1)
          .withColumn("_empreinte", F.sha2(F.to_json(F.struct(*contenu)), 256))
          .withColumn("_precedente", F.lag("_empreinte").over(suite))
          .where(F.col("_precedente").isNull() | (F.col("_precedente") != F.col("_empreinte"))))
    return (df.withColumn("valide_au", F.coalesce(F.lead("valide_du").over(suite), fin))
            .withColumn("est_courant", F.col("valide_au") == fin)
            .withColumn("employe_pseudo", F.col("_pseudo")))


def traiter_rh(spark: SparkSession, lot: DataFrame, id_lot: int, t: Traitement) -> None:
    """Tables petites (quelques milliers de lignes) : tout est recalculé depuis bronze.cdc_rh à chaque lot. Simple,
    déterministe, et un message arrivé en retard est rangé à sa place. Le bilan, lui, ne compte que les lignes du lot."""
    tout = commun.lire(spark, "bronze", "cdc_rh")
    base = tout.unionByName(lot.select(*tout.columns)).dropDuplicates(["topic", "kafka_partition", "kafka_offset"])
    classe = classer_rh(base, commun.coffre(spark)).localCheckpoint(eager=True)
    du_lot = classe.join(lot.select("topic", "kafka_partition", "kafka_offset"), ["topic", "kafka_partition", "kafka_offset"],
                         "left_semi").localCheckpoint(eager=True)
    sources = tuple(TOPICS_RH.values())
    bilans, controles = compter(du_lot, sources)
    fins = offsets_par_source(du_lot, lambda topic: TOPICS_RH.get(topic))
    for source in sources:
        bilans[source]["offsets_fin"] = fins.get(source, {})
    ajouter_quarantaine(spark, lignes_quarantaine(du_lot, id_lot, F.col("_pseudo"), sans_texte(), sans_texte(), F.col("_q_valeurs")),
                        t.reglage)
    valides = classe.where((F.col("_destin") == "valide") & F.col("op").isin("r", "c", "u"))
    commun.ecrire(versions(valides.where(F.col("_source") == "employes"), ["_pseudo"],
                           ["fonction", "departement", "unite_fonctionnelle", "statut"]), "silver", "employes")
    commun.ecrire(versions(valides.where(F.col("_source") == "habilitations"), ["_pseudo", "type_habilitation"],
                           ["statut", "motif"]), "silver", "habilitations")
    enregistrer_lot(t.id_requete(spark), id_lot, t.reglage, list(bilans.values()), controles)


# --- Postes -------------------------------------------------------------------------------------------------------------

def classer_postes(base: DataFrame) -> DataFrame:
    df = (base.withColumn("_source", F.lit("postes"))
          .withColumn("_p", F.from_json(F.col("valeur").cast("string"), SCHEMA_POSTE, OPTIONS_JSON))
          .withColumn("_illisible", F.col("_p._illisible"))
          .withColumn("_date_effet", F.try_to_timestamp(F.col("_p.date_effet"), F.lit(FORMAT_HORODATAGE))))
    df = qualite.evaluer(df, "postes")
    df = df.withColumn("_motifs", qualite.en_defaut(("postes",), ("bloquante", "majeure")))
    lisible = F.col("_p").isNotNull() & F.col("_illisible").isNull()
    valeurs = {n: F.col(f"_p.{n}") for n in ("version", "type_poste", "date_effet")}
    return (df.withColumn("_destin", F.when(F.size("_motifs") > 0, F.lit("quarantaine")).otherwise(F.lit("valide")))
            .withColumns({"_q_valeurs": valeurs_fautives(lisible, valeurs), "_id_poste": F.col("_p.id_poste"),
                          "type_poste": F.col("_p.type_poste"), "_titulaire": F.col("_p.id_employe_attribue")})
            .drop("_p", "_illisible"))


def traiter_postes(spark: SparkSession, lot: DataFrame, id_lot: int, t: Traitement) -> None:
    """Topic compacté : seule compte la dernière valeur valide de chaque poste ; une marque de suppression le retire."""
    tout = commun.lire(spark, "bronze", "postes")
    base = tout.unionByName(lot.select(*tout.columns)).dropDuplicates(["topic", "kafka_partition", "kafka_offset"])
    classe = classer_postes(base).localCheckpoint(eager=True)
    du_lot = classe.join(lot.select("topic", "kafka_partition", "kafka_offset"), ["topic", "kafka_partition", "kafka_offset"],
                         "left_semi").localCheckpoint(eager=True)
    bilans, controles = compter(du_lot, ("postes",))
    bilans["postes"]["offsets_fin"] = offsets_par_source(du_lot, lambda topic: "postes").get("postes", {})
    ajouter_quarantaine(spark, lignes_quarantaine(du_lot, id_lot, sans_texte(), sans_texte(), sans_texte(), F.col("_q_valeurs")),
                        t.reglage)
    derniere = Window.partitionBy("kafka_cle").orderBy(F.col("kafka_partition").desc(), F.col("kafka_offset").desc())
    actuels = (classe.where(F.col("_destin") == "valide").withColumn("_rang", F.row_number().over(derniere))
               .where((F.col("_rang") == 1) & F.col("valeur").isNotNull()))
    titulaires = commun.coffre(spark).select(F.col("id_employe").alias("_id_coffre"), F.col("employe_pseudo").alias("titulaire_pseudo"))
    postes = (commun.avec_pseudo_poste(actuels, "_id_poste", "poste")
              .join(F.broadcast(titulaires), F.col("_titulaire") == F.col("_id_coffre"), "left")
              .withColumn("date_effet", F.col("_date_effet")).withColumn("traite_le", F.current_timestamp()))
    commun.ecrire(postes, "silver", "postes")
    enregistrer_lot(t.id_requete(spark), id_lot, t.reglage, list(bilans.values()), controles)


TRAITEMENTS = {"silver_rh": traiter_rh, "silver_postes": traiter_postes, "silver_activites": traiter_activites}


# --- Requêtes ------------------------------------------------------------------------------------------------------------

def nom_verrou(nom: str, reglage: str) -> str:
    """Le verrou protège la table écrite : celle des activités dépend du réglage, celles du RH et des postes non."""
    return nom + ("" if nom != "silver_activites" or reglage == "v1" else f"_{reglage}")


def point_de_reprise(nom: str, reglage: str, depuis: str) -> str:
    if nom != "silver_activites":
        return commun.point_reprise(nom)
    return commun.point_reprise(nom + ("_kafka" if depuis == "kafka" else ""), reglage)


def lire_source(spark: SparkSession, nom: str, depuis: str) -> DataFrame:
    """Bronze en flux Delta ; skipChangeCommits : les suppressions de l'effacement ne cassent pas la lecture."""
    if nom == "silver_activites" and depuis == "kafka":
        return bronze.lire_kafka(spark, [TOPIC_ACTIVITES], bronze.limite("bronze_activites"))
    table = TABLES_BRONZE[nom]
    commun.creer(spark, "bronze", table)
    lecteur = spark.readStream.format("delta").option("skipChangeCommits", "true")
    if nom == "silver_activites":
        lecteur = lecteur.option("maxBytesPerTrigger", OCTETS_PAR_LOT.get(config.mode(), OCTETS_PAR_LOT["leger"]))
    return lecteur.load(commun.chemin("bronze", table))


def demarrer(spark: SparkSession, nom: str, reglage: str, depuis: str, declencheur: dict,
             traitement: Traitement | None = None) -> StreamingQuery:
    point = point_de_reprise(nom, reglage, depuis)
    traitement = traitement or Traitement(nom, reglage, point)
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", nom)  # un groupe FAIR par requête
    return (lire_source(spark, nom, depuis).writeStream.queryName(nom_verrou(nom, reglage))
            .option("checkpointLocation", point).trigger(**declencheur).foreachBatch(traitement).start())


def requetes(spark: SparkSession, reglage: str = "v1") -> list[StreamingQuery]:
    """Les trois requêtes continues, depuis Bronze. L'appelant (le flux) tient commun.verrou(nom_verrou(nom, reglage))
    pendant toute leur vie : un verrou pris ici serait pris une seconde fois par lui, sur une autre connexion, et refusé."""
    if reglage not in REGLAGES:
        raise ValueError(f"réglage inconnu : {reglage}")
    return [demarrer(spark, nom, reglage, "bronze", {"processingTime": DELAIS[nom]}) for nom in REQUETES]


def attendre_le_flux(spark: SparkSession, nom: str, reglage: str) -> bool:
    """La requête continue tient la table : attendre qu'elle ait traité tout ce que Bronze contient au départ, d'après
    ses bilans. Faux après ATTENTE_FLUX_S secondes. Aucune requête n'est ouverte : un seul écrivain par point de reprise."""
    table = TABLES_BRONZE[nom]
    commun.creer(spark, "bronze", table)
    cibles = commun.positions(commun.lire(spark, "bronze", table))
    limite = time.monotonic() + ATTENTE_FLUX_S
    while True:
        atteintes = positions_atteintes(SOURCES[nom], reglage)
        if all(atteintes.get(cle, 0) >= fin for cle, fin in cibles.items()):
            return True
        if time.monotonic() >= limite:
            return False
        time.sleep(PAS_ATTENTE_S)


def executer_en_lot(spark: SparkSession, nom: str, reglage: str, depuis: str) -> bool:
    """Une requête en availableNow, sous verrou. Si le flux continu tient déjà la table, attend qu'il ait rattrapé
    Bronze. Faux si un autre programme écrit la même table, ou si le flux n'a pas rattrapé Bronze à temps."""
    verrou = nom_verrou(nom, reglage)
    try:
        with commun.verrou(verrou):
            traitement = Traitement(nom, reglage, point_de_reprise(nom, reglage, depuis))
            requete = demarrer(spark, nom, reglage, depuis, {"availableNow": True}, traitement)
            requete.awaitTermination()
            if traitement.lots == 0:  # rien de nouveau : un bilan vide le dit à la porte qualité
                enregistrer_lot(str(requete.runId), -1, reglage, [bilan_vide(s) for s in SOURCES[nom]], [])
            print(f"{nom} : {traitement.lots} lot(s) traité(s)")
            return True
    except commun.Occupe:
        if depuis == "bronze" and bronze.flux_actif(nom):
            if not attendre_le_flux(spark, nom, reglage):
                print(f"{nom} : le flux continu n'a pas rattrapé Bronze en {ATTENTE_FLUX_S} s", file=sys.stderr)
                return False
            # Le passage est noté comme un passage sans donnée nouvelle : les lots du flux portent les données.
            enregistrer_lot(f"{nom}-flux-{uuid.uuid4().hex}", -1, reglage, [bilan_vide(s) for s in SOURCES[nom]], [])
            print(f"{nom} : la requête continue tient cette table et a rattrapé Bronze ; aucune requête ouverte ici")
            return True
        print(f"{nom} : verrou {verrou} déjà pris par un autre programme, traitement abandonné", file=sys.stderr)
        return False


def mesurer(spark: SparkSession, reglage: str) -> dict:
    """Mesures du rapport : contenu des tables Silver après le travail."""
    activites = commun.lire(spark, "silver", "activites", reglage)
    ligne = activites.agg(F.count(F.lit(1)).alias("n"), F.countDistinct("employe_pseudo").alias("employes"),
                          F.count_if(F.col("hors_horaires")).alias("hors_horaires")).first()
    prefixe = f"silver_{reglage}"
    mesures = {
        f"{prefixe}_nb_lignes": int(ligne["n"]), f"{prefixe}_nb_employes": int(ligne["employes"]),
        f"{prefixe}_nb_hors_horaires": int(ligne["hors_horaires"]),
        f"{prefixe}_part_hors_horaires": {"valeur": ligne["hors_horaires"] / ligne["n"] if ligne["n"] else 0.0,
                                          "pourcent": True, "decimales": 1},
        f"{prefixe}_nb_quarantaine": commun.lire(spark, "silver", "quarantaine", reglage).count(),
    }
    if config.suivi_actif():
        sommes = commun.executer("analytics", "SELECT coalesce(sum(nb_doublons), 0), coalesce(sum(nb_effaces), 0), "
                                              "coalesce(sum(nb_tardifs), 0) FROM supervision.bilans_lots "
                                              "WHERE source = 'activites' AND reglage = %s", (reglage,))[0]
        mesures.update({f"{prefixe}_nb_doublons": int(sommes[0]), f"{prefixe}_nb_effaces": int(sommes[1]),
                        f"{prefixe}_nb_tardifs": int(sommes[2])})
    config.ecrire_mesures(prefixe, mesures)
    rh = {"silver_nb_versions_employes": commun.lire(spark, "silver", "employes").count(),
          "silver_nb_versions_habilitations": commun.lire(spark, "silver", "habilitations").count(),
          "silver_nb_postes": commun.lire(spark, "silver", "postes").count()}
    config.ecrire_mesures("silver_rh", rh)
    return {**mesures, **rh}


def main(argv=None) -> int:
    parseur = argparse.ArgumentParser(prog="silver", description="Silver en lot : RH, postes puis activités, jusqu'à la fin de Bronze.")
    parseur.add_argument("--reglage", choices=sorted(REGLAGES), help="heures ouvrées ; par défaut, le réglage en service")
    parseur.add_argument("--depuis", choices=("bronze", "kafka"), default="bronze",
                         help="source des activités : bronze, ou Kafka depuis le début (rejeu Kappa)")
    args = parseur.parse_args(argv)
    spark = commun.session("silver")
    try:
        reglage = commun.reglage_demande(args.reglage)
        for table in ("employes", "habilitations", "postes", "activites", "quarantaine"):
            commun.creer(spark, "silver", table, reglage)  # tables lues par les autres requêtes et par les mesures
        for nom in REQUETES:
            if not executer_en_lot(spark, nom, reglage, args.depuis):
                return 2
        mesures = mesurer(spark, reglage)
    except Exception:  # noqa: BLE001 - une requête en échec donne le code 2, avec sa trace
        traceback.print_exc()
        return 2
    print(f"silver {reglage} : {json.dumps(mesures, sort_keys=True)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
