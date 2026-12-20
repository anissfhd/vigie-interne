"""Outils partagés par les travaux Spark : session, chemins, tables Delta, coffre des clés, pseudonyme des postes,
jointure à la date de l'événement, verrous et suivi des écritures.

Aucun travail ne refait ces opérations à sa façon : un même calcul écrit deux fois finit par diverger.
"""
from __future__ import annotations

import zlib
from contextlib import closing, contextmanager

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vigie import config
from vigie.pseudo import blocs_hmac
from vigie.traitements import schemas

FIN_DES_TEMPS = "2200-01-01 00:00:00"  # borne haute d'une version encore valide (pandas s'arrête en 2262)
FONCTION_ADMINISTRATEUR = "ITAdmin"
# Sans vecteurs de suppression, une ligne effacée quitte vraiment son fichier. Sans statistiques de colonnes, Delta ne copie
# pas dans son journal la plus petite et la plus grande valeur de chaque colonne, donc aucun pseudonyme n'y apparaît.
PROPRIETES = {"delta.enableDeletionVectors": "false", "delta.dataSkippingNumIndexedCols": "0"}


class Occupe(RuntimeError):
    """Un autre programme tient déjà ce verrou, par exemple le flux continu."""


# --- Session et chemins ------------------------------------------------------------------------------------------------

def session(nom: str) -> SparkSession:
    """Session du travail. Dans les conteneurs, la mémoire et les extensions viennent de PYSPARK_SUBMIT_ARGS et de
    spark-defaults.conf ; dans les tests, la session déjà ouverte est reprise."""
    spark = SparkSession.getActiveSession() or SparkSession.builder.appName(nom).getOrCreate()
    for cle, valeur in PROPRIETES.items():
        spark.conf.set("spark.databricks.delta.properties.defaults." + cle.removeprefix("delta."), valeur)
    return spark


def suffixe(couche: str, table: str, reglage: str = "v1") -> str:
    if (couche, table) not in schemas.TABLES:
        raise KeyError(f"table inconnue : {couche}.{table}")
    return f"_{reglage}" if reglage != "v1" and (couche, table) in schemas.SELON_REGLAGE else ""


def chemin(couche: str, table: str, reglage: str = "v1") -> str:
    return f"{config.lac()}/{couche}/{table}{suffixe(couche, table, reglage)}"


def point_reprise(requete: str, reglage: str = "v1") -> str:
    """Dossier de reprise d'une requête continue, sur un volume local (un renommage sur S3 n'est pas atomique)."""
    return f"{config.points()}/{requete}" + ("" if reglage == "v1" else f"_{reglage}")


# --- Tables Delta -------------------------------------------------------------------------------------------------------

def creer(spark: SparkSession, couche: str, table: str, reglage: str = "v1") -> str:
    """Crée la table vide si elle n'existe pas encore, avec ses colonnes, ses partitions et ses propriétés. Rend son chemin."""
    colonnes, partitions = schemas.TABLES[(couche, table)]
    destination = chemin(couche, table, reglage)
    proprietes = ", ".join(f"'{cle}' = '{valeur}'" for cle, valeur in PROPRIETES.items())
    partition = f" PARTITIONED BY ({', '.join(partitions)})" if partitions else ""
    spark.sql(f"CREATE TABLE IF NOT EXISTS delta.`{destination}` ({colonnes}) USING DELTA{partition} TBLPROPERTIES ({proprietes})")
    return destination


def conformer(df: DataFrame, couche: str, table: str) -> DataFrame:
    """Colonnes de la table, dans son ordre et avec ses types. Une colonne manquante est une erreur, pas une valeur nulle."""
    cible = df.sparkSession.createDataFrame([], schemas.TABLES[(couche, table)][0]).schema
    manquantes = [champ.name for champ in cible if champ.name not in df.columns]
    if manquantes:
        raise ValueError(f"{couche}.{table} : colonnes manquantes {manquantes}")
    return df.select([F.col(champ.name).cast(champ.dataType).alias(champ.name) for champ in cible])


def ecrire(df: DataFrame, couche: str, table: str, reglage: str = "v1", mode: str = "overwrite",
           remplacer_ou: str | None = None) -> int:
    """Remplace (mode overwrite) ou complète (append) une table, note l'écriture pour la supervision, rend la version Delta."""
    spark = df.sparkSession
    destination = creer(spark, couche, table, reglage)
    ecrivain = conformer(df, couche, table).write.format("delta").mode(mode)
    if remplacer_ou:
        ecrivain = ecrivain.option("replaceWhere", remplacer_ou)
    partitions = schemas.TABLES[(couche, table)][1]
    if partitions:
        ecrivain = ecrivain.partitionBy(*partitions)
    ecrivain.save(destination)
    derniere = spark.sql(f"DESCRIBE HISTORY delta.`{destination}` LIMIT 1").first()
    lignes = int((derniere["operationMetrics"] or {}).get("numOutputRows", 0))
    noter_ecriture(couche, table + suffixe(couche, table, reglage), derniere["version"], lignes)
    return derniere["version"]


def lire(spark: SparkSession, couche: str, table: str, reglage: str = "v1", version: int | None = None) -> DataFrame:
    lecteur = spark.read.format("delta")
    if version is not None:
        lecteur = lecteur.option("versionAsOf", int(version))
    return lecteur.load(chemin(couche, table, reglage))


def existe(spark: SparkSession, couche: str, table: str, reglage: str = "v1") -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, chemin(couche, table, reglage))


def version_actuelle(spark: SparkSession, couche: str, table: str, reglage: str = "v1") -> int | None:
    if not existe(spark, couche, table, reglage):
        return None
    return spark.sql(f"DESCRIBE HISTORY delta.`{chemin(couche, table, reglage)}` LIMIT 1").first()["version"]


def positions(df: DataFrame) -> dict[str, int]:
    """Prochaine position Kafka à lire après ces lignes : {"topic|partition": dernière position + 1}."""
    fins = df.groupBy("topic", "kafka_partition").agg((F.max("kafka_offset") + 1).alias("fin")).collect()
    return {f"{ligne['topic']}|{ligne['kafka_partition']}": int(ligne["fin"]) for ligne in fins}


# --- PostgreSQL : suivi, versions en service, verrous ------------------------------------------------------------------

def executer(base: str, requete: str, parametres=(), role: str | None = None, mdp: str | None = None) -> list[tuple]:
    """Une requête dans sa propre transaction. Rend les lignes lues, s'il y en a."""
    with closing(config.pg(base, role, mdp)) as connexion, connexion, connexion.cursor() as curseur:
        curseur.execute(requete, parametres)
        return curseur.fetchall() if curseur.description else []


def noter_ecriture(couche: str, nom_table: str, version: int, nb_lignes: int) -> None:
    if config.suivi_actif():
        executer("analytics", "INSERT INTO supervision.ecritures_tables (couche, nom_table, version_delta, nb_lignes) "
                              "VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING", (couche, nom_table, version, nb_lignes))


def version_active(domaine: str) -> str:
    """Version en service : `traitements` (v1 ou v2) ou `modele` (numéro MLflow, ou « regle » sans modèle)."""
    if not config.suivi_actif():
        return "v1" if domaine == "traitements" else "regle"
    lignes = executer("analytics", "SELECT version FROM supervision.versions_actives WHERE domaine = %s "
                                   "ORDER BY active_depuis DESC LIMIT 1", (domaine,))
    if not lignes:
        raise RuntimeError(f"aucune version en service pour {domaine}")
    return lignes[0][0]


def reglage_demande(valeur: str | None) -> str:
    """Réglage donné en option, sinon celui en service."""
    return valeur or version_active("traitements")


@contextmanager
def verrou(nom: str):
    """Verrou PostgreSQL tenu pendant tout le bloc. Deux programmes n'écrivent jamais en même temps avec le même point de
    reprise. Si le programme meurt, sa connexion se ferme et PostgreSQL rend le verrou."""
    if not config.suivi_actif():
        yield
        return
    connexion = config.pg("analytics")
    connexion.autocommit = True
    try:
        with connexion.cursor() as curseur:
            curseur.execute("SELECT pg_try_advisory_lock(%s)", (zlib.crc32(nom.encode()),))
            if not curseur.fetchone()[0]:
                raise Occupe(nom)
        yield
    finally:
        connexion.close()


# --- Coffre des clés et pseudonymes ------------------------------------------------------------------------------------

def coffre(spark: SparkSession) -> DataFrame:
    """id_employe, employe_pseudo et clé de chaque employé, plus la ligne technique INCONNU. Lu une fois par travail."""
    lignes = executer("rh", "SELECT id_employe, employe_pseudo, cle FROM coffre.identites ORDER BY id_employe")
    return spark.createDataFrame([(i, p, bytes(c)) for i, p, c in lignes], "id_employe STRING, employe_pseudo STRING, cle BINARY")


def effaces(spark: SparkSession) -> DataFrame:
    """Pseudonymes inscrits au registre des effacements : leurs lignes sont ignorées partout."""
    lignes = executer("rh", "SELECT employe_pseudo FROM coffre.effacements ORDER BY employe_pseudo")
    return spark.createDataFrame(lignes, "employe_pseudo STRING")


def avec_pseudo_poste(df: DataFrame, colonne: str = "id_poste", alias: str = "poste") -> DataFrame:
    """Ajoute le pseudonyme du poste, égal à vigie.pseudo.pseudo_poste, sans fonction Python (Spark n'a pas de hmac).

    La clé n'est jamais écrite comme constante : elle apparaîtrait dans le plan affiché par l'interface de Spark.
    """
    ipad, opad = blocs_hmac(config.cle("VIGIE_CLE_POSTES"))
    blocs = df.sparkSession.createDataFrame([(ipad, opad)], "_ipad BINARY, _opad BINARY")
    texte = F.concat(F.lit("vigie|poste|"), F.col(colonne)).cast("binary")
    interne = F.unhex(F.sha2(F.concat(F.col("_ipad"), texte), 256))
    valeur = F.concat(F.lit("P"), F.substring(F.sha2(F.concat(F.col("_opad"), interne), 256), 1, 16))
    return (df.crossJoin(F.broadcast(blocs))
            .withColumn(alias, F.when(F.col(colonne).isNotNull(), valeur))
            .drop("_ipad", "_opad"))


# --- État RH à la date de l'événement ----------------------------------------------------------------------------------

def a_la_date(activites: DataFrame, employes: DataFrame, habilitations: DataFrame) -> DataFrame:
    """Ajoute à chaque événement l'état RH valable à sa date : statut_employe, fonction, departement, est_admin, usb_autorise.

    `employes` et `habilitations` : tables silver.employes et silver.habilitations (versions valide_du <= t < valide_au).
    usb_autorise vaut NULL avant la première décision sur les droits USB ou pour un employé sans version connue ; faux sans
    droit actif, car pas de ligne veut dire pas de droit ; vrai avec un droit « active ». Le nombre de lignes ne change pas.
    """
    e = employes.select(
        F.col("employe_pseudo").alias("_e"), F.col("statut").alias("statut_employe"), "fonction", "departement",
        F.col("valide_du").alias("_e_du"), F.col("valide_au").alias("_e_au"))
    usb = habilitations.where(F.col("type_habilitation") == "usb")
    u = usb.select(F.col("employe_pseudo").alias("_u"), F.col("statut").alias("_u_statut"),
                   F.col("valide_du").alias("_u_du"), F.col("valide_au").alias("_u_au"))
    debut = usb.agg(F.min("valide_du").alias("_debut_droits"))
    h = F.col("horodatage")
    return (activites
            .join(F.broadcast(e), (F.col("employe_pseudo") == F.col("_e")) & (h >= F.col("_e_du")) & (h < F.col("_e_au")), "left")
            .join(F.broadcast(u), (F.col("employe_pseudo") == F.col("_u")) & (h >= F.col("_u_du")) & (h < F.col("_u_au")), "left")
            .crossJoin(F.broadcast(debut))
            .withColumn("est_admin", F.coalesce(F.col("fonction") == FONCTION_ADMINISTRATEUR, F.lit(False)))
            .withColumn("usb_autorise", F.when(
                F.col("_e").isNull() | F.col("_debut_droits").isNull() | (h < F.col("_debut_droits")), F.lit(None).cast("boolean"))
                .otherwise(F.coalesce(F.col("_u_statut") == "active", F.lit(False))))
            .drop("_e", "_e_du", "_e_au", "_u", "_u_statut", "_u_du", "_u_au", "_debut_droits"))
