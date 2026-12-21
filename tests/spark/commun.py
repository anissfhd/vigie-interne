"""Session Spark locale, lac temporaire et tables Silver de référence, partagés par les tests Spark.

Sur GitHub Actions (workflow Essais), PostgreSQL et Kafka tournent à côté : VIGIE_PG_* et VIGIE_KAFKA sont déjà fixés.
Sans eux, appeler sans_postgres() avant tout : le suivi est coupé et le coffre vient de la fabrique.
"""
import datetime as d
import os
import sys
import tempfile
from functools import lru_cache
from pathlib import Path

RACINE = Path(__file__).resolve().parents[2]
for dossier in (RACINE / "src", RACINE / "tests"):
    if str(dossier) not in sys.path:
        sys.path.insert(0, str(dossier))
os.environ["PYTHONPATH"] = os.pathsep.join([str(RACINE / "src"), str(RACINE / "tests")])  # pour les processus Python de Spark
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ.setdefault("VIGIE_JEU", "essai")
os.environ.setdefault("VIGIE_CONF", str(RACINE / "conf"))

import fabrique  # noqa: E402
from fabrique import dossier_essai  # noqa: E402,F401  (réexporté pour les anciens tests)
from pyspark.sql import SparkSession  # noqa: E402

from vigie.sources.contrat import relation_poste  # noqa: E402

ETAT = "spark.sql.streaming.stateStore."
PAQUETS = "io.delta:delta-spark_2.13:4.0.1,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"
# Dépôt où Spark (Ivy) cherche ces paquets : le miroir de Maven Central tenu par Google, car Maven Central refuse les
# téléchargements répétés des machines de GitHub (HTTP 429).
os.environ.setdefault("DEFAULT_ARTIFACT_REPOSITORY", "https://maven-central.storage-download.googleapis.com/maven2/")
os.environ.setdefault("VIGIE_CLE_POSTES", fabrique.CLE_POSTES.hex())
os.environ.setdefault("VIGIE_CLE_REGISTRE", fabrique.CLE_REGISTRE.hex())


@lru_cache
def session() -> SparkSession:
    return (
        SparkSession.builder.appName("tests-vigie").master("local[2]")
        .config("spark.jars.packages", PAQUETS)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config(ETAT + "providerClass", "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .config(ETAT + "rocksdb.changelogCheckpointing.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g").config("spark.ui.enabled", "false")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .getOrCreate())


def sans_postgres() -> None:
    os.environ["VIGIE_SUIVI"] = "non"


def lac_temporaire() -> Path:
    """Nouveau lac et nouveaux points de reprise dans un dossier vide ; rend ce dossier."""
    dossier = Path(tempfile.mkdtemp(prefix="vigie_lac_"))
    os.environ["VIGIE_LAC"] = dossier.joinpath("lac").as_uri()
    os.environ["VIGIE_POINTS"] = str(dossier / "points")
    os.environ["VIGIE_PREUVES"] = str(dossier / "preuves")
    return dossier


def charger_silver(reglage: str = "v1", tables=("activites", "employes", "habilitations", "postes", "etiquettes")) -> None:
    """Écrit dans le lac courant les tables Silver de référence de la fabrique, sans passer par le code de Silver."""
    from vigie.traitements import commun as c
    spark = session()
    for table in tables:
        lignes = fabrique.SILVER[table](reglage) if table == "activites" else fabrique.SILVER[table]()
        colonnes = c.schemas.TABLES[("silver", table)][0]
        c.ecrire(spark.createDataFrame(list(lignes), colonnes), "silver", table, reglage)


def remplir_coffre() -> None:
    """Met les clés de la fabrique dans coffre.identites (PostgreSQL du workflow Essais), en remplaçant tout."""
    from vigie.traitements.commun import executer
    executer("rh", "DELETE FROM coffre.identites", role="vigie_admin", mdp=os.environ["VIGIE_PG_MDP_ADMIN"])
    for identifiant, (employe_pseudo, cle) in fabrique.coffre().items():
        executer("rh", "INSERT INTO coffre.identites (id_employe, employe_pseudo, cle) VALUES (%s, %s, %s)",
                 (identifiant, employe_pseudo, cle), role="vigie_admin", mdp=os.environ["VIGIE_PG_MDP_ADMIN"])


@lru_cache
def evenements_enrichis() -> tuple[dict, ...]:
    """Événements du jeu d'essai avec les champs attendus par le profil (identifiants en clair : test de l'état seulement)."""
    postes = fabrique.postes()
    administrateurs = {c["valeurs"]["id_employe"] for c in fabrique.changements()
                       if c["table"] == "employes" and c["valeurs"]["fonction"] == "ITAdmin"}
    return tuple({
        "employe_pseudo": m["id_employe"], "id_evenement": m["id_evenement"],
        "ts": int(d.datetime.fromisoformat(m["horodatage"]).replace(tzinfo=d.timezone.utc).timestamp()),
        "type_evenement": m["type_evenement"], "poste": m["id_poste"],
        "relation_poste": relation_poste(m["id_employe"], postes.get(m["id_poste"]), m["horodatage"]),
        "extension": (m["fichier"] or {}).get("extension"), "est_admin": m["id_employe"] in administrateurs,
        "origine": m["origine"], "kafka_partition": 0, "kafka_offset": n, "recu_ms": 0,
    } for n, m in enumerate(fabrique.messages()))
