"""Session Spark locale et jeu d'essai fictif, partagés par les tests Spark."""
import json
import os
import sys
import tempfile
from functools import lru_cache
from pathlib import Path

RACINE = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(RACINE / "src"))
os.environ["PYTHONPATH"] = str(RACINE / "src")  # pour les processus Python lancés par Spark
os.environ["PYSPARK_PYTHON"] = sys.executable

from pyspark.sql import SparkSession  # noqa: E402

from vigie.sources.contrat import relation_poste  # noqa: E402
from vigie.sources.jeu_essai import generer  # noqa: E402
from vigie.sources.preparer import lire_activites, preparer  # noqa: E402

ETAT = "spark.sql.streaming.stateStore."


@lru_cache
def session() -> SparkSession:
    return (
        SparkSession.builder.appName("tests-vigie").master("local[2]")
        .config("spark.jars.packages", "io.delta:delta-spark_2.13:4.0.1")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config(ETAT + "providerClass", "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .config(ETAT + "rocksdb.changelogCheckpointing.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4")
        .config("spark.driver.memory", "2g").config("spark.ui.enabled", "false")
        .getOrCreate())


@lru_cache
def dossier_essai() -> Path:
    """Jeu fictif préparé une seule fois pour tous les tests."""
    dossier = Path(tempfile.mkdtemp(prefix="vigie_"))
    conf = generer(dossier, json.loads((RACINE / "conf" / "essai.json").read_text(encoding="utf-8")))
    if not preparer(dossier / "brut", dossier / "prepare", conf)["valide"]:
        raise AssertionError("jeu d'essai refusé par la préparation")
    return dossier


@lru_cache
def evenements_enrichis() -> tuple[dict, ...]:
    """Événements du jeu d'essai avec les champs attendus par le profil."""
    prepare = dossier_essai() / "prepare"
    postes = {p["id_poste"]: p for p in map(json.loads, (prepare / "postes.jsonl").read_text(encoding="utf-8").splitlines())}
    administrateurs = {
        c["valeurs"]["id_employe"] for c in map(json.loads, (prepare / "changements_rh.jsonl").read_text(encoding="utf-8").splitlines())
        if c["table"] == "employes" and c["valeurs"]["fonction"] == "ITAdmin"}
    import datetime as d
    return tuple({
        "employe_pseudo": m["id_employe"], "id_evenement": m["id_evenement"],
        "ts": int(d.datetime.fromisoformat(m["horodatage"]).replace(tzinfo=d.timezone.utc).timestamp()),
        "type_evenement": m["type_evenement"], "poste": m["id_poste"],
        "relation_poste": relation_poste(m["id_employe"], postes.get(m["id_poste"]), m["horodatage"]),
        "extension": (m["fichier"] or {}).get("extension"), "est_admin": m["id_employe"] in administrateurs,
        "origine": m["origine"], "kafka_partition": 0, "kafka_offset": n, "recu_ms": 0,
    } for n, m in enumerate(lire_activites(prepare / "activites")))
