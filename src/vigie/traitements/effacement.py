"""Effacement, côté Spark : retire du lac toutes les lignes des personnes inscrites au registre des effacements.

Lancement : python -m vigie.traitements.effacement             (fichiers retirés par VACUUM après 7 jours)
            python -m vigie.traitements.effacement --immediat  (démonstration : tout de suite, voir plus bas)

Le registre (coffre.effacements, base rh) est rempli par la commande d'effacement du module sources, qui détruit aussi la
clé de la personne : ses messages Kafka sont dès lors illisibles. Ce travail fait le reste, dans l'ordre :

1. les faits de l'étoile rattachés à ses versions d'employé (par employe_sk, AVANT de supprimer ces versions) ;
2. toutes les lignes dont employe_pseudo, personne_pseudo ou kafka_cle porte son pseudonyme, dans Bronze, Silver et Gold,
   tables _v2 et _flux comprises ;
3. silver.postes : le titulaire devient NULL et le poste reste, comme après la republication de ref.postes sans titulaire ;
4. bronze.cdc_rh et bronze.postes, où l'identifiant est en clair : il est retrouvé par son empreinte au registre (HMAC avec
   VIGIE_CLE_REGISTRE), jamais lu en argument ni affiché ;
5. public.alertes (base analytics) : ses alertes déjà publiées ;
6. VACUUM de chaque table, puis vérification : plus aucune ligne pour ces personnes, sinon le code 2 ;
7. le point de reprise de la requête score de chaque réglage, sous son verrou : son état garde le profil et les derniers
   événements de chaque employé, personne effacée comprise. La requête repart alors de gold.profils, déjà purgé, comme
   avec « python -m vigie.traitements.score --amorcer ». Un point de reprise tenu par le flux reste : le travail dit
   comment le supprimer à la main.

Avant toute suppression, Bronze doit avoir copié la fin des topics CDC. Debezium y porte les suppressions de la personne,
avec son identifiant en clair dans la clé : copiées après la purge, elles resteraient dans bronze.cdc_rh. Sinon, refus
(code 2) : lancer d'abord « ./vigie.sh travail bronze ». Si la requête continue bronze_cdc tourne, elle a deux minutes
pour les copier. Sans Kafka, rien ne peut être vérifié : refus aussi.

--immediat (VACUUM sans délai) retire aussitôt les fichiers des anciennes versions : une requête qui ne les a pas encore
lus échouerait ensuite. Il est donc refusé si un flux tourne, si un point de reprise est tenu par un autre programme, ou
si Silver n'a pas encore lu tout Bronze ; les verrous de tous les points de reprise sont tenus jusqu'à la fin
(maintenance.refus_vacuum_court). Ordre complet : travail bronze, travail silver de chaque réglage, puis ce travail.

bronze.activites ne contient que des messages chiffrés avec une clé détruite, mais sa clé Kafka est le pseudonyme : ces
lignes sont supprimées, comme le prévoit la conception (traitements.md 9.4). Rien n'est perdu : le rejeu Kappa part de Kafka.

Chaque suppression passe par MERGE avec une source construite en mémoire : le journal Delta ne garde que la condition (des
noms de colonnes), jamais un pseudonyme ni un identifiant. Relancer le travail ne supprime rien de plus. Le cube et les
indicateurs, où la personne n'est qu'un compte parmi d'autres, sont recalculés par le prochain Gold, puis publiés.
Les messages ne citent que des tables, des topics, des dossiers et des nombres : jamais un identifiant ni un pseudonyme.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import time
from contextlib import ExitStack, closing, nullcontext
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vigie import config
from vigie.pseudo import empreinte_registre
from vigie.traitements import commun as c
from vigie.traitements.maintenance import RETENTION_NORMALE, refus_vacuum_court, vacuum

# (couche, table, colonnes qui portent le pseudonyme d'un employé), dans l'ordre de suppression
PAR_PSEUDONYME = (
    ("bronze", "activites", ("kafka_cle",)),
    ("silver", "activites", ("employe_pseudo",)),
    ("silver", "quarantaine", ("employe_pseudo",)),
    ("silver", "etiquettes", ("employe_pseudo", "personne_pseudo")),
    ("gold", "variables", ("employe_pseudo",)),
    ("gold", "profils", ("employe_pseudo",)),
    ("gold", "scores", ("employe_pseudo",)),
    ("gold", "signaux", ("employe_pseudo",)),
    ("gold", "alertes", ("employe_pseudo",)),
    ("gold", "scores_flux", ("employe_pseudo",)),
    ("gold", "signaux_flux", ("employe_pseudo",)),
    ("gold", "alertes_flux", ("employe_pseudo",)),
    ("gold", "detection_personnes", ("personne_pseudo",)),
    ("gold", "dim_employe", ("employe_pseudo",)),     # après les faits, qui ont besoin de ses clés
    ("silver", "employes", ("employe_pseudo",)),      # en dernier : les clés des faits se recalculent aussi d'ici
    ("silver", "habilitations", ("employe_pseudo",)),
)
PAR_CLE_EMPLOYE = (("gold", "fait_activites"), ("gold", "fait_alertes"))
PAR_IDENTIFIANT = (  # tables qui recopient des messages Kafka où l'identifiant est en clair
    ("bronze", "cdc_rh", "get_json_object(t.kafka_cle, '$.id_employe')"),
    ("bronze", "postes", "get_json_object(CAST(t.valeur AS STRING), '$.id_employe_attribue')"),
)
TITULAIRES = ("silver", "postes", "titulaire_pseudo")
REGLAGES = ("v1", "v2")
REQUETE_CDC = "bronze_cdc"   # requête qui copie les topics CDC dans bronze.cdc_rh (bronze.FLUX)
ATTENTE_BRONZE_S = 120       # la requête continue bronze_cdc tourne : temps laissé pour copier la fin des topics CDC
PAS_ATTENTE_S = 5


def variantes(couche: str, table: str) -> tuple[str, ...]:
    return ("v1", "v2") if (couche, table) in c.schemas.SELON_REGLAGE else ("v1",)


def nom_complet(couche: str, table: str, reglage: str) -> str:
    return f"{couche}.{table}{c.suffixe(couche, table, reglage)}"


def compter(spark: SparkSession, couche: str, table: str, reglage: str, condition: str, source: DataFrame) -> int:
    """Lignes de la table (alias t) qui correspondent à au moins une ligne de `source` (alias s)."""
    cible = c.lire(spark, couche, table, reglage).alias("t")
    return cible.join(F.broadcast(source.alias("s")), F.expr(condition), "left_semi").count()


def supprimer(spark: SparkSession, couche: str, table: str, reglage: str, condition: str, source: DataFrame) -> int:
    """Supprime les lignes visées par `condition` ; rend leur nombre. Aucune écriture s'il n'y en a pas."""
    from delta.tables import DeltaTable

    nombre = compter(spark, couche, table, reglage, condition, source)
    if nombre:
        (DeltaTable.forPath(spark, c.chemin(couche, table, reglage)).alias("t")
         .merge(source.alias("s"), condition).whenMatchedDelete().execute())
    return nombre


def cles_effacees(spark: SparkSession, personnes: DataFrame) -> DataFrame:
    """employe_sk des versions des personnes effacées, tirées de dim_employe ET de silver.employes (même formule que Gold) :
    après une coupure entre deux étapes, l'une des deux suffit encore à les retrouver."""
    cles = set()
    lots = []
    if c.existe(spark, "gold", "dim_employe"):
        lots.append(c.lire(spark, "gold", "dim_employe").select("employe_pseudo", "employe_sk"))
    if c.existe(spark, "silver", "employes"):
        lots.append(c.lire(spark, "silver", "employes")
                    .select("employe_pseudo", F.xxhash64("employe_pseudo", "valide_du").alias("employe_sk")))
    for lot in lots:
        cles |= {ligne[0] for ligne in lot.join(F.broadcast(personnes), "employe_pseudo", "left_semi").select("employe_sk").collect()}
    return spark.createDataFrame([(cle,) for cle in sorted(cles)], "employe_sk BIGINT")


def identifiants_effaces(spark: SparkSession) -> DataFrame | None:
    """Identifiants en clair de Bronze RH dont l'empreinte est au registre, dans une table en mémoire jamais affichée.

    None si la clé du registre manque : ces deux tables ne peuvent alors pas être nettoyées.
    """
    empreintes = {e for (e,) in c.executer("rh", "SELECT empreinte_id FROM coffre.effacements")}
    lus = [c.lire(spark, couche, table).alias("t").select(F.expr(expression).alias("id_employe"))
           for couche, table, expression in PAR_IDENTIFIANT if c.existe(spark, couche, table)]
    if not empreintes or not lus:
        return spark.createDataFrame([], "id_employe STRING")
    if not os.environ.get("VIGIE_CLE_REGISTRE"):
        return None
    cle = config.cle("VIGIE_CLE_REGISTRE")
    tous = lus[0]
    for lot in lus[1:]:
        tous = tous.unionByName(lot)
    presents = [ligne[0] for ligne in tous.where(F.col("id_employe").isNotNull()).distinct().collect()]
    retenus = sorted(i for i in presents if empreinte_registre(cle, i) in empreintes)
    return spark.createDataFrame([(i,) for i in retenus], "id_employe STRING")


def retirer_publiees(pseudos: list[str]) -> int:
    """Alertes déjà publiées dans analytics. VACUUM FULL ensuite : un VACUUM simple garderait l'espace dans le fichier."""
    if not pseudos or not config.suivi_actif():
        return 0
    with closing(config.pg("analytics")) as connexion, connexion, connexion.cursor() as curseur:
        curseur.execute("DELETE FROM public.alertes WHERE employe_pseudo = ANY(%s)", (pseudos,))
        nombre = curseur.rowcount
    if nombre:
        with closing(config.pg("analytics")) as connexion:
            connexion.autocommit = True
            with connexion.cursor() as curseur:
                curseur.execute("VACUUM FULL public.alertes")
    return nombre


def consignes_flux(reglages: tuple[str, ...] = REGLAGES) -> list[str]:
    """Ce qu'il reste à faire à la main pour un point de reprise de la requête score que ce travail n'a pas pu supprimer,
    parce que le flux ou un rattrapage le tient : son état garde un profil par employé, personne effacée comprise."""
    return [f"requête score ({r}) : l'arrêter, supprimer {c.point_reprise('score', r)}, puis la réamorcer depuis "
            f"gold.profils{c.suffixe('gold', 'profils', r)}, déjà sans la personne" for r in reglages]


def oublier_score(tenus: bool) -> tuple[list[str], list[str], list[str]]:
    """Supprime le point de reprise de la requête score de chaque réglage, une fois Gold purgé. Son état (RocksDB) garde,
    pour chaque employé, son profil et les identifiants de ses 200 derniers événements, et une reprise le relirait tel
    quel. Sans point de reprise, la requête repart de gold.profils, comme avec « score --amorcer » : les scores au-delà
    de la coupure sont refaits sans doublon (score.oublier_au_dela), et une alerte déjà publiée ne repart pas dans Kafka
    (sa gravité publiée reste dans gold.alertes_flux, et les événements déjà notés avant l'arrêt sont muets).

    `tenus` : les verrous des points de reprise sont déjà pris (effacement immédiat). Sinon, chacun est pris le temps de
    la suppression ; un point tenu par le flux ou par un rattrapage reste, et sa consigne est rendue.
    Rend (points supprimés, consignes, échecs).
    """
    supprimes, consignes, echecs = [], [], []
    for reglage in REGLAGES:
        point = Path(c.point_reprise("score", reglage))
        if not point.exists():
            continue
        try:
            with nullcontext() if tenus else c.verrou(point.name):  # même verrou que flux.nom_verrou et score.main
                shutil.rmtree(point)
            supprimes.append(str(point))
        except c.Occupe:
            consignes += consignes_flux((reglage,))
        except OSError as erreur:
            echecs.append(f"{point} non supprimé ({erreur}) : le supprimer à la main, flux arrêté")
    return supprimes, consignes, echecs


# --- Bronze a-t-il copié les suppressions portées par Debezium ? ---------------------------------------------------------

def positions_validees(point: Path) -> dict[str, int]:
    """Positions Kafka atteintes par le dernier lot validé d'une requête, d'après son point de reprise :
    {"topic|partition": prochaine position}. Vide si aucun lot n'est validé.

    Spark écrit offsets/<n> (une ligne de version, une ligne de réglages, puis une ligne JSON par source, avec les positions
    de fin du lot n) avant le lot, puis commits/<n> une fois le lot écrit.
    """
    commits = point / "commits"
    numeros = sorted((int(f.name) for f in commits.iterdir() if f.name.isdigit()), reverse=True) if commits.is_dir() else []
    for numero in numeros:
        fichier = point / "offsets" / str(numero)
        if not fichier.is_file():
            continue
        positions = {}
        for ligne in fichier.read_text(encoding="utf-8").splitlines()[2:]:
            try:
                source = json.loads(ligne)
            except ValueError:
                continue  # « - » : source sans position
            if not isinstance(source, dict):
                continue
            for topic, par_partition in source.items():
                if isinstance(par_partition, dict):
                    positions.update({f"{topic}|{p}": fin for p, fin in par_partition.items() if isinstance(fin, int)})
        return positions
    return {}


def non_copies(bornes: dict[str, tuple[int, int]], atteintes: dict[str, int]) -> dict[str, int]:
    """Messages de chaque partition que Bronze n'a pas encore copiés. `bornes` : (début, fin) de la partition dans Kafka,
    un message déjà retiré par la rétention ne manque plus ; `atteintes` : prochaine position que Bronze lira."""
    manquants = {}
    for cle, (debut, fin) in sorted(bornes.items()):
        nombre = fin - max(debut, atteintes.get(cle, 0))
        if nombre > 0:
            manquants[cle] = nombre
    return manquants


def bornes_kafka(topics) -> dict[str, tuple[int, int]] | None:
    """(début, fin) de chaque partition de ces topics, lus dans Kafka : {"topic|partition": (début, fin)}. Un topic absent
    n'a rien à copier. None si Kafka ne répond pas, ou s'il est absent du groupe de services démarré."""
    from confluent_kafka import KafkaError, KafkaException, TopicPartition

    from vigie.sources import topics as kafka

    if not kafka.service_present(config.kafka()):
        return None
    consommateur = kafka.creer_consommateur(**{"group.id": "vigie-effacement"})
    try:
        bornes = {}
        for topic in topics:
            meta = consommateur.list_topics(topic, timeout=30).topics.get(topic)
            if meta is None or (meta.error is not None and meta.error.code() == KafkaError.UNKNOWN_TOPIC_OR_PART):
                continue
            if meta.error is not None:
                return None
            for partition in sorted(meta.partitions):
                bornes[f"{topic}|{partition}"] = tuple(consommateur.get_watermark_offsets(
                    TopicPartition(topic, partition), timeout=30, cached=False))
        return bornes
    except KafkaException:
        return None
    finally:
        consommateur.close()


def bronze_en_retard(spark: SparkSession) -> dict[str, int] | None:
    """Messages des topics CDC que Bronze n'a pas encore copiés, par partition ; None si Kafka ne répond pas.

    Ce que Bronze a copié : les positions du dernier lot validé de la requête bronze_cdc (son point de reprise), et à
    défaut celles de bronze.cdc_rh. La table seule ne suffit pas : l'effacement en retire justement les derniers messages.
    """
    from vigie.traitements import bronze

    topics, table = bronze.FLUX[REQUETE_CDC]
    bornes = bornes_kafka(topics)
    if bornes is None:
        return None
    atteintes = positions_validees(Path(c.point_reprise(REQUETE_CDC)))
    if bornes and c.existe(spark, "bronze", table):
        for cle, fin in c.positions(c.lire(spark, "bronze", table)).items():
            atteintes[cle] = max(fin, atteintes.get(cle, 0))
    return non_copies(bornes, atteintes)


def refus_bronze(spark: SparkSession, immediat: bool) -> str | None:
    """Motif du refus tant que Bronze n'a pas copié la fin des topics CDC, None sinon. Si la requête continue bronze_cdc
    tourne, elle a ATTENTE_BRONZE_S secondes pour le faire (jamais pendant un effacement immédiat, qui l'exclut)."""
    from vigie.traitements import bronze

    limite = time.monotonic() + (ATTENTE_BRONZE_S if bronze.flux_actif(REQUETE_CDC) else 0)
    while True:
        retard = bronze_en_retard(spark)
        if retard is None:
            return (f"Kafka ({config.kafka()}) ne répond pas : impossible de vérifier que Bronze a copié les suppressions "
                    "portées par Debezium ; démarrer le groupe collecte, lancer « ./vigie.sh travail bronze », puis relancer")
        if not retard:
            return None
        if time.monotonic() >= limite:
            details = ", ".join(f"{cle} : {nombre} message(s)" for cle, nombre in retard.items())
            suite = (", puis « ./vigie.sh travail silver » de chaque réglage (un VACUUM immédiat retire ce que Silver n'a "
                     "pas lu)") if immediat else ""
            return (f"Bronze n'a pas encore copié la fin des topics CDC ({details}), où Debezium porte les suppressions ; "
                    f"lancer d'abord « ./vigie.sh travail bronze »{suite}")
        time.sleep(PAS_ATTENTE_S)


def etapes(spark: SparkSession, personnes: DataFrame, cles: DataFrame, identifiants: DataFrame | None):
    """(couche, table, réglage, condition, source) de chaque suppression, dans l'ordre. Sert aussi à la vérification."""
    for couche, table in PAR_CLE_EMPLOYE:
        for reglage in variantes(couche, table):
            yield couche, table, reglage, "t.employe_sk = s.employe_sk", cles
    for couche, table, colonnes in PAR_PSEUDONYME:
        for reglage in variantes(couche, table):
            yield couche, table, reglage, " OR ".join(f"t.{colonne} = s.employe_pseudo" for colonne in colonnes), personnes
    if identifiants is not None:
        for couche, table, expression in PAR_IDENTIFIANT:
            yield couche, table, "v1", f"{expression} = s.id_employe", identifiants


def liberer_postes(spark: SparkSession, personnes: DataFrame) -> int:
    """silver.postes : titulaire effacé -> NULL. Le poste et son type restent utiles à l'étoile."""
    from delta.tables import DeltaTable

    couche, table, colonne = TITULAIRES
    if not c.existe(spark, couche, table):
        return 0
    condition = f"t.{colonne} = s.employe_pseudo"
    nombre = compter(spark, couche, table, "v1", condition, personnes)
    if nombre:
        (DeltaTable.forPath(spark, c.chemin(couche, table)).alias("t").merge(personnes.alias("s"), condition)
         .whenMatchedUpdate(set={colonne: "CAST(NULL AS STRING)"}).execute())
    return nombre


def effacer(spark: SparkSession, retention_heures: int) -> int:
    debut = time.monotonic()
    if not config.suivi_actif():
        print("Effacement impossible : le registre (base rh) n'est pas joignable quand VIGIE_SUIVI=non.")
        return 2
    immediat = retention_heures < RETENTION_NORMALE
    # Registre lu une seule fois, avant les vérifications : une personne inscrite ensuite attend le prochain passage.
    personnes = c.effaces(spark).persist()
    try:
        pseudos = [ligne[0] for ligne in personnes.collect()]
        with ExitStack() as verrous:  # effacement immédiat : verrous de tous les points de reprise, tenus jusqu'à la fin
            if pseudos and immediat and (motif := refus_vacuum_court(spark, verrous)):
                print(f"--immediat refusé : {motif}.")
                return 2
            if pseudos and (motif := refus_bronze(spark, immediat)):
                print(f"Effacement refusé, rien n'a été supprimé : {motif}.")
                return 2
            return purger(spark, personnes, pseudos, retention_heures, immediat, debut)
    finally:
        personnes.unpersist()


def purger(spark: SparkSession, personnes: DataFrame, pseudos: list[str], retention_heures: int, immediat: bool,
           debut: float) -> int:
    """Étapes 1 à 7 de l'en-tête, une fois les conditions vérifiées par effacer()."""
    supprimees: dict[str, int] = {}
    nb_postes = nb_publiees = nb_fichiers = restantes = 0
    identifiants = None
    chemins, points_supprimes, consignes, echecs = [], [], [], []
    if pseudos:
        cles = cles_effacees(spark, personnes).persist()
        try:
            identifiants = identifiants_effaces(spark)
            for couche, table, reglage, condition, source in etapes(spark, personnes, cles, identifiants):
                if c.existe(spark, couche, table, reglage):
                    supprimees[nom_complet(couche, table, reglage)] = supprimer(spark, couche, table, reglage, condition, source)
            nb_postes = liberer_postes(spark, personnes)
            nb_publiees = retirer_publiees(pseudos)
            touchees = [(couche, table, reglage) for couche, table, reglage, *_ in etapes(spark, personnes, cles, identifiants)]
            touchees.append(TITULAIRES[:2] + ("v1",))
            chemins = sorted({c.chemin(couche, table, reglage) for couche, table, reglage in touchees
                              if c.existe(spark, couche, table, reglage)})
            for chemin in chemins:
                nb_fichiers += vacuum(spark, chemin, retention_heures)
            restantes = sum(compter(spark, couche, table, reglage, condition, source)
                            for couche, table, reglage, condition, source in etapes(spark, personnes, cles, identifiants)
                            if c.existe(spark, couche, table, reglage))
            if c.existe(spark, *TITULAIRES[:2]):
                restantes += compter(spark, *TITULAIRES[:2], "v1", f"t.{TITULAIRES[2]} = s.employe_pseudo", personnes)
        finally:
            cles.unpersist()
        points_supprimes, consignes, echecs = oublier_score(tenus=immediat)  # après gold.profils, déjà purgé
    par_couche = {couche: sum(n for nom, n in supprimees.items() if nom.startswith(couche + ".")) for couche in ("bronze", "silver", "gold")}
    mesures = {
        "nb_personnes": len(pseudos), "nb_lignes": sum(supprimees.values()),
        **{f"nb_lignes_{couche}": n for couche, n in par_couche.items()},
        "nb_postes_liberes": nb_postes, "nb_alertes_publiees": nb_publiees, "nb_tables": len(chemins),
        "nb_fichiers_retires": nb_fichiers, "nb_restantes": restantes, "retention_heures": retention_heures,
        "bronze_rh": int(identifiants is not None or not pseudos), "nb_points_score_supprimes": len(points_supprimes),
        "duree_s": {"valeur": round(time.monotonic() - debut, 1), "decimales": 1, "unite": "s"},
    }
    config.ecrire_mesures("effacement", {f"effacement_{cle}": valeur for cle, valeur in mesures.items()})
    for nom, nombre in supprimees.items():
        if nombre:
            print(f"{nom} : {nombre} lignes supprimées")
    print(f"Effacement : {len(pseudos)} personnes au registre, {mesures['nb_lignes']} lignes supprimées, {nb_postes} postes "
          f"libérés, {nb_publiees} alertes publiées retirées, {nb_fichiers} fichiers retirés par VACUUM "
          f"(rétention {retention_heures} h).")
    for point in points_supprimes:
        print(f"Point de reprise {point} supprimé : la requête score repartira de gold.profils, déjà sans la personne.")
    if pseudos:
        print("À faire ensuite : relancer Gold puis la publication" + "".join(f" ; {consigne}" for consigne in consignes))
    for echec in echecs:
        print(f"Point de reprise de la requête score : {echec}.")
    if identifiants is None and pseudos:
        print("bronze.cdc_rh et bronze.postes non nettoyées : VIGIE_CLE_REGISTRE absente de l'environnement.")
        return 2
    if restantes:
        print(f"Vérification fausse : {restantes} lignes portent encore une personne effacée.")
        return 2
    return 2 if echecs else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Retire du lac les lignes des personnes inscrites au registre des effacements.")
    # « --immediat » seul, ou « --immediat=oui » tel que l'écrit le lanceur de travaux (conf/travaux.json).
    parser.add_argument("--immediat", nargs="?", const="oui", default="non", choices=("oui", "non"),
                        help="VACUUM sans délai (démonstration) ; refusé si un flux tourne, si un point de reprise est "
                             "tenu ailleurs ou si Silver n'a pas encore lu tout Bronze")
    args = parser.parse_args(argv)
    args.immediat = args.immediat == "oui"
    try:
        with c.verrou("effacement"):
            return effacer(c.session("effacement"), 0 if args.immediat else RETENTION_NORMALE)
    except c.Occupe:
        print("Un autre effacement est en cours.")
        return 2


if __name__ == "__main__":
    sys.exit(main())
