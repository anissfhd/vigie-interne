"""Maintenance du lac : durées de conservation, compactage (OPTIMIZE) puis VACUUM de chaque table Delta.

Lancement : python -m vigie.traitements.maintenance                       (VACUUM : fichiers retirés depuis 7 jours)
            python -m vigie.traitements.maintenance --retention-heures 0  (démonstration ; conditions plus bas)

Durées de conservation (restitution.md 8.4). Pour les données d'activité, l'âge se compte en temps métier : la date de
référence est l'événement le plus récent de silver.activites, pas l'horloge du serveur (les données CERT datent de 2010).
  - Bronze : 12 mois après l'ingestion ; Silver et tables tirées des journaux : 12 mois ; quarantaine : 3 mois après le
    rejet ; agrégats (cube, indicateurs) : 24 mois ;
  - alertes : 12 mois ; une alerte écartée par un analyste : 2 mois après la décision ; une alerte en examen ou confirmée
    est gardée jusqu'à la fin de la procédure.
VIGIE_PURGE=compter (valeur du projet) compte seulement les lignes trop anciennes, car le rejeu Kappa a besoin de tout
l'historique ; VIGIE_PURGE=appliquer les supprime. OPTIMIZE regroupe les petits fichiers des micro-lots ; VACUUM retire
les fichiers qu'aucune version récente n'utilise plus, dont ceux des lignes effacées.

Une rétention sous 7 jours retire aussitôt les fichiers des anciennes versions : une requête qui ne les a pas encore lues
échouerait ensuite (FileNotFoundException). Elle n'est donc acceptée que flux arrêtés, verrous de tous les points de
reprise tenus jusqu'à la fin, et Silver à jour de Bronze (refus_vacuum_court, partagé avec l'effacement immédiat). La
requête score, qui lit Silver, n'est pas vérifiée ici : l'effacement immédiat supprime ses points de reprise ; après une
maintenance à 0 h, si elle n'avait pas fini de lire Silver, la réamorcer (python -m vigie.traitements.score --amorcer).
"""
from __future__ import annotations

import argparse
import calendar
import os
import sys
import time
from contextlib import ExitStack
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vigie import config
from vigie.traitements import commun as c

RETENTION_NORMALE = 168  # heures : en dessous, Delta refuse VACUUM sauf contrôle désactivé (lecteurs en cours)
CONTROLE_RETENTION = "spark.databricks.delta.retentionDurationCheck.enabled"
PARALLELISME = "spark.sql.sources.parallelPartitionDiscovery.parallelism"
# (couche, table) -> (colonne de date, mois gardés, référence). Référence « metier » : dernier événement de silver.activites ;
# « table » : plus grande valeur de la colonne dans la table elle-même (temps d'ingestion ou de rejet).
CONSERVATION = {
    ("bronze", "activites"): ("jour_ingestion", 12, "table"),
    ("bronze", "cdc_rh"): ("jour_ingestion", 12, "table"),
    ("bronze", "postes"): ("jour_ingestion", 12, "table"),
    ("silver", "activites"): ("horodatage", 12, "metier"),
    ("silver", "quarantaine"): ("jour_rejet", 3, "table"),
    ("silver", "employes"): ("valide_au", 12, "metier"),        # versions closes depuis plus de 12 mois
    ("silver", "habilitations"): ("valide_au", 12, "metier"),
    ("gold", "variables"): ("horodatage", 12, "metier"),
    ("gold", "scores"): ("horodatage", 12, "metier"),
    ("gold", "signaux"): ("horodatage", 12, "metier"),
    ("gold", "scores_flux"): ("horodatage", 12, "metier"),
    ("gold", "signaux_flux"): ("horodatage", 12, "metier"),
    ("gold", "fait_activites"): ("horodatage", 12, "metier"),
    ("gold", "cube_activite"): ("mois", 24, "metier"),
    ("gold", "indicateurs_jour"): ("jour", 24, "metier"),
}
ALERTES = {("gold", "alertes"), ("gold", "alertes_flux"), ("gold", "fait_alertes")}  # 12 mois, selon la décision
MOIS_ALERTES, MOIS_ECARTEE = 12, 2
DECISIONS = ("SELECT DISTINCT ON (id_alerte) id_alerte, statut, decide_le FROM enquete.decisions "
             "ORDER BY id_alerte, decide_le DESC")
# Positions traitées par un point de reprise de Silver, d'après ses bilans (id_requete : identifiant de son dossier).
TRAITEES = """
SELECT j.cle, max(j.valeur::bigint)
FROM supervision.bilans_lots b, jsonb_each_text(b.offsets_fin) AS j(cle, valeur)
WHERE b.id_requete = %s AND b.source = ANY(%s)
GROUP BY j.cle"""


# --- Outils partagés avec l'effacement ----------------------------------------------------------------------------------

def flux_actifs() -> list[str]:
    """Requêtes continues qui ont donné signe de vie depuis 5 minutes : un VACUUM immédiat leur retirerait des fichiers."""
    if not config.suivi_actif():
        return []
    return [nom for (nom,) in c.executer(
        "analytics", "SELECT flux FROM supervision.flux_etat WHERE etat = 'actif' AND battement_le > now() - interval '5 minutes'")]


def verrous_des_flux() -> tuple[str, ...]:
    """Verrou du point de reprise de chaque requête continue, pour les deux réglages : ceux que prennent le flux, les
    travaux bronze et silver, et le rattrapage de score."""
    from vigie.traitements import flux

    return tuple(dict.fromkeys(flux.nom_verrou(requete, reglage) for groupe in flux.GROUPES
                               for requete in flux.REQUETES[groupe] for reglage in ("v1", "v2")))


def deja_lance(point: Path) -> bool:
    """Spark a déjà prévu au moins un lot dans ce point de reprise (même règle que score.deja_lance). Sinon, la requête
    partira de la version courante de sa table : aucun fichier ancien ne lui manquera."""
    offsets = point / "offsets"
    return offsets.is_dir() and any(f.name.isdigit() for f in offsets.iterdir())


def en_attente(cibles: dict[str, int], traitees: dict[str, int]) -> int:
    """Messages d'une table qu'un lecteur n'a pas encore traités. `cibles` : prochaine position de chaque partition dans
    la table (commun.positions) ; `traitees` : prochaine position que le lecteur lira, mêmes clés « topic|partition »."""
    return sum(fin - traitees.get(cle, 0) for cle, fin in cibles.items() if traitees.get(cle, 0) < fin)


def silver_en_retard(spark: SparkSession) -> dict[tuple[str, str], int]:
    """{(requête Silver, réglage) : messages de Bronze qu'elle n'a pas encore traités}, pour chaque point de reprise qui
    lit Bronze et a déjà servi. Ce qu'il a traité se lit dans ses bilans (supervision.bilans_lots), qui portent
    l'identifiant de son dossier : les lectures depuis Kafka (rejeu Kappa) ne comptent pas. Vide sans suivi."""
    from vigie.traitements import silver

    if not config.suivi_actif():
        return {}
    retards = {}
    for nom in silver.REQUETES:
        table = silver.TABLES_BRONZE[nom]
        if not c.existe(spark, "bronze", table):
            continue
        cibles = None
        for reglage in ("v1", "v2") if nom == "silver_activites" else ("v1",):
            point = silver.point_de_reprise(nom, reglage, "bronze")
            if not deja_lance(Path(point)):
                continue
            if cibles is None:
                cibles = c.positions(c.lire(spark, "bronze", table))
                if nom == "silver_rh":  # silver_rh ignore les messages des autres topics : ils ne seront jamais traités
                    cibles = {cle: fin for cle, fin in cibles.items() if cle.rsplit("|", 1)[0] in silver.TOPICS_RH}
            lignes = c.executer("analytics", TRAITEES, (silver.lire_id_requete(spark, point), list(silver.SOURCES[nom])))
            manque = en_attente(cibles, {cle: int(fin) for cle, fin in lignes})
            if manque:
                retards[nom, reglage] = manque
    return retards


def ordre_silver(retards: dict[tuple[str, str], int]) -> str:
    """Motif du refus quand Silver est en retard, et quoi lancer d'abord : un travail silver par réglage des activités en
    retard. Les requêtes RH et postes ne dépendent pas du réglage : n'importe quel travail silver les rattrape."""
    details = ", ".join(f"{nom} ({reglage}) : {nombre} message(s)" if nom == "silver_activites" else f"{nom} : {nombre} message(s)"
                        for (nom, reglage), nombre in sorted(retards.items()))
    reglages = sorted({reglage for nom, reglage in retards if nom == "silver_activites"})
    travaux = [f"« ./vigie.sh travail silver reglage={reglage} »" for reglage in reglages] or ["« ./vigie.sh travail silver »"]
    return f"Silver n'a pas encore lu tout Bronze ({details}) ; lancer d'abord {' puis '.join(travaux)}"


def refus_vacuum_court(spark: SparkSession, pile: ExitStack) -> str | None:
    """Conditions d'un VACUUM à moins de RETENTION_NORMALE, qui retire aussitôt les fichiers des anciennes versions.

    Aucun flux ne bat ; le verrou du point de reprise de chaque requête continue est pris et tenu dans `pile` jusqu'à la
    fin du travail (ni le flux, ni un travail bronze ou silver, ni un rattrapage ne repart entre-temps) ; aucune requête
    Silver n'a de retard sur Bronze. Rend None si tout est réuni, sinon le motif du refus, avec ce qu'il faut faire.
    """
    if actifs := flux_actifs():
        return f"flux encore actifs ({', '.join(actifs)}) : les arrêter d'abord"
    for nom in verrous_des_flux():
        try:
            pile.enter_context(c.verrou(nom))
        except c.Occupe:
            return (f"point de reprise {nom} tenu par un autre programme (flux, travail bronze ou silver, rattrapage de "
                    "score) : attendre sa fin ou l'arrêter")
    if retards := silver_en_retard(spark):
        return ordre_silver(retards)
    return None


def vacuum(spark: SparkSession, chemin: str, retention_heures: int) -> int:
    """VACUUM d'une table : retire les fichiers inutilisés depuis plus de `retention_heures`. Rend leur nombre.

    VACUUM liste les fichiers en autant de tâches que spark.sql.sources.parallelPartitionDiscovery.parallelism, soit
    10 000 par défaut : sur une seule machine, chaque VACUUM durait alors une minute pour quelques fichiers. Le temps de
    la commande, ce nombre est ramené à celui des cœurs.
    """
    reglages = {PARALLELISME: str(max(2, spark.sparkContext.defaultParallelism))}
    if retention_heures < RETENTION_NORMALE:
        reglages[CONTROLE_RETENTION] = "false"
    anciens = {cle: spark.conf.get(cle, None) for cle in reglages}
    for cle, valeur in reglages.items():
        spark.conf.set(cle, valeur)
    try:
        nombre = spark.sql(f"VACUUM delta.`{chemin}` RETAIN {int(retention_heures)} HOURS DRY RUN").count()
        spark.sql(f"VACUUM delta.`{chemin}` RETAIN {int(retention_heures)} HOURS").collect()
        return nombre
    finally:
        for cle, valeur in anciens.items():
            if valeur is None:
                spark.conf.unset(cle)
            else:
                spark.conf.set(cle, valeur)


def tables_existantes(spark: SparkSession) -> list[tuple[str, str, str]]:
    """(couche, table, réglage) de chaque table Delta présente dans le lac, variantes _v2 comprises."""
    sortie = []
    for couche, table in c.schemas.TABLES:
        reglages = ("v1", "v2") if (couche, table) in c.schemas.SELON_REGLAGE else ("v1",)
        sortie += [(couche, table, r) for r in reglages if c.existe(spark, couche, table, r)]
    return sortie


def fichiers(spark: SparkSession, chemin: str) -> tuple[int, int]:
    """Fichiers de données présents sur le stockage (hors _delta_log), y compris ceux que la table n'utilise plus."""
    jvm = spark.sparkContext._jvm
    racine = jvm.org.apache.hadoop.fs.Path(chemin)
    systeme = racine.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if not systeme.exists(racine):
        return 0, 0
    nombre = octets = 0
    curseur = systeme.listFiles(racine, True)
    while curseur.hasNext():
        statut = curseur.next()
        nom = statut.getPath().toString()
        if "/_delta_log/" in nom or nom.endswith(".crc"):
            continue
        nombre += 1
        octets += statut.getLen()
    return nombre, octets


def fichiers_actifs(spark: SparkSession, chemin: str) -> int:
    """Fichiers de la version courante de la table."""
    return int(spark.sql(f"DESCRIBE DETAIL delta.`{chemin}`").first()["numFiles"])


# --- Conservation -------------------------------------------------------------------------------------------------------

def reculer(jour: date, mois: int) -> date:
    """Même jour, `mois` mois plus tôt (le 31 devient le dernier jour d'un mois plus court)."""
    rang = jour.year * 12 + jour.month - 1 - mois
    annee, numero = divmod(rang, 12)
    return date(annee, numero + 1, min(jour.day, calendar.monthrange(annee, numero + 1)[1]))


def mode_purge() -> str:
    mode = os.environ.get("VIGIE_PURGE", "compter")
    if mode not in ("compter", "appliquer"):
        raise RuntimeError(f"VIGIE_PURGE vaut « {mode} » : attendu compter ou appliquer")
    return mode


def reference_metier(spark: SparkSession) -> date | None:
    """Jour du dernier événement de silver.activites (réglage en service), base des âges en temps métier."""
    reglage = c.version_active("traitements")
    if not c.existe(spark, "silver", "activites", reglage):
        return None
    return c.lire(spark, "silver", "activites", reglage).agg(F.to_date(F.max("horodatage"))).first()[0]


def decisions(spark: SparkSession) -> DataFrame:
    """Dernière décision de chaque alerte examinée (base analytics). Vide sans suivi."""
    lignes = c.executer("analytics", DECISIONS) if config.suivi_actif() else []
    return spark.createDataFrame([tuple(ligne) for ligne in lignes], "id_alerte STRING, _statut STRING, _decide_le TIMESTAMP")


def lignes_trop_anciennes(spark: SparkSession, couche: str, table: str, reglage: str, metier: date | None,
                          examinees: DataFrame) -> tuple[DataFrame | None, F.Column | None]:
    """(lignes à purger, condition simple) ; (None, None) si aucune règle ne s'applique ou si la référence manque."""
    df = c.lire(spark, couche, table, reglage)
    if (couche, table) in ALERTES:
        if metier is None:
            return None, None
        jointes = df.join(F.broadcast(examinees), "id_alerte", "left")
        ecartee = (F.col("_statut") == "ecartee") & (F.col("_decide_le") < F.add_months(F.current_timestamp(), -MOIS_ECARTEE))
        sans_decision = F.col("_statut").isNull() & (F.col("jour") < F.lit(reculer(metier, MOIS_ALERTES)))
        return jointes.where(ecartee | sans_decision).select("id_alerte").distinct(), None
    if (couche, table) not in CONSERVATION:
        return None, None
    colonne, mois, reference = CONSERVATION[(couche, table)]
    base = metier if reference == "metier" else df.agg(F.to_date(F.max(colonne))).first()[0]
    if base is None:
        return None, None
    condition = F.col(colonne) < F.lit(reculer(base, mois))
    return df.where(condition), condition


def purger(spark: SparkSession, couche: str, table: str, reglage: str, metier: date | None, examinees: DataFrame,
           appliquer: bool) -> tuple[int, int]:
    """(lignes trop anciennes, lignes supprimées). Les alertes passent par MERGE : aucun identifiant dans le journal."""
    from delta.tables import DeltaTable

    a_purger, condition = lignes_trop_anciennes(spark, couche, table, reglage, metier, examinees)
    if a_purger is None:
        return 0, 0
    nombre = a_purger.count()
    if not (appliquer and nombre):
        return nombre, 0
    cible = DeltaTable.forPath(spark, c.chemin(couche, table, reglage))
    if condition is not None:
        cible.delete(condition)
    else:
        source = spark.createDataFrame([(ligne[0],) for ligne in a_purger.collect()], "id_alerte STRING")
        cible.alias("t").merge(source.alias("s"), "t.id_alerte = s.id_alerte").whenMatchedDelete().execute()
    return nombre, nombre


# --- Travail ------------------------------------------------------------------------------------------------------------

def entretenir(spark: SparkSession, retention_heures: int) -> int:
    with ExitStack() as verrous:  # rétention courte : verrous de tous les points de reprise, tenus jusqu'à la fin
        if retention_heures < RETENTION_NORMALE and (motif := refus_vacuum_court(spark, verrous)):
            print(f"Rétention de {retention_heures} h refusée : {motif}.")
            return 2
        return entretenir_tables(spark, retention_heures)


def entretenir_tables(spark: SparkSession, retention_heures: int) -> int:
    debut = time.monotonic()
    mode = mode_purge()
    metier = reference_metier(spark)
    examinees = decisions(spark).persist()
    totaux = dict.fromkeys(("fichiers_avant", "fichiers_apres", "fichiers_actifs_avant", "fichiers_actifs_apres",
                            "octets_avant", "octets_apres", "lignes_trop_anciennes", "lignes_purgees", "fichiers_vacuum"), 0)
    par_couche = {"bronze": 0, "silver": 0, "gold": 0}
    echecs = []
    tables = tables_existantes(spark)
    try:
        for couche, table, reglage in tables:
            chemin = c.chemin(couche, table, reglage)
            nom = f"{couche}.{table}{c.suffixe(couche, table, reglage)}"
            try:
                nombre, octets = fichiers(spark, chemin)
                totaux["fichiers_avant"] += nombre
                totaux["octets_avant"] += octets
                totaux["fichiers_actifs_avant"] += fichiers_actifs(spark, chemin)
                anciennes, purgees = purger(spark, couche, table, reglage, metier, examinees, mode == "appliquer")
                totaux["lignes_trop_anciennes"] += anciennes
                totaux["lignes_purgees"] += purgees
                spark.sql(f"OPTIMIZE delta.`{chemin}`").collect()
                totaux["fichiers_vacuum"] += vacuum(spark, chemin, retention_heures)
                nombre, octets = fichiers(spark, chemin)
                totaux["fichiers_apres"] += nombre
                totaux["octets_apres"] += octets
                par_couche[couche] += octets
                totaux["fichiers_actifs_apres"] += fichiers_actifs(spark, chemin)
                if anciennes:
                    print(f"{nom} : {anciennes} lignes au-delà de la durée de conservation"
                          + (", supprimées" if purgees else " (VIGIE_PURGE=compter : gardées)"))
            except Exception as erreur:  # une table en échec n'empêche pas d'entretenir les autres
                echecs.append(nom)
                print(f"{nom} : maintenance en échec ({type(erreur).__name__} : {erreur})")
    finally:
        examinees.unpersist()
    mesures = {**totaux, **{f"octets_{couche}": n for couche, n in par_couche.items()},
               "nb_tables": len(tables), "nb_echecs": len(echecs), "purge_appliquee": int(mode == "appliquer"),
               "retention_heures": retention_heures,
               "duree_s": {"valeur": round(time.monotonic() - debut, 1), "decimales": 1, "unite": "s"}}
    config.ecrire_mesures("maintenance", {f"maintenance_{cle}": valeur for cle, valeur in mesures.items()})
    print(f"Maintenance : {len(tables)} tables, fichiers {totaux['fichiers_avant']} -> {totaux['fichiers_apres']}, "
          f"{totaux['lignes_trop_anciennes']} lignes trop anciennes, {totaux['lignes_purgees']} supprimées.")
    return 2 if echecs else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Conservation, OPTIMIZE et VACUUM de toutes les tables du lac.")
    parser.add_argument("--retention-heures", type=int, default=RETENTION_NORMALE,
                        help="âge minimal d'un fichier inutilisé avant VACUUM (168 par défaut ; 0 pour une démonstration)")
    args = parser.parse_args(argv)
    if args.retention_heures < 0:
        parser.error("la rétention ne peut pas être négative")
    try:
        with c.verrou("maintenance"):
            return entretenir(c.session("maintenance"), args.retention_heures)
    except c.Occupe:
        print("Une autre maintenance est en cours.")
        return 2


if __name__ == "__main__":
    sys.exit(main())
