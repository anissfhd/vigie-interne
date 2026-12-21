"""Gold, étoile : quatre dimensions, deux faits, le cube département × type d'activité × mois et les indicateurs du jour.

Lancement : python -m vigie.traitements.gold --reglage v1   (sans --reglage : le réglage en service)

- Gold lit silver.activites à la version jugée par la porte qualité (dernier verdict « conforme » ou « derogation » du
  réglage) : un lot arrivé après le jugement n'entre pas dans Gold. Si les commits suivants ne font que retirer des
  lignes (effacement, purge) ou regrouper des fichiers, la dernière version est lue : elle ne contient rien de non jugé.
  Sans suivi (tests sans PostgreSQL) : la dernière version.
- Les lignes des personnes inscrites au registre des effacements sont ignorées partout.
- Toutes les tables sont calculées puis contrôlées (G1 à G6 de la conception) AVANT la première écriture. Si un contrôle
  échoue, rien n'est écrit, l'ancienne étoile reste en place et le programme rend 2.
- Chaque écriture porte la même étiquette « gold|réglage|exécution » dans le journal Delta : la publication vérifie ainsi
  que les tables qu'elle copie viennent toutes du même calcul.
- Le cube et les indicateurs ne comptent que l'historique rejoué (origine « rejeu ») : les événements inventés par le
  générateur de démonstration restent dans les faits, jamais dans les agrégats.
"""
from __future__ import annotations

import argparse
import calendar
import sys
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from vigie import config
from vigie.profil import REGLAGES
from vigie.pseudo import PSEUDO_INCONNU
from vigie.traitements import commun as c

INCONNU = -1               # clé de substitution du membre inconnu, dans dim_employe et dim_poste
PETIT_GROUPE = 5           # moins de 5 personnes : fonction ou département regroupé, cellule du cube masquée
PART_INCONNUS_MAX = 0.001  # G4 : au plus 0,1 % d'événements sans version d'employé connue
JOURS = ("lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche")
# (activite_id, type_evenement, journal, famille, est_fermeture) : les cinq types d'événement du contrat
ACTIVITES = (
    (1, "connexion", "connexions", "connexion", False),
    (2, "deconnexion", "connexions", "connexion", True),
    (3, "branchement_usb", "usb", "usb", False),
    (4, "retrait_usb", "usb", "usb", True),
    (5, "copie_fichier", "fichiers", "fichier", False),
)
AXES = ("mois", "departement", "type_evenement")  # l'ordre fixe niveau_agregat : 4 × mois + 2 × département + type
MESURES_CUBE = ("nb_employes", "nb_employes_signales", "nb_evenements", "nb_hors_horaires", "nb_signaux")
ETIQUETTE = "spark.databricks.delta.commitInfo.userMetadata"
TABLES_DU_REGLAGE = ("dim_temps", "fait_activites", "fait_alertes", "cube_activite", "indicateurs_jour")
GARDER = StorageLevel.MEMORY_AND_DISK
RETRAITS = {"DELETE", "OPTIMIZE", "VACUUM START", "VACUUM END"}  # opérations Delta qui n'ajoutent aucune ligne


class Refus(RuntimeError):
    """Une condition de départ manque (table absente, aucun verdict favorable) : le travail rend 2 sans rien écrire."""


# --- Entrées ------------------------------------------------------------------------------------------------------------

def version_jugee(reglage: str) -> int | None:
    """Version de silver.activites jugée par le dernier verdict favorable de la porte. None sans suivi : dernière version."""
    if not config.suivi_actif():
        return None
    lignes = c.executer(
        "analytics", "SELECT version_silver FROM supervision.verdicts_qualite WHERE reglage = %s "
                     "AND code IN ('conforme', 'derogation') AND version_silver IS NOT NULL ORDER BY rendu_le DESC LIMIT 1",
        (reglage,))
    if not lignes:
        raise Refus(f"aucun verdict favorable de la porte qualité pour {reglage} : Gold n'est pas recalculé")
    return int(lignes[0][0])


def retrait_seulement(operation: str, metriques: dict | None) -> bool:
    """Vrai pour un commit Delta qui n'apporte aucune ligne : suppression (effacement, purge de conservation), MERGE qui
    ne fait que supprimer, OPTIMIZE ou VACUUM. Sans les nombres du MERGE, on ne sait pas : réponse prudente, faux."""
    if operation in RETRAITS:
        return True
    if operation == "MERGE":
        m = metriques or {}
        return all(m.get(cle) == "0" for cle in ("numTargetRowsInserted", "numTargetRowsUpdated"))
    return False


def version_a_lire(spark: SparkSession, reglage: str, jugee: int) -> int:
    """La version jugée, ou la dernière si tous les commits qui la suivent sont des retraits (retrait_seulement).

    Ces commits n'ajoutent aucune ligne non jugée. Après un effacement immédiat, la version jugée n'est même plus
    lisible (VACUUM a retiré ses fichiers) : sans cette règle, Gold attendrait un nouveau lot pour être recalculé.
    """
    suivants = (spark.sql(f"DESCRIBE HISTORY delta.`{c.chemin('silver', 'activites', reglage)}`")
                .where(F.col("version") > jugee).select("version", "operation", "operationMetrics").collect())
    if all(retrait_seulement(ligne["operation"], ligne["operationMetrics"]) for ligne in suivants):
        return max([jugee] + [ligne["version"] for ligne in suivants])
    return jugee


def effaces(spark: SparkSession) -> DataFrame:
    """Registre des effacements ; vide dans les tests sans PostgreSQL."""
    if config.suivi_actif():
        return c.effaces(spark)
    return spark.createDataFrame([], "employe_pseudo STRING")


def sans_effaces(df: DataFrame, registre: DataFrame, colonne: str = "employe_pseudo") -> DataFrame:
    """Retire les lignes dont `colonne` porte un pseudonyme inscrit au registre des effacements."""
    return df.join(F.broadcast(registre.select(F.col("employe_pseudo").alias(colonne))), colonne, "left_anti")


def lire_ou_vide(spark: SparkSession, couche: str, table: str, reglage: str = "v1") -> DataFrame:
    """Table du lac, ou table vide avec ses colonnes si elle n'existe pas encore (avant la première notation)."""
    if c.existe(spark, couche, table, reglage):
        return c.lire(spark, couche, table, reglage)
    return spark.createDataFrame([], c.schemas.TABLES[(couche, table)][0])


# --- Dimensions ---------------------------------------------------------------------------------------------------------

def jour_semaine(t: F.Column) -> F.Column:
    """1 = lundi … 7 = dimanche, comme isoweekday et comme silver.activites (dayofweek de Spark : 1 = dimanche)."""
    return (F.dayofweek(t) + 5) % 7 + 1


def dim_temps(spark: SparkSession, activites: DataFrame, reglage: str) -> DataFrame:
    """Une ligne par heure, du 1er janvier de la première année des données au 31 décembre de la dernière.

    est_ouvree suit les heures ouvrées du réglage (v1 : 8 h-18 h, v2 : 7 h-20 h), d'où une table par réglage.
    """
    bornes = activites.agg(F.year(F.min("horodatage")).alias("debut"), F.year(F.max("horodatage")).alias("fin")).first()
    if bornes["debut"] is None:
        raise Refus("silver.activites est vide à la version jugée")
    debut = calendar.timegm((bornes["debut"], 1, 1, 0, 0, 0))
    nb_heures = (calendar.timegm((bornes["fin"] + 1, 1, 1, 0, 0, 0)) - debut) // 3600
    heures = REGLAGES[reglage]
    t = F.col("debut_heure")
    js = jour_semaine(t)
    return (spark.range(nb_heures)
            .select(F.timestamp_seconds(F.lit(debut) + F.col("id") * 3600).alias("debut_heure"))
            .select(
                F.date_format(t, "yyyyMMddHH").cast("int").alias("temps_id"),
                F.to_date(t).alias("jour"),
                F.hour(t).alias("heure"),
                js.alias("jour_semaine"),
                F.concat_ws(" ", js.cast("string"), F.element_at(F.array(*[F.lit(j) for j in JOURS]), js)).alias("jour_libelle"),
                F.to_date(F.date_trunc("week", t)).alias("semaine"),
                F.trunc(F.to_date(t), "month").alias("mois"),
                F.concat(F.year(t).cast("string"), F.lit("-T"), F.quarter(t).cast("string")).alias("trimestre"),
                F.year(t).alias("annee"),
                (js >= 6).alias("week_end"),
                ((js <= 5) & (F.hour(t) >= heures["debut"]) & (F.hour(t) < heures["fin"])).alias("est_ouvree")))


def regrouper(df: DataFrame, colonne: str, petit: str, vide: str = "NON_RENSEIGNE") -> DataFrame:
    """Valeur vide -> `vide`, puis valeur portée par moins de PETIT_GROUPE personnes -> `petit`.

    Une fonction tenue par une seule personne la désigne : la regrouper évite qu'un tableau la montre. Les valeurs nulles
    sont remplacées AVANT le cube, où NULL veut dire « tous ».
    """
    brute = F.col(colonne)
    valeur = F.coalesce(F.when(F.trim(brute) != "", brute), F.lit(vide))
    personnes = F.size(F.collect_set("employe_pseudo").over(Window.partitionBy(valeur)))
    return df.withColumn(colonne, F.when(personnes >= PETIT_GROUPE, valeur).otherwise(F.lit(petit)))


def dim_employe(employes: DataFrame) -> DataFrame:
    """Une ligne par version de silver.employes (historique lent de type 2), plus le membre INCONNU (-1).

    employe_sk = xxhash64(employe_pseudo, valide_du) : la même version garde la même clé d'un calcul à l'autre, donc les
    faits v1 et v2 retrouvent toujours leur ligne dans cette dimension commune aux deux réglages.
    """
    versions = employes.withColumnRenamed("fonction", "role_metier")
    for colonne, petit in (("role_metier", "AUTRE"), ("departement", "AUTRES"), ("unite_fonctionnelle", "AUTRES")):
        versions = regrouper(versions, colonne, petit)
    connues = versions.select(
        F.xxhash64("employe_pseudo", "valide_du").alias("employe_sk"), "employe_pseudo", "role_metier", "departement",
        "unite_fonctionnelle", "statut", "valide_du", "valide_au", "est_courant")
    inconnu = employes.sparkSession.range(1).select(
        F.lit(INCONNU).cast("bigint").alias("employe_sk"), F.lit(PSEUDO_INCONNU).alias("employe_pseudo"),
        F.lit("INCONNU").alias("role_metier"), F.lit("INCONNU").alias("departement"),
        F.lit("INCONNU").alias("unite_fonctionnelle"), F.lit("inconnu").alias("statut"),
        F.lit("1900-01-01 00:00:00").cast("timestamp").alias("valide_du"),
        F.lit(c.FIN_DES_TEMPS).cast("timestamp").alias("valide_au"), F.lit(True).alias("est_courant"))
    return connues.unionByName(inconnu)


def dim_poste(postes: DataFrame) -> DataFrame:
    """Un poste par ligne, dans son dernier état, SANS son titulaire : un poste attribué désigne une personne."""
    dernier = F.struct("date_effet", "kafka_offset")
    connus = (postes.groupBy("poste").agg(F.max_by("type_poste", dernier).alias("type_poste"))
              .select(F.xxhash64("poste").alias("poste_sk"), "poste", "type_poste"))
    inconnu = postes.sparkSession.range(1).select(
        F.lit(INCONNU).cast("bigint").alias("poste_sk"), F.lit("INCONNU").alias("poste"), F.lit("inconnu").alias("type_poste"))
    return connus.unionByName(inconnu)


def dim_activite(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(list(ACTIVITES), c.schemas.TABLES[("gold", "dim_activite")][0])


# --- Faits --------------------------------------------------------------------------------------------------------------

def avec_version(df: DataFrame, dim: DataFrame, instant: str) -> DataFrame:
    """Ajoute employe_sk et departement de la version de l'employé valable à `instant` (valide_du <= t < valide_au).

    Sans version connue à cette date : INCONNU (-1). Le nombre de lignes ne change pas si les versions sont disjointes (G6).
    """
    versions = dim.where(F.col("employe_sk") != INCONNU).select(
        F.col("employe_pseudo").alias("_v_pseudo"), F.col("employe_sk").alias("_v_sk"),
        F.col("departement").alias("_v_dep"), F.col("valide_du").alias("_v_du"), F.col("valide_au").alias("_v_au"))
    t = F.col(instant)
    condition = (F.col("employe_pseudo") == F.col("_v_pseudo")) & (t >= F.col("_v_du")) & (t < F.col("_v_au"))
    return (df.join(F.broadcast(versions), condition, "left")
            .withColumn("employe_sk", F.coalesce(F.col("_v_sk"), F.lit(INCONNU).cast("bigint")))
            .withColumn("departement", F.coalesce(F.col("_v_dep"), F.lit("INCONNU")))
            .drop("_v_pseudo", "_v_sk", "_v_dep", "_v_du", "_v_au"))


def enrichir(activites: DataFrame, dims: dict[str, DataFrame], signaux: DataFrame) -> DataFrame:
    """Un événement par ligne avec ses clés de dimension et est_signale. Garde aussi employe_pseudo, departement et jour,
    qui servent au cube et aux indicateurs mais ne sont pas écrits dans le fait."""
    postes = dims["dim_poste"].where(F.col("poste_sk") != INCONNU).select("poste", "poste_sk")
    types = dims["dim_activite"].select("type_evenement", "activite_id")
    marques = signaux.select("id_evenement").distinct().withColumn("est_signale", F.lit(True))
    return (avec_version(activites, dims["dim_employe"], "horodatage")
            .join(F.broadcast(postes), "poste", "left")
            .join(F.broadcast(types), "type_evenement", "left")
            .join(marques, "id_evenement", "left")
            .select(
                "id_evenement", "employe_pseudo", "departement", "type_evenement", "horodatage", "mois", "jour",
                "relation_poste", "hors_horaires", "extension", "origine", "employe_sk",
                F.date_format("horodatage", "yyyyMMddHH").cast("int").alias("temps_id"),
                F.coalesce(F.col("poste_sk"), F.lit(INCONNU).cast("bigint")).alias("poste_sk"),
                F.coalesce(F.col("activite_id"), F.lit(INCONNU)).alias("activite_id"),
                F.coalesce(F.col("est_signale"), F.lit(False)).alias("est_signale")))


def fait_alertes(alertes: DataFrame, dim: DataFrame) -> DataFrame:
    """Une alerte par ligne (un compte, un jour), rattachée à la version de l'employé valable au premier signal."""
    return (avec_version(alertes, dim, "premier_signal_le")
            .withColumn("temps_id", F.date_format("premier_signal_le", "yyyyMMddHH").cast("int")))


# --- Cube et masquage ---------------------------------------------------------------------------------------------------

def cube_brut(enrichis: DataFrame) -> list[dict]:
    """GROUP BY CUBE (mois, departement, type_evenement) sur l'historique rejoué, sans masquage, ramené au pilote.

    On agrège d'abord par employé : le comptage distinct devient léger. Au plus quelques milliers de cellules.
    """
    detail = (enrichis.where(F.col("origine") == "rejeu")
              .groupBy(F.trunc("jour", "month").alias("mois"), "departement", "type_evenement", "employe_pseudo")
              .agg(F.count("*").alias("nb_evenements"),
                   F.count(F.when(F.col("hors_horaires"), True)).alias("nb_hors_horaires"),
                   F.count(F.when(F.col("est_signale"), True)).alias("nb_signaux")))
    agrege = detail.cube(*AXES).agg(
        F.grouping_id().cast("int").alias("niveau_agregat"),
        F.countDistinct("employe_pseudo").alias("nb_employes"),
        F.countDistinct(F.when(F.col("nb_signaux") > 0, F.col("employe_pseudo"))).alias("nb_employes_signales"),
        F.sum("nb_evenements").alias("nb_evenements"),
        F.sum("nb_hors_horaires").alias("nb_hors_horaires"),
        F.sum("nb_signaux").alias("nb_signaux"))
    return [ligne.asDict() for ligne in agrege.collect()]


def _cle(cellule: dict) -> tuple:
    return tuple(cellule[axe] for axe in AXES)


def masquer(cellules: list[dict], seuil: int = PETIT_GROUPE) -> tuple[list[dict], int, int]:
    """Masque les cellules de moins de `seuil` employés, puis leur complément. Rend (cellules, primaires, complémentaires).

    Une ligne du cube est un total et les cellules qui le composent le long d'un axe. Si une seule de ces cellules est
    masquée et que le total est visible, une soustraction la révèle : on masque aussi la plus petite des autres
    (restitution.md 5.7), puis on recommence jusqu'à ce que plus rien ne change. Masquer, c'est mettre les cinq mesures à
    NULL. Limite connue : des combinaisons de plusieurs lignes peuvent encore donner des encadrements.
    """
    index = {_cle(cellule): cellule for cellule in cellules}
    lignes: dict[tuple, list[tuple]] = defaultdict(list)
    for cle in index:
        for rang in range(len(AXES)):
            if cle[rang] is not None:
                lignes[cle[:rang] + (None,) + cle[rang + 1:], rang].append(cle)
    primaires = {cle for cle, cellule in index.items() if cellule["nb_employes"] < seuil}
    masquees = set(primaires)
    ordre = sorted(lignes, key=lambda ligne: (ligne[1], repr(ligne[0])))  # même résultat à chaque calcul
    change = True
    while change:
        change = False
        for total, rang in ordre:
            if total in masquees or total not in index:
                continue  # total caché : pas de soustraction possible sur cette ligne
            membres = lignes[total, rang]
            if sum(membre in masquees for membre in membres) != 1:
                continue
            visibles = [membre for membre in membres if membre not in masquees]
            cible = min(visibles, key=lambda m: (index[m]["nb_employes"], index[m]["nb_evenements"], repr(m))) if visibles else total
            masquees.add(cible)
            change = True
    sortie = [{**cellule, "masque": cle in masquees, **({m: None for m in MESURES_CUBE} if cle in masquees else {})}
              for cle, cellule in index.items()]
    return sortie, len(primaires), len(masquees) - len(primaires)


def cube_final(spark: SparkSession, cellules: list[dict]) -> DataFrame:
    colonnes = c.schemas.TABLES[("gold", "cube_activite")][0]
    noms = spark.createDataFrame([], colonnes).columns
    return spark.createDataFrame([tuple(cellule[nom] for nom in noms) for cellule in cellules], colonnes)


# --- Indicateurs --------------------------------------------------------------------------------------------------------

def indicateurs(enrichis: DataFrame, alertes: DataFrame) -> DataFrame:
    """Une ligne par jour métier de l'historique rejoué."""
    def compter(condition: F.Column) -> F.Column:
        return F.count(F.when(condition, True))

    t = F.col("type_evenement")
    par_jour = enrichis.where(F.col("origine") == "rejeu").groupBy("jour").agg(
        F.count("*").alias("nb_evenements"),
        F.countDistinct("employe_pseudo").alias("nb_employes_actifs"),
        compter(F.col("hors_horaires")).alias("nb_hors_horaires"),
        compter(t == "branchement_usb").alias("nb_branchements_usb"),
        compter(t == "copie_fichier").alias("nb_copies"),
        compter((t == "connexion") & (F.col("relation_poste") == "autrui")).alias("nb_connexions_autrui"),
        compter(F.col("est_signale")).alias("nb_signaux"))
    par_alerte = alertes.where(F.col("origine") == "rejeu").groupBy("jour").agg(F.count("*").alias("nb_alertes"))
    zero = F.lit(0).cast("bigint")
    mesures = ("nb_evenements", "nb_employes_actifs", "nb_hors_horaires", "nb_branchements_usb", "nb_copies",
               "nb_connexions_autrui", "nb_signaux", "nb_alertes")
    return par_jour.join(par_alerte, "jour", "full").select("jour", *[F.coalesce(F.col(m), zero).alias(m) for m in mesures])


# --- Contrôles ----------------------------------------------------------------------------------------------------------

def versions_qui_se_chevauchent(dim: DataFrame) -> int:
    """Paires de versions d'un même employé qui se recouvrent, versions vides et clés en double (G6)."""
    colonnes = ("employe_pseudo", "employe_sk", "valide_du", "valide_au")
    a = dim.select(*[F.col(n).alias("a_" + n) for n in colonnes])
    b = dim.select(*[F.col(n).alias("b_" + n) for n in colonnes])
    paires = a.join(b, (F.col("a_employe_pseudo") == F.col("b_employe_pseudo")) & (F.col("a_employe_sk") < F.col("b_employe_sk"))
                    & (F.col("a_valide_du") < F.col("b_valide_au")) & (F.col("b_valide_du") < F.col("a_valide_au"))).count()
    vides = dim.where(F.col("valide_du") >= F.col("valide_au")).count()
    return paires + vides + dim.count() - dim.select("employe_sk").distinct().count()


def controler(nb_silver: int, enrichis: DataFrame, dims: dict[str, DataFrame], alertes: DataFrame,
              cellules: list[dict]) -> list[tuple[str, str, int]]:
    """Contrôles G1 à G6 : (code, libellé, nombre de lignes fautives). Rien n'est écrit si un nombre n'est pas nul.

    `cellules` : le cube AVANT masquage, dont toutes les mesures sont encore connues.
    """
    nb_faits = enrichis.count()
    nb_alertes = alertes.count()
    doublons = (nb_faits - enrichis.select("id_evenement").distinct().count()
                + nb_alertes - alertes.select("id_alerte").distinct().count())
    orphelins = sum(df.join(dims[nom].select(cle), cle, "left_anti").count() for df, cle, nom in (
        (enrichis, "temps_id", "dim_temps"), (enrichis, "employe_sk", "dim_employe"), (enrichis, "poste_sk", "dim_poste"),
        (enrichis, "activite_id", "dim_activite"), (alertes, "temps_id", "dim_temps"), (alertes, "employe_sk", "dim_employe")))
    inconnus = enrichis.where(F.col("employe_sk") == INCONNU).count()
    nb_rejeu = enrichis.where(F.col("origine") == "rejeu").count()
    total = sum(cellule["nb_evenements"] for cellule in cellules if cellule["niveau_agregat"] == 7)
    detail = sum(cellule["nb_evenements"] for cellule in cellules if cellule["niveau_agregat"] == 0)
    return [
        ("G1", "autant de faits que de lignes Silver lues", abs(nb_faits - nb_silver)),
        ("G2", "identifiants d'événement et d'alerte uniques", doublons),
        ("G3", "chaque clé de fait existe dans sa dimension", orphelins),
        ("G4", "au plus 0,1 % d'événements sans version d'employé", inconnus if inconnus > PART_INCONNUS_MAX * nb_faits else 0),
        ("G5", "cube : total et somme du détail égaux aux faits rejoués", abs(total - nb_rejeu) + abs(detail - nb_rejeu)),
        ("G6", "versions d'un employé disjointes", versions_qui_se_chevauchent(dims["dim_employe"])),
    ]


# --- Calcul complet -----------------------------------------------------------------------------------------------------

def ecrire_tout(spark: SparkSession, tables: dict[str, DataFrame], reglage: str, etiquette: str) -> dict[str, int]:
    """Écrit les tables dans l'ordre (dimensions d'abord), toutes avec la même étiquette dans le journal Delta."""
    spark.conf.set(ETIQUETTE, etiquette)
    try:
        return {nom: c.ecrire(df, "gold", nom, reglage) for nom, df in tables.items()}
    finally:
        spark.conf.unset(ETIQUETTE)


def construire(spark: SparkSession, reglage: str) -> int:
    debut = time.monotonic()
    for table in ("activites", "employes"):
        if not c.existe(spark, "silver", table, reglage):
            raise Refus(f"silver.{table} n'existe pas encore : lancer d'abord Silver")
    jugee = version_jugee(reglage)
    if jugee is None:
        jugee = version = c.version_actuelle(spark, "silver", "activites", reglage)
    else:
        version = version_a_lire(spark, reglage, jugee)
    registre = effaces(spark).persist(GARDER)
    lues = c.lire(spark, "silver", "activites", reglage, version)
    activites = sans_effaces(lues, registre)
    dims = {
        "dim_temps": dim_temps(spark, activites, reglage),
        "dim_employe": dim_employe(sans_effaces(c.lire(spark, "silver", "employes"), registre)),
        "dim_poste": dim_poste(lire_ou_vide(spark, "silver", "postes")),
        "dim_activite": dim_activite(spark),
    }
    for df in dims.values():
        df.persist(GARDER)
    signaux = sans_effaces(lire_ou_vide(spark, "gold", "signaux", reglage), registre)
    alertes = sans_effaces(lire_ou_vide(spark, "gold", "alertes", reglage), registre)
    enrichis = enrichir(activites, dims, signaux).persist(GARDER)
    faits_alertes = fait_alertes(alertes, dims["dim_employe"]).persist(GARDER)
    gardes = [registre, enrichis, faits_alertes, *dims.values()]
    try:
        nb_lues, nb_silver = lues.count(), activites.count()
        brut = cube_brut(enrichis)
        controles = controler(nb_silver, enrichis, dims, faits_alertes, brut)  # G5 sur le cube avant masquage
        cellules, nb_primaires, nb_complements = masquer(brut)
        nb_faits = enrichis.count()
        inconnus = enrichis.where(F.col("employe_sk") == INCONNU).count()
        prefixe = f"gold_{reglage}_"
        mesures = {
            "version_silver": int(version), "version_jugee": int(jugee), "nb_silver": nb_silver, "nb_effaces_ignores": nb_lues - nb_silver,
            "nb_faits_activites": nb_faits, "nb_faits_alertes": faits_alertes.count(),
            "nb_faits_rejeu": enrichis.where(F.col("origine") == "rejeu").count(),
            "nb_faits_signales": enrichis.where(F.col("est_signale")).count(),
            "nb_employe_inconnu": inconnus, "nb_poste_inconnu": enrichis.where(F.col("poste_sk") == INCONNU).count(),
            **{f"nb_{nom}": df.count() for nom, df in dims.items()},
            "cube_nb_cellules": len(cellules), "cube_nb_masquees": nb_primaires + nb_complements,
            "cube_nb_masquees_complement": nb_complements,
            "nb_controles_faux": sum(1 for _, _, fautes in controles if fautes),
        }
        if nb_faits:
            mesures["part_employe_inconnu"] = {"valeur": inconnus / nb_faits, "pourcent": True, "decimales": 3}
        tables = {
            **dims,
            "fait_activites": enrichis,
            "fait_alertes": faits_alertes,
            "cube_activite": cube_final(spark, cellules),
            "indicateurs_jour": indicateurs(enrichis, alertes),
        }
        echecs = [(code, libelle, fautes) for code, libelle, fautes in controles if fautes]
        if not echecs:
            etiquette = f"gold|{reglage}|{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:8]}"
            ecrire_tout(spark, tables, reglage, etiquette)
            mesures["nb_indicateurs_jour"] = c.lire(spark, "gold", "indicateurs_jour", reglage).count()
        mesures["duree_s"] = {"valeur": round(time.monotonic() - debut, 1), "decimales": 1, "unite": "s"}
        config.ecrire_mesures(f"gold_{reglage}", {prefixe + cle: valeur for cle, valeur in mesures.items()})
    finally:
        for df in gardes:
            df.unpersist()
    for code, libelle, fautes in controles:
        print(f"{code} {'juste' if not fautes else 'FAUX'} : {libelle}" + (f" ({fautes})" if fautes else ""))
    if echecs:
        print(f"Gold {reglage} n'est pas écrit : l'ancienne étoile reste en place.")
        return 2
    print(f"Gold {reglage} : {nb_faits} faits d'activité, {mesures['nb_faits_alertes']} alertes, {len(cellules)} cellules "
          f"de cube dont {nb_primaires + nb_complements} masquées, silver.activites lue à la version {version}.")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Gold : étoile, cube et indicateurs du jour, contrôlés avant écriture.")
    parser.add_argument("--reglage", choices=sorted(REGLAGES), help="v1 ou v2 ; par défaut, le réglage en service")
    args = parser.parse_args(argv)
    try:
        reglage = c.reglage_demande(args.reglage)
        spark = c.session(f"gold_{reglage}")
        with c.verrou(f"gold_{reglage}"):
            return construire(spark, reglage)
    except c.Occupe:
        print("Un autre calcul de Gold tourne déjà pour ce réglage.")
        return 2
    except Refus as refus:
        print(f"Gold refusé : {refus}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
