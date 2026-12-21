"""Jeux de données du modèle : périodes de gold.variables, étiquettes utilisables, zone grise et notes rapatriées.

L'apprentissage, la mise en service et l'évaluation passent tous par ce module, qui applique les règles contre les fuites
(note modele.md, sections 3.2, 6 et 7) :
  - une étiquette ne sert qu'à partir de sa date_connue. Tout ce qui décide (apprentissage, seuil, promotion) a lieu à la
    mise en service, au début de la période de test : seules comptent les étiquettes connues à cette date ;
  - seul l'historique CERT est lu (origine = 'rejeu') : le générateur recopie de vraies journées ;
  - une période est lue avec un filtre sur la partition `mois` : les fichiers des autres mois ne sont jamais ouverts. La
    période de test n'est lue que par l'évaluation ;
  - un coupable dont l'épisode commence avant une période et continue dedans est retiré de l'évaluation de cette période.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from vigie import config, mesures
from vigie.modele import bilan
from vigie.traitements import commun

COLONNES_NOTES = ("employe_pseudo", "secondes", "score", "etiquette", "personne_pseudo", "scenario")
# Colonnes gardées pour mesurer une période, en plus des variables.
COLONNES_EVALUATION = ("id_evenement", "employe_pseudo", "horodatage", "etiquette", "personne_pseudo", "scenario", "date_connue")


class EtiquetteTardive(bilan.Arret):
    """Une étiquette utile n'est connue qu'après la mise en service : le découpage ne respecte plus le délai d'enquête."""


def bornes(nom: str) -> tuple[str, str]:
    """(premier jour, jour de fin exclu) d'une période de config.periodes()."""
    return config.periodes()[nom]


def date_service() -> str:
    """Mise en service du modèle : début de la période de test. Les enquêtes de l'apprentissage et de la validation sont
    closes à cette date, grâce à la période d'attente."""
    return bornes("test")[0]


def jours_ouvres(nom: str) -> int:
    debut, fin = bornes(nom)
    return mesures.jours_ouvres(debut, (date.fromisoformat(fin) - timedelta(days=1)).isoformat())


def instant(jour: str) -> Column:
    """Minuit du jour, dans le fuseau de la session (UTC), quel que soit le fuseau du processus Python."""
    return F.lit(f"{jour} 00:00:00").cast("timestamp")


def version_gold(spark: SparkSession, reglage: str) -> int:
    """Version de gold.variables figée pour tout un travail : toutes ses lectures portent sur la même table."""
    version = commun.version_actuelle(spark, "gold", "variables", reglage)
    if version is None:
        nom = f"gold.variables{commun.suffixe('gold', 'variables', reglage)}"
        raise bilan.Arret(f"{nom} n'existe pas : lancer d'abord « variables »")
    return version


def lire(spark: SparkSession, reglage: str, debut: str, fin: str, version: int | None = None) -> DataFrame:
    """Lignes de gold.variables de [debut ; fin[, historique CERT seulement. Le filtre sur `mois` vient en premier : Delta
    écarte les autres partitions d'après son journal, sans ouvrir leurs fichiers."""
    dernier_mois = (date.fromisoformat(fin) - timedelta(days=1)).isoformat()[:7]
    return (commun.lire(spark, "gold", "variables", reglage, version)
            .where((F.col("mois") >= debut[:7]) & (F.col("mois") <= dernier_mois))
            .where((F.col("horodatage") >= instant(debut)) & (F.col("horodatage") < instant(fin)))
            .where(F.col("origine") == "rejeu"))


def etiquettes(spark: SparkSession, avant: str | None = None) -> DataFrame:
    """silver.etiquettes ; avec `avant`, seulement les événements antérieurs à ce jour : l'apprentissage ne lit pas celles
    de la période de test."""
    e = commun.lire(spark, "silver", "etiquettes")
    return e if avant is None else e.where(F.col("horodatage") < instant(avant))


def connues(e: DataFrame, limite: str) -> DataFrame:
    """Étiquettes dont l'enquête est close au jour `limite` (minuit)."""
    return e.where(F.col("date_connue") <= instant(limite))


def verifier_connues(e: DataFrame, debut: str, fin: str, limite: str) -> None:
    """Arrête tout si une étiquette d'un événement de [debut ; fin[ n'est pas connue à `limite` : apprendre avec un
    négatif qui sera plus tard un positif fausserait le modèle sans que personne le voie."""
    tardives = e.where((F.col("horodatage") >= instant(debut)) & (F.col("horodatage") < instant(fin))
                       & (F.col("date_connue") > instant(limite))).count()
    if tardives:
        raise EtiquetteTardive(f"{tardives} étiquettes d'événements du {debut} au {fin} ne sont connues qu'après la mise en "
                               f"service du {limite} : revoir le découpage ou le délai d'enquête")


def etiqueter(variables: DataFrame, e: DataFrame) -> DataFrame:
    """Ajoute etiquette (1.0 si l'événement est au corrigé), et personne_pseudo, scenario, date_connue (nuls sinon)."""
    corrige = e.groupBy("id_evenement").agg(  # un événement porté par deux enquêtes ne doit pas être compté deux fois
        F.min("personne_pseudo").alias("personne_pseudo"), F.min("scenario").alias("scenario"),
        F.min("date_connue").alias("date_connue"))
    return (variables.join(F.broadcast(corrige), "id_evenement", "left")
            .withColumn("etiquette", F.col("personne_pseudo").isNotNull().cast("double")))


def sans_zone_grise(etiquetees: DataFrame, e: DataFrame) -> DataFrame:
    """Retire les événements non étiquetés d'un compte entre son premier et son dernier positif, par exemple les copies
    faites pendant une session USB malveillante : leur étiquette est douteuse (note modele.md, section 3.2)."""
    fenetres = e.groupBy("employe_pseudo").agg(F.min("horodatage").alias("_du"), F.max("horodatage").alias("_au"))
    grise = ((F.col("etiquette") == 0) & F.col("_du").isNotNull()
             & (F.col("horodatage") >= F.col("_du")) & (F.col("horodatage") <= F.col("_au")))
    return etiquetees.join(F.broadcast(fenetres), "employe_pseudo", "left").where(~grise).drop("_du", "_au")


def sans_coupables_a_cheval(variables: DataFrame, e: DataFrame, debut: str) -> DataFrame:
    """Retire de l'évaluation d'une période les événements des coupables dont le premier acte précède la période et le
    dernier tombe dedans ou après : leur compte et leurs actes sous d'autres comptes. Le modèle a pu voir leurs débuts."""
    actes = e.groupBy("personne_pseudo").agg(F.min("horodatage").alias("_premier"), F.max("horodatage").alias("_dernier"))
    a_cheval = (actes.where((F.col("_premier") < instant(debut)) & (F.col("_dernier") >= instant(debut)))
                .select(F.col("personne_pseudo").alias("_coupable")))
    leurs_actes = e.join(a_cheval, e["personne_pseudo"] == a_cheval["_coupable"]).select("id_evenement")
    return (variables.join(F.broadcast(a_cheval), variables["employe_pseudo"] == a_cheval["_coupable"], "left_anti")
            .join(F.broadcast(leurs_actes), "id_evenement", "left_anti"))


def validation(spark: SparkSession, reglage: str, version: int | None = None) -> DataFrame:
    """Événements de validation étiquetés avec ce qui est connu à la mise en service. Seul ce jeu sert à choisir."""
    debut, fin = bornes("validation")
    e = connues(etiquettes(spark, avant=fin), date_service())
    return etiqueter(sans_coupables_a_cheval(lire(spark, reglage, debut, fin, version), e, debut), e)


def test(spark: SparkSession, reglage: str, version: int | None = None) -> DataFrame:
    """Événements de test, avec toutes les étiquettes : l'évaluation se fait après la clôture de toutes les enquêtes.
    Réservé à vigie.modele.evaluation, après la décision de mise en service."""
    debut, fin = bornes("test")
    e = etiquettes(spark)
    return etiqueter(sans_coupables_a_cheval(lire(spark, reglage, debut, fin, version), e, debut), e)


def score_regle() -> Column:
    """Règle simple de référence, sans apprentissage (note modele.md, section 8.4) :
    est_usb x max(usb_inhabituel_hors_horaires, min(1, max(0, exces_usb) / 5))."""
    exces = F.least(F.lit(1.0), F.greatest(F.col("exces_usb"), F.lit(0.0)) / 5.0)
    return (F.col("est_usb") * F.greatest(F.col("usb_inhabituel_hors_horaires"), exces)).cast("double")


def rapatrier(notees: DataFrame) -> bilan.Notes:
    """Ramène sur le pilote les six colonnes nécessaires aux mesures : moins de 400 000 lignes pour une période de CERT
    (note modele.md, section 9.1). L'AUC-PR de Spark regroupe la courbe en paquets, ce qui fausse une classe rare."""
    notees.sparkSession.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    pdf = notees.select("employe_pseudo", F.unix_seconds("horodatage").alias("secondes"), "score", "etiquette",
                        "personne_pseudo", "scenario").toPandas()
    return bilan.notes(*(pdf[c].to_numpy() for c in COLONNES_NOTES))


# --- Résultats : gold.mesures_modeles et gold.detection_personnes ------------------------------------------------------

def _instant(valeur) -> datetime | None:
    """numpy.datetime64 en datetime UTC avec fuseau : Spark ne le décale pas selon le fuseau du processus Python."""
    if valeur is None:
        return None
    return datetime.fromtimestamp(int(valeur.astype("datetime64[s]").astype("int64")), tz=timezone.utc)


def ecrire_bilans(spark: SparkSession, session: str, reglage: str, periode: str, bilans: dict[str, tuple],
                  detections: bool = False) -> None:
    """Ajoute les mesures de chaque algorithme à gold.mesures_modeles ; `bilans` : {algorithme: (version, Bilan)}.
    Avec `detections`, ajoute aussi une ligne par personne et par budget à gold.detection_personnes."""
    mesure_le = datetime.now(timezone.utc)
    lignes = [(session, reglage, algorithme, version or bilan.REGLE_EN_SERVICE, periode, *l, mesure_le)
              for algorithme, (version, b) in bilans.items() for l in b.lignes]
    commun.ecrire(spark.createDataFrame(lignes, "session STRING, reglage STRING, algorithme STRING, version_modele STRING, "
                                        "periode STRING, mesure STRING, budget INT, scenario INT, valeur DOUBLE, "
                                        "borne_basse DOUBLE, borne_haute DOUBLE, mesure_le TIMESTAMP"),
                  "gold", "mesures_modeles", reglage, mode="append")
    if not detections:
        return
    personnes = [(session, reglage, periode, algorithme, budget, d.personne, d.scenario, d.nb_positifs,
                  _instant(d.premier_positif), _instant(d.premiere_alerte), d.delai_heures, d.part_evitable)
                 for algorithme, (_, b) in bilans.items() for budget, trouvees in sorted(b.detections.items()) for d in trouvees]
    if personnes:
        commun.ecrire(spark.createDataFrame(personnes, "session STRING, reglage STRING, periode STRING, algorithme STRING, "
                                            "budget INT, personne_pseudo STRING, scenario INT, nb_positifs INT, "
                                            "premier_positif TIMESTAMP, premiere_alerte TIMESTAMP, delai_heures DOUBLE, "
                                            "part_evitable DOUBLE"),
                      "gold", "detection_personnes", reglage, mode="append")
