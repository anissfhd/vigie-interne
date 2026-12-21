"""Travail « parite » : le flux (requête score) donne-t-il exactement ce que donne le lot (travail notation) ?

    python -m vigie.traitements.parite [--reglage v1|v2]

Compare gold.scores, gold.signaux et gold.alertes (calcul par lot) à gold.scores_flux, gold.signaux_flux et
gold.alertes_flux (calcul en flux), sur la plage d'événements commune :
- scores : événements présents des deux côtés et notés par la même version du modèle ;
- signaux : parmi ces événements, présence, motifs et identifiant d'alerte ;
- alertes : seulement les journées (employé, jour) dont TOUS les événements sont comparables des deux côtés, car une
  alerte réunit tous les signaux de sa journée.
Une ligne en double dans une table du flux compte aussi comme un écart. Code 2 au moindre écart, ou si rien n'a pu être
comparé (la parité n'est alors pas démontrée). Mesures : preuves/mesures/parite_<reglage>.json.
Seule exception : aucune table du flux n'existe encore pour ce réglage (première mise en service, le flux ne peut pas
noter sans modèle). Le travail le dit et rend 0, pour que le premier entraînement de vigie_entrainement puisse avoir lieu ;
la parité est vérifiée dès que le flux a tourné.
"""
from __future__ import annotations

import argparse
import sys

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vigie import config
from vigie.traitements import commun

TOLERANCE = 1e-9   # même code et mêmes variables : les scores doivent être égaux, à l'arrondi près des machines
CHAMPS_ALERTE = ("nb_signaux", "motifs", "motif_principal", "gravite", "id_evenement_declencheur", "premier_signal_le",
                 "dernier_signal_le", "seuil", "explication", "origine", "version_modele")
EXEMPLES = 5


def evenements(spark: SparkSession, reglage: str) -> DataFrame:
    """Une ligne par événement noté d'un côté au moins, avec la journée et la note de chaque côté."""
    lot = commun.lire(spark, "gold", "scores", reglage).select(
        "id_evenement", F.col("employe_pseudo").alias("_e_lot"), F.to_date("horodatage").alias("_j_lot"),
        F.col("score").alias("score_lot"), F.col("version_modele").alias("version_lot"))
    flux = commun.lire(spark, "gold", "scores_flux", reglage).select(
        "id_evenement", F.col("employe_pseudo").alias("_e_flux"), F.to_date("horodatage").alias("_j_flux"),
        F.col("score").alias("score_flux"), F.col("version_modele").alias("version_flux"))
    return (lot.join(flux, "id_evenement", "full_outer")
            .withColumn("employe_pseudo", F.coalesce("_e_lot", "_e_flux"))
            .withColumn("jour", F.coalesce("_j_lot", "_j_flux"))
            .withColumn("comparable", F.col("score_lot").isNotNull() & F.col("score_flux").isNotNull()
                        & (F.col("version_lot") == F.col("version_flux")))
            .drop("_e_lot", "_e_flux", "_j_lot", "_j_flux"))


def doublons(df: DataFrame, cle: str) -> int:
    return df.groupBy(cle).count().where("count > 1").agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0))).first()[0]


def comparer_signaux(spark: SparkSession, reglage: str, comparables: DataFrame) -> DataFrame:
    """Signaux des événements comparables, côte à côte ; colonne `ecart` vraie si les deux côtés diffèrent."""
    def cote(table: str, suffixe: str) -> DataFrame:
        return (commun.lire(spark, "gold", table, reglage).join(comparables, "id_evenement", "left_semi")
                .select("id_evenement", F.col("motifs").alias("motifs" + suffixe), F.col("id_alerte").alias("alerte" + suffixe)))

    cote_a_cote = cote("signaux", "_lot").join(cote("signaux_flux", "_flux"), "id_evenement", "full_outer")
    return cote_a_cote.withColumn("ecart", ~F.col("motifs_lot").eqNullSafe(F.col("motifs_flux"))
                                  | ~F.col("alerte_lot").eqNullSafe(F.col("alerte_flux")))


def comparer_alertes(spark: SparkSession, reglage: str, journees: DataFrame) -> DataFrame:
    """Alertes des journées couvertes des deux côtés ; colonne `ecart` vraie si un champ diffère ou si un côté manque."""
    def cote(table: str, nom: str) -> DataFrame:
        alertes = commun.lire(spark, "gold", table, reglage).join(journees, ["employe_pseudo", "jour"], "left_semi")
        return alertes.select("id_alerte", F.struct("score_max", *CHAMPS_ALERTE).alias(nom))

    cote_a_cote = cote("alertes", "lot").join(cote("alertes_flux", "flux"), "id_alerte", "full_outer")
    differents = F.lit(False)
    for champ in CHAMPS_ALERTE:
        differents = differents | ~F.col(f"lot.{champ}").eqNullSafe(F.col(f"flux.{champ}"))
    ecart_score = F.abs(F.col("lot.score_max") - F.col("flux.score_max")) > TOLERANCE
    manque = F.col("lot").isNull() | F.col("flux").isNull()
    return cote_a_cote.withColumn("ecart", manque | differents | F.coalesce(ecart_score, F.lit(False)))


def mesurer(spark: SparkSession, reglage: str) -> tuple[dict, dict]:
    """Rend (mesures, exemples d'écarts). Aucune donnée volumineuse ne quitte Spark : seulement des comptes."""
    tous = evenements(spark, reglage).persist()
    comparables = tous.where("comparable").select("id_evenement", "employe_pseudo", "jour", "score_lot", "score_flux")
    ecarts_scores = comparables.where(F.abs(F.col("score_lot") - F.col("score_flux")) > TOLERANCE)
    resume = comparables.agg(F.count("*").alias("n"), F.max(F.abs(F.col("score_lot") - F.col("score_flux"))).alias("max")).first()
    signaux = comparer_signaux(spark, reglage, comparables.select("id_evenement")).persist()
    journees = (tous.groupBy("employe_pseudo", "jour").agg(F.min(F.col("comparable").cast("int")).alias("ok"))
                .where("ok = 1").select("employe_pseudo", "jour"))
    alertes = comparer_alertes(spark, reglage, journees).persist()
    nb_doublons = sum(doublons(commun.lire(spark, "gold", t, reglage), cle)
                      for t, cle in (("scores_flux", "id_evenement"), ("signaux_flux", "id_evenement"),
                                     ("alertes_flux", "id_alerte")))
    p = f"parite_{reglage}_"
    mesures = {
        p + "nb_evenements_lot": tous.where(F.col("score_lot").isNotNull()).count(),
        p + "nb_evenements_flux": tous.where(F.col("score_flux").isNotNull()).count(),
        p + "nb_evenements_compares": int(resume["n"]),
        p + "nb_versions_differentes": tous.where(F.col("score_lot").isNotNull() & F.col("score_flux").isNotNull()
                                                  & ~F.col("comparable")).count(),
        p + "nb_ecarts_scores": ecarts_scores.count(),
        p + "ecart_score_max": float(resume["max"] or 0.0),
        p + "nb_signaux_compares": signaux.count(),
        p + "nb_ecarts_signaux": signaux.where("ecart").count(),
        p + "nb_journees_comparees": journees.count(),
        p + "nb_alertes_comparees": alertes.count(),
        p + "nb_ecarts_alertes": alertes.where("ecart").count(),
        p + "nb_doublons_flux": int(nb_doublons),
    }
    mesures[p + "nb_ecarts"] = (mesures[p + "nb_ecarts_scores"] + mesures[p + "nb_ecarts_signaux"]
                                + mesures[p + "nb_ecarts_alertes"] + mesures[p + "nb_doublons_flux"])
    exemples = {
        "scores": [l["id_evenement"] for l in ecarts_scores.select("id_evenement").limit(EXEMPLES).collect()],
        "signaux": [l["id_evenement"] for l in signaux.where("ecart").select("id_evenement").limit(EXEMPLES).collect()],
        "alertes": [l["id_alerte"] for l in alertes.where("ecart").select("id_alerte").limit(EXEMPLES).collect()],
    }
    for df in (tous, signaux, alertes):
        df.unpersist()
    return mesures, exemples


def main(argv=None) -> int:
    parseur = argparse.ArgumentParser(description="Parité entre la notation par lot et la notation en flux.")
    parseur.add_argument("--reglage", choices=("v1", "v2"), help="réglage comparé (défaut : celui en service)")
    options = parseur.parse_args(argv)
    reglage = commun.reglage_demande(options.reglage)
    spark = commun.session("parite")
    tables = ("scores", "signaux", "alertes", "scores_flux", "signaux_flux", "alertes_flux")
    absentes = [t for t in tables if not commun.existe(spark, "gold", t, reglage)]
    if absentes == [t for t in tables if t.endswith("_flux")]:
        print(f"parité {reglage} non vérifiable : le flux n'a encore rien noté avec ce réglage (première mise en service) ; "
              "elle sera vérifiée dès que le flux aura tourné")
        return 0
    if absentes:
        print(f"parité : tables absentes {absentes} ; lancer d'abord la notation et le flux")
        return 2
    mesures, exemples = mesurer(spark, reglage)
    config.ecrire_mesures(f"parite_{reglage}", mesures)
    p = f"parite_{reglage}_"
    print(f"parité {reglage} : {mesures[p + 'nb_evenements_compares']} événements, {mesures[p + 'nb_signaux_compares']} "
          f"signaux et {mesures[p + 'nb_alertes_comparees']} alertes comparés ; {mesures[p + 'nb_ecarts']} écart(s)")
    if mesures[p + "nb_ecarts"]:
        print(f"exemples d'écarts : {exemples}")
        return 2
    if not mesures[p + "nb_evenements_compares"]:
        print("parité non démontrée : aucun événement commun au lot et au flux")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
