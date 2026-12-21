"""Signaux et alertes, calculés à l'identique par le lot (notation) et par le flux (score).

Les règles sont écrites en expressions Spark natives, égales à vigie.regles.motifs, gravite et construire_alerte : le test
tests/spark/test_signaux.py le vérifie ligne par ligne. Une alerte réunit TOUS les signaux d'un employé pour un jour civil
(UTC) : elle ne dépend pas du découpage en lots.
"""
from __future__ import annotations

import json
from functools import lru_cache

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from vigie.modele.service import EnService
from vigie.regles import JOURS_OBSERVATION, expliquer
from vigie.traitements.schemas import MOTIFS_LIBELLES

# Colonnes lues par vigie.regles.expliquer
POUR_EXPLIQUER = ("exces_usb", "usb_24h", "usb_habitude", "rarete_usb", "hors_horaires_inhabituel", "poste_autrui",
                  "rarete_poste", "rarete_executable", "exces_copies", "copies_24h", "copies_habitude")


def _expliquer_lot(lignes: pd.DataFrame) -> pd.Series:
    return pd.Series([json.dumps(expliquer(ligne), ensure_ascii=False) for ligne in lignes.to_dict("records")])


@lru_cache
def _expliquer():
    """Créée à la demande : Spark 4 refuse de déclarer une fonction pandas avant d'avoir une session."""
    return F.pandas_udf(_expliquer_lot, "string")


def motifs(score: F.Column, seuil: float, jours_observation: int = JOURS_OBSERVATION) -> F.Column:
    """ARRAY<STRING> des motifs, dans l'ordre de vigie.regles.motifs. Colonnes lues : jours_historique, statut_employe,
    usb_autorise, type_evenement, relation_poste, est_admin, hors_horaires_inhabituel, rarete_poste."""
    t = F.col("type_evenement")
    return F.filter(F.array(
        F.when((score >= F.lit(seuil)) & (F.col("jours_historique") >= jours_observation), F.lit("score_modele")),
        F.when(F.col("statut_employe") == "parti", F.lit("compte_parti")),
        F.when((t == "branchement_usb") & (F.col("usb_autorise") == F.lit(False)), F.lit("usb_sans_habilitation")),
        F.when((t == "connexion") & (F.col("relation_poste") == "autrui") & (F.col("est_admin") == 0)
               & (F.col("hors_horaires_inhabituel") >= 0.80) & (F.col("rarete_poste") >= 0.90), F.lit("poste_autrui_hors_horaires")),
    ), lambda m: m.isNotNull())


def signaux(notees: DataFrame, en_service: EnService, reglage: str, jours_observation: int = JOURS_OBSERVATION) -> DataFrame:
    """Événements notés (variables, contexte RH à la date, score) -> seulement ceux qui ont au moins un motif.

    Colonnes ajoutées : motifs, id_alerte, version_modele, explication (JSON de vigie.regles.expliquer).
    Un seuil infini (la règle simple avant toute décision de mise en service) : le motif score_modele n'apparaît
    jamais. Après une décision, la règle simple en service a les seuils de sa session (service.seuils_regle).
    """
    avec = notees.withColumn("motifs", motifs(F.col("score"), en_service.seuil, jours_observation)).where(F.size("motifs") > 0)
    return (avec
            .withColumn("id_alerte", id_alerte(F.col("employe_pseudo"), F.to_date("horodatage"), reglage))
            .withColumn("version_modele", F.lit(en_service.version_modele))
            .withColumn("explication", _expliquer()(F.struct(*[F.col(c) for c in POUR_EXPLIQUER]))))


def id_alerte(employe: F.Column, jour: F.Column, reglage: str) -> F.Column:
    """Égal à vigie.regles.identifiant_alerte(employe, jours depuis le 1er janvier 1970, reglage)."""
    numero = F.datediff(jour, F.lit("1970-01-01").cast("date")).cast("string")
    return F.substring(F.sha2(F.concat_ws("|", employe, numero, F.lit(reglage)), 256), 1, 16)


def gravite(motifs_alerte: F.Column, score_max: F.Column, seuil_critique: float) -> F.Column:
    """Égal à vigie.regles.gravite."""
    par_modele, critique = F.array_contains(motifs_alerte, "score_modele"), score_max >= F.lit(seuil_critique)
    plusieurs = F.size(motifs_alerte) > 1
    return (F.when(F.array_contains(motifs_alerte, "compte_parti") | (par_modele & critique & plusieurs), F.lit("critique"))
            .when(par_modele & (critique | plusieurs), F.lit("elevee"))
            .when(par_modele | F.array_contains(motifs_alerte, "usb_sans_habilitation"), F.lit("moyenne"))
            .otherwise(F.lit("faible")))


def motif_principal(motifs_alerte: F.Column) -> F.Column:
    choix = F.lit(None).cast("string")
    for motif in reversed(list(MOTIFS_LIBELLES)):  # le premier de MOTIFS_LIBELLES présent l'emporte
        choix = F.when(F.array_contains(motifs_alerte, motif), F.lit(motif)).otherwise(choix)
    return choix


def alertes(tous_les_signaux: DataFrame, en_service: EnService, reglage: str) -> DataFrame:
    """Une alerte par employé et par jour, à partir de TOUS les signaux de ce jour (colonnes de signaux()).

    Rend les colonnes de schemas.ALERTE sauf calcule_le et origine (origine du signal déclencheur : colonne origine).
    """
    uniques = tous_les_signaux.dropDuplicates(["id_evenement"])
    ordre = F.struct("horodatage", "id_evenement")
    groupes = uniques.groupBy("id_alerte", "employe_pseudo", F.to_date("horodatage").alias("jour")).agg(
        F.min("horodatage").alias("premier_signal_le"), F.max("horodatage").alias("dernier_signal_le"),
        F.count("*").cast("int").alias("nb_signaux"),
        F.array_sort(F.array_distinct(F.flatten(F.collect_list("motifs")))).alias("motifs"),
        F.max("score").alias("score_max"),
        F.min_by(F.struct("id_evenement", "explication", "origine"), ordre).alias("_declencheur"))
    return (groupes
            .withColumn("gravite", gravite(F.col("motifs"), F.col("score_max"), en_service.seuil_critique))
            .withColumn("motif_principal", motif_principal(F.col("motifs")))
            .withColumn("seuil", F.lit(en_service.seuil if en_service.seuil != float("inf") else None).cast("double"))
            .withColumn("id_evenement_declencheur", F.col("_declencheur.id_evenement"))
            .withColumn("explication", F.col("_declencheur.explication"))
            .withColumn("origine", F.col("_declencheur.origine"))
            .withColumn("version_modele", F.lit(en_service.version_modele))
            .drop("_declencheur"))
