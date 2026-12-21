"""Étiquettes : le corrigé préparé (incidents.csv et etiquettes.csv) devient la table silver.etiquettes, pseudonymisée.

Lancement : python -m vigie.traitements.etiquettes

Les deux fichiers viennent de donnees/<jeu>/prepare (vigie.sources.preparer). Chaque identifiant d'employé est remplacé
par son pseudonyme grâce au coffre : le compte vu dans le journal devient employe_pseudo, la personne responsable devient
personne_pseudo. Les deux diffèrent dans le scénario 3 (mot de passe d'un responsable volé) : la détection s'évalue par
personne, pas seulement par compte. Les étiquettes ne passent ni par Kafka ni par Bronze (des identifiants en clair
resteraient dans le lac) et n'entrent jamais dans l'étoile : seuls l'apprentissage et l'évaluation les lisent.

Contrôles (donnees.md 5), tous bloquants : les deux fichiers sont cohérents entre eux, chaque employé est connu du
coffre, et chaque étiquette retrouve son événement dans silver.activites avec la même date et le même compte. Les nombres
deviennent des mesures ; au moindre écart, la table n'est pas écrite et le programme rend 2. Les étiquettes d'une
personne inscrite au registre des effacements sont retirées sans bloquer.
Seules les étiquettes antérieures à l'horloge de Silver (dernier événement rejoué) sont contrôlées et écrites : les plus
récentes, d'une période pas encore rejouée, sont comptées dans nb_a_venir. vigie_evaluation relance ce travail avant de
lire le test : la table contient alors toutes les étiquettes, chacune vérifiée.
"""
from __future__ import annotations

import argparse
import csv
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vigie import config
from vigie.traitements import commun as c

COMPTEURS = {"CNX": "nb_connexions", "USB": "nb_usb", "FIC": "nb_fichiers"}  # préfixe de id_evenement -> colonne d'incidents.csv
SCENARIOS = (1, 2, 3)
BLOQUANTS = ("nb_illisibles", "nb_doublons", "nb_incident_inconnu", "nb_journal_inconnu", "nb_desaccords_incident",
             "nb_compteurs_faux", "nb_inconnues_coffre", "nb_absentes", "nb_heure_differente", "nb_compte_different")
COLONNES = ("id_evenement STRING, id_incident STRING, scenario INT, horodatage STRING, id_employe_compte STRING, "
            "id_employe_malveillant STRING, date_connue STRING")


class Refus(RuntimeError):
    """Fichier ou table absente : le travail rend 2 sans rien écrire."""


# --- Fichiers du corrigé (Python pur) -----------------------------------------------------------------------------------

def lire_csv(chemin: Path) -> list[dict]:
    if not chemin.exists():
        raise Refus(f"{chemin} absent : lancer d'abord la préparation des données")
    with open(chemin, encoding="utf-8", newline="") as flux:
        return list(csv.DictReader(flux))


def instant(texte: str | None) -> datetime | None:
    """Horodatage ISO du fichier préparé ; None s'il est vide ou illisible (compté comme ligne illisible)."""
    try:
        return datetime.fromisoformat(texte) if texte else None
    except ValueError:
        return None


def controler_fichiers(incidents: list[dict], etiquettes: list[dict]) -> dict[str, int]:
    """Cohérence des deux fichiers entre eux : identifiant unique, incident connu, même scénario, même personne et même
    date de connaissance que l'incident, nombre d'événements par journal égal à celui d'incidents.csv.

    nb_hors_episode (événement hors de [début ; fin] de l'incident) est seulement informatif.
    """
    par_id = {incident["id_incident"]: incident for incident in incidents}
    sortie = Counter({cle: 0 for cle in ("nb_illisibles", "nb_doublons", "nb_incident_inconnu", "nb_journal_inconnu",
                                         "nb_desaccords_incident", "nb_hors_episode", "nb_compteurs_faux")})
    sortie["nb_doublons"] = sum(n - 1 for n in Counter(e["id_evenement"] for e in etiquettes).values())
    comptes = Counter()
    for e in etiquettes:
        quand, connue = instant(e["horodatage"]), instant(e["date_connue"])
        if quand is None or connue is None or not e["scenario"].isdigit():
            sortie["nb_illisibles"] += 1
            continue
        incident = par_id.get(e["id_incident"])
        if incident is None:
            sortie["nb_incident_inconnu"] += 1
            continue
        colonne = COMPTEURS.get(e["id_evenement"][:3])
        if colonne is None:
            sortie["nb_journal_inconnu"] += 1
        comptes[e["id_incident"], colonne] += 1
        if (int(e["scenario"]) != int(incident["scenario"]) or connue != instant(incident["date_connue"])
                or e["id_employe_malveillant"] != incident["id_employe_malveillant"]):
            sortie["nb_desaccords_incident"] += 1
        debut, fin = instant(incident["debut"]), instant(incident["fin"])
        if debut is None or fin is None or not debut <= quand <= fin:
            sortie["nb_hors_episode"] += 1
    for incident in incidents:
        attendus = {colonne: int(incident.get(colonne) or 0) for colonne in COMPTEURS.values()}
        sortie["nb_compteurs_faux"] += any(comptes[incident["id_incident"], colonne] != n for colonne, n in attendus.items())
    return dict(sortie)


def resumer(incidents: list[dict], etiquettes: list[dict]) -> dict[str, int]:
    """Comptes descriptifs du corrigé, pour le rapport."""
    return {
        "nb_lignes": len(etiquettes), "nb_incidents": len(incidents),
        "nb_personnes": len({e["id_employe_malveillant"] for e in etiquettes}),
        "nb_comptes_differents": sum(e["id_employe_compte"] != e["id_employe_malveillant"] for e in etiquettes),
        **{f"nb_scenario_{s}": sum(e["scenario"] == str(s) for e in etiquettes) for s in SCENARIOS},
        **{f"nb_incidents_scenario_{s}": sum(i["scenario"] == str(s) for i in incidents) for s in SCENARIOS},
    }


# --- Pseudonymes et comparaison avec Silver (Spark) ---------------------------------------------------------------------

def vers_spark(spark: SparkSession, etiquettes: list[dict]) -> DataFrame:
    """Les dates passent en texte puis sont converties par Spark, dans le fuseau UTC de la session."""
    def texte(valeur: str) -> str:
        return instant(valeur).strftime("%Y-%m-%d %H:%M:%S")

    lignes = [(e["id_evenement"], e["id_incident"], int(e["scenario"]), texte(e["horodatage"]), e["id_employe_compte"],
               e["id_employe_malveillant"], texte(e["date_connue"])) for e in etiquettes]
    return (spark.createDataFrame(lignes, COLONNES)
            .withColumn("horodatage", F.col("horodatage").cast("timestamp"))
            .withColumn("date_connue", F.col("date_connue").cast("timestamp")))


def pseudonymiser(etiquettes: DataFrame, coffre: DataFrame) -> DataFrame:
    """Ajoute employe_pseudo (compte du journal) et personne_pseudo (personne responsable), NULL si absent du coffre."""
    comptes = coffre.select(F.col("id_employe").alias("id_employe_compte"), "employe_pseudo")
    personnes = coffre.select(F.col("id_employe").alias("id_employe_malveillant"), F.col("employe_pseudo").alias("personne_pseudo"))
    return (etiquettes.join(F.broadcast(comptes), "id_employe_compte", "left")
            .join(F.broadcast(personnes), "id_employe_malveillant", "left"))


def sans_effaces(df: DataFrame, registre: DataFrame) -> DataFrame:
    """Retire une étiquette si le compte OU la personne est inscrit au registre des effacements."""
    for colonne in ("employe_pseudo", "personne_pseudo"):
        df = df.join(F.broadcast(registre.select(F.col("employe_pseudo").alias(colonne))), colonne, "left_anti")
    return df


def comparer(gardees: DataFrame, activites: DataFrame) -> dict[str, int]:
    """Chaque étiquette doit retrouver son événement dans silver.activites, avec la même date et le même compte."""
    evenements = activites.select("id_evenement", F.col("horodatage").alias("_h"), F.col("employe_pseudo").alias("_e"))
    trouvees = evenements.join(F.broadcast(gardees.select("id_evenement", "horodatage", "employe_pseudo")), "id_evenement")
    nb_retrouvees = trouvees.select("id_evenement").distinct().count()
    return {
        "nb_retrouvees": nb_retrouvees,
        "nb_absentes": gardees.count() - nb_retrouvees,
        "nb_heure_differente": trouvees.where(F.col("_h") != F.col("horodatage")).count(),
        "nb_compte_different": trouvees.where(F.col("_e") != F.col("employe_pseudo")).count(),
    }


def deja_rejouees(etiquettes: DataFrame, activites: DataFrame) -> DataFrame:
    """Étiquettes antérieures ou égales au dernier événement rejoué dans Silver (aucune si Silver n'a rien de rejoué)."""
    horloge = activites.where(F.col("origine") == "rejeu").agg(F.max("horodatage").alias("_horloge"))
    return (etiquettes.crossJoin(F.broadcast(horloge)).where(F.col("horodatage") <= F.col("_horloge"))
            .drop("_horloge"))


def construire(spark: SparkSession) -> int:
    if not config.suivi_actif():
        raise Refus("le coffre et le registre des effacements (base rh) ne sont pas joignables quand VIGIE_SUIVI=non")
    dossier = config.dossier_prepare()
    incidents, etiquettes =lire_csv(dossier / "incidents.csv"), lire_csv(dossier / "etiquettes.csv")
    reglage = c.version_active("traitements")
    if not c.existe(spark, "silver", "activites", reglage):
        raise Refus(f"silver.activites ({reglage}) n'existe pas encore : lancer d'abord Silver")
    mesures = {**resumer(incidents, etiquettes), **controler_fichiers(incidents, etiquettes)}
    lisibles = [e for e in etiquettes if instant(e["horodatage"]) and instant(e["date_connue"]) and e["scenario"].isdigit()]
    pseudonymisees = pseudonymiser(vers_spark(spark, lisibles), c.coffre(spark)).persist()
    connues = pseudonymisees.where(F.col("employe_pseudo").isNotNull() & F.col("personne_pseudo").isNotNull())
    activites = c.lire(spark, "silver", "activites", reglage)
    restantes = sans_effaces(connues, c.effaces(spark)).persist()
    gardees = deja_rejouees(restantes, activites).persist()
    try:
        nb_connues, nb_restantes, nb_gardees = connues.count(), restantes.count(), gardees.count()
        mesures.update({"nb_inconnues_coffre": len(lisibles) - nb_connues, "nb_effacees": nb_connues - nb_restantes,
                        "nb_a_venir": nb_restantes - nb_gardees})
        mesures.update(comparer(gardees, activites))
        fautes = {cle: mesures[cle] for cle in BLOQUANTS if mesures[cle]}
        if not fautes:
            mesures["version"] = c.ecrire(gardees, "silver", "etiquettes")
            mesures["nb_ecrites"] = nb_gardees
    finally:
        gardees.unpersist()
        restantes.unpersist()
        pseudonymisees.unpersist()
    config.ecrire_mesures("etiquettes", {f"etiquettes_{cle}": valeur for cle, valeur in mesures.items()})
    if fautes:
        print("silver.etiquettes n'est pas écrite, contrôles faux : " + ", ".join(f"{cle} = {n}" for cle, n in fautes.items()))
        return 2
    print(f"silver.etiquettes : {nb_gardees} étiquettes, {mesures['nb_incidents']} incidents, "
          f"{mesures['nb_effacees']} retirées pour effacement, toutes retrouvées dans silver.activites ({reglage}).")
    return 0


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(description="Corrigé préparé -> silver.etiquettes, pseudonymisée et contrôlée.").parse_args(argv)
    try:
        return construire(c.session("etiquettes"))
    except Refus as refus:
        print(f"Étiquettes refusées : {refus}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
