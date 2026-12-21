"""Apprentissage : régression logistique, forêt aléatoire et gradient boosting de MLlib, réglés sur la validation.

Seules les périodes d'apprentissage et de validation sont lues : la chauffe ne sert qu'à construire les profils et le test
n'est jamais ouvert ici (décision D9). Une étiquette ne sert que si son enquête est close à la mise en service.

Chaque essai de la grille est une exécution MLflow. Le meilleur modèle de chaque algorithme entre au registre avec ses
seuils de validation ; la règle simple passe par les mêmes mesures. Toutes les mesures écrites portent le préfixe val_.

    python -m vigie.modele.apprentissage --reglage v1
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from dataclasses import dataclass

import mlflow
import mlflow.spark
import pyspark
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vigie import config
from vigie.modele import bilan, periodes, registre, service
from vigie.profil import REGLAGES, VARIABLES
from vigie.traitements import commun

VECTEUR = "vecteur_variables"
PLANCHER_POSITIFS = 8  # une personne avec moins de 8 positifs pèse comme si elle en avait 8 (note modele.md, section 8.2)
UN_NEGATIF_SUR = 3     # mode léger : un négatif sur trois, choisi par hachage de id_evenement, poids multiplié par trois
TIRAGES = 1000         # tirages d'employés pour les intervalles de l'AUC-PR des modèles retenus

FIXES = {
    "regression_logistique": {"maxIter": 100, "elasticNetParam": 0.0},
    "foret_aleatoire": {"subsamplingRate": 0.7, "featureSubsetStrategy": "sqrt", "minInstancesPerNode": 20, "maxBins": 64,
                        "seed": 42},
    "gradient_boosting": {"stepSize": 0.1, "subsamplingRate": 0.7, "minInstancesPerNode": 20, "maxBins": 64, "seed": 42},
}
CLASSES = {"regression_logistique": LogisticRegression, "foret_aleatoire": RandomForestClassifier,
           "gradient_boosting": GBTClassifier}

# (algorithme, schéma de poids, réglages) dans l'ordre d'essai : à mesures égales, le premier essai l'emporte.
GRILLES = {
    "complete": [(a, s, r) for a, valeurs in (
        ("regression_logistique", [{"regParam": 0.01}, {"regParam": 0.1}]),
        ("foret_aleatoire", [{"numTrees": 100, "maxDepth": 6}, {"numTrees": 100, "maxDepth": 10}]),
        ("gradient_boosting", [{"maxIter": 60, "maxDepth": 3}, {"maxIter": 60, "maxDepth": 5}]),
    ) for s in ("classe", "personne") for r in valeurs],
    "reduite": [("regression_logistique", "personne", {"regParam": 0.01}),
                ("foret_aleatoire", "personne", {"numTrees": 50, "maxDepth": 8}),
                ("gradient_boosting", "personne", {"maxIter": 40, "maxDepth": 4})],
    # Pour les tests automatiques seulement : mêmes algorithmes, quelques secondes chacun. Jamais pour un chiffre du rapport.
    "minimale": [("regression_logistique", "personne", {"regParam": 0.01, "maxIter": 20}),
                 ("foret_aleatoire", "personne", {"numTrees": 10, "maxDepth": 4}),
                 ("gradient_boosting", "personne", {"maxIter": 5, "maxDepth": 3})],
}


# --- Réglages de la session -------------------------------------------------------------------------------------------

def grille() -> str:
    """VIGIE_GRILLE, sinon la grille complète pour CERT en mode complet et la grille réduite dans tous les autres cas."""
    choix = os.environ.get("VIGIE_GRILLE") or ("complete" if config.jeu() == "cert" and config.mode() == "complet" else "reduite")
    if choix not in GRILLES:
        raise bilan.Arret(f"VIGIE_GRILLE={choix} : valeurs permises {', '.join(GRILLES)}")
    return choix


def budgets() -> tuple[int, int]:
    """(budget principal, budget critique) en journées examinées par jour ouvré."""
    return bilan.budget_jour(), bilan.BUDGET_CRITIQUE


# --- Données ----------------------------------------------------------------------------------------------------------

@dataclass
class Jeux:
    apprentissage: DataFrame  # VARIABLES, etiquette, poids_classe, poids_personne ; en cache
    validation: DataFrame     # VARIABLES et colonnes des mesures ; en cache
    jours: int                # jours ouvrés de la validation
    decoupage: dict           # dates, effectifs et contrôles, joints à MLflow (decoupage.json)


def decrire(df: DataFrame) -> dict:
    """Effectifs et dates extrêmes d'un jeu : ils prouvent dans MLflow qu'aucune ligne ne vient d'une autre période."""
    ligne = df.agg(
        F.count("*").alias("evenements"), F.sum("etiquette").cast("long").alias("positifs"),
        F.countDistinct("personne_pseudo").alias("personnes"),
        F.date_format(F.min("horodatage"), "yyyy-MM-dd HH:mm:ss").alias("premier"),
        F.date_format(F.max("horodatage"), "yyyy-MM-dd HH:mm:ss").alias("dernier"),
        F.date_format(F.max("date_connue"), "yyyy-MM-dd HH:mm:ss").alias("etiquette_connue_au_plus_tard")).first()
    return {cle: ligne[cle] for cle in ligne.asDict()}


def ponderer(donnees: DataFrame, leger: bool) -> tuple[DataFrame, dict]:
    """Ajoute poids_classe et poids_personne (note modele.md, section 8.2). Les effectifs sont comptés avant
    l'échantillonnage des négatifs ; un négatif gardé compte alors pour trois."""
    n, positifs = donnees.agg(F.count("*"), F.sum("etiquette")).first()
    positifs = int(positifs or 0)
    negatifs = n - positifs
    par_personne = donnees.where(F.col("etiquette") == 1).groupBy("personne_pseudo").count().collect()  # une ligne par coupable
    if not positifs or not negatifs:
        raise bilan.Arret(f"apprentissage impossible : {positifs} positifs et {negatifs} négatifs connus à la mise en service")
    nb_personnes = len(par_personne)
    poids_personnes = donnees.sparkSession.createDataFrame(
        [(l["personne_pseudo"], n / (2 * nb_personnes * max(l["count"], PLANCHER_POSITIFS))) for l in par_personne],
        "personne_pseudo STRING, _poids_personne DOUBLE")
    facteur = UN_NEGATIF_SUR if leger else 1
    garde = (F.col("etiquette") == 1) | F.lit(not leger) | (F.pmod(F.xxhash64("id_evenement"), F.lit(UN_NEGATIF_SUR)) == 0)
    negatif = F.lit(n / (2 * negatifs) * facteur)
    ponderees = (donnees.where(garde).join(F.broadcast(poids_personnes), "personne_pseudo", "left")
                 .withColumn("poids_classe", F.when(F.col("etiquette") == 1, F.lit(n / (2 * positifs))).otherwise(negatif))
                 .withColumn("poids_personne", F.when(F.col("etiquette") == 1, F.col("_poids_personne")).otherwise(negatif)))
    return ponderees, {"evenements": n, "positifs": positifs, "negatifs": negatifs, "personnes": nb_personnes,
                       "negatifs_gardes_un_sur": facteur}


def preparer(spark: SparkSession, reglage: str, version: int) -> Jeux:
    debut_a, fin_a = periodes.bornes("apprentissage")
    debut_v, fin_v = periodes.bornes("validation")
    service_le = periodes.date_service()
    corrige = periodes.etiquettes(spark, avant=fin_v)
    periodes.verifier_connues(corrige, debut_a, fin_v, service_le)  # assertion contre la fuite « étiquette connue trop tôt »
    connues = periodes.connues(corrige, service_le)

    etiquetees = periodes.etiqueter(periodes.lire(spark, reglage, debut_a, fin_a, version), connues)
    sans_grise = periodes.sans_zone_grise(etiquetees, connues)
    ponderees, effectifs = ponderer(sans_grise, leger=config.mode() != "complet")
    apprentissage = (ponderees.select("id_evenement", *VARIABLES, "etiquette", "poids_classe", "poids_personne")
                     .repartition(8, "id_evenement").sortWithinPartitions("id_evenement").cache())
    validation = periodes.validation(spark, reglage, version).select(*periodes.COLONNES_EVALUATION, *VARIABLES).cache()
    validation.count()

    decoupage = {
        "jeu": config.jeu(), "reglage": reglage, "date_service": service_le, "version_gold_variables": version,
        "periodes": {nom: list(bornes) for nom, bornes in config.periodes().items()},
        "apprentissage": {**decrire(sans_grise), **effectifs, "retires_zone_grise": etiquetees.count() - effectifs["evenements"],
                          "lignes_apprises": apprentissage.count()},
        "validation": {**decrire(validation), "jours_ouvres": periodes.jours_ouvres("validation")},
        "etiquettes_inconnues_a_la_mise_en_service": 0,
    }
    return Jeux(apprentissage, validation, periodes.jours_ouvres("validation"), decoupage)


# --- Modèles ----------------------------------------------------------------------------------------------------------

def construire(algorithme: str, reglages: dict) -> Pipeline:
    """VectorAssembler des 24 variables puis le classifieur : le contrat de service.noter (colonne `probability`)."""
    parametres = {**FIXES[algorithme], **reglages}
    if algorithme != "regression_logistique":
        parametres["maxMemoryInMB"] = 512 if config.mode() == "complet" else 256
    classifieur = CLASSES[algorithme](featuresCol=VECTEUR, labelCol="etiquette", weightCol="poids", **parametres)
    return Pipeline(stages=[VectorAssembler(inputCols=list(VARIABLES), outputCol=VECTEUR, handleInvalid="error"), classifieur])


def noter(jeux: Jeux, modele: PipelineModel | None, reglage: str) -> bilan.Notes:
    """Scores de la validation par le même code que le service ; sans modèle, la règle simple."""
    if modele is None:
        return periodes.rapatrier(jeux.validation.withColumn("score", periodes.score_regle()))
    en_essai = service.EnService("essai", reglage, float("inf"), float("inf"), modele)
    return periodes.rapatrier(service.noter(jeux.validation, en_essai))


def importances(modele: PipelineModel) -> dict:
    """Importance de chaque variable (arbres) ou coefficient (régression logistique, variables standardisées)."""
    etape = modele.stages[-1]
    if hasattr(etape, "featureImportances"):
        genre, valeurs = "importance", etape.featureImportances.toArray()
    else:
        genre, valeurs = "coefficient", etape.coefficients.toArray()
    return {"genre": genre, "variables": {nom: float(v) for nom, v in zip(VARIABLES, valeurs)}}


@dataclass
class Essai:
    algorithme: str
    schema_poids: str
    reglages: dict
    execution: str
    modele: PipelineModel
    notes: bilan.Notes
    seuils: dict
    mesures: dict  # val_aucpr_journee, val_personnes_detectees... sans intervalles
    duree_s: float


def essayer(jeux: Jeux, algorithme: str, schema: str, reglages: dict, etiquettes: dict, reglage: str) -> Essai:
    budget, critique = budgets()
    nom = f"{algorithme} {schema} " + " ".join(f"{k}={v}" for k, v in reglages.items())
    with mlflow.start_run(run_name=nom, nested=True,
                          tags={**etiquettes, "genre": "essai", "algorithme": algorithme, "schema_poids": schema}) as execution:
        mlflow.log_params({**FIXES[algorithme], **reglages, "schema_poids": schema})
        debut = time.monotonic()
        modele = construire(algorithme, reglages).fit(jeux.apprentissage.withColumn("poids", F.col(f"poids_{schema}")))
        duree = time.monotonic() - debut
        notes = noter(jeux, modele, reglage)
        seuils = bilan.seuils(notes, jeux.jours, bilan.tous_les_budgets())
        mesures = bilan.avec_prefixe("val", bilan.evaluer(notes, seuils, jeux.jours, budget, critique, tirages=0).resume)
        mlflow.log_metrics({**mesures, "duree_apprentissage_s": duree})
    print(f"essai {nom} : val_aucpr_journee={mesures.get('val_aucpr_journee')} en {duree:.0f} s")
    return Essai(algorithme, schema, reglages, execution.info.run_id, modele, notes, seuils, mesures, duree)


def garder(meilleurs: dict[str, Essai], essai: Essai) -> None:
    """Garde le meilleur essai de chaque algorithme, avec la règle du choix du candidat ; à égalité, le premier essayé.
    Les autres sont oubliés tout de suite : leurs scores de validation ne restent pas en mémoire."""
    actuel = meilleurs.get(essai.algorithme)
    if actuel is None:
        meilleurs[essai.algorithme] = essai
        return
    choisi = bilan.choisir([{"algorithme": essai.algorithme, "rang": 0, **actuel.mesures},
                            {"algorithme": essai.algorithme, "rang": 1, **essai.mesures}])
    if choisi["rang"] == 1:
        meilleurs[essai.algorithme] = essai


# --- Enregistrement ---------------------------------------------------------------------------------------------------

def mesures_completes(jeux: Jeux, notes: bilan.Notes, seuils: dict) -> bilan.Bilan:
    budget, critique = budgets()
    return bilan.evaluer(notes, seuils, jeux.jours, budget, critique, tirages=TIRAGES)


def enregistrer(jeux: Jeux, essai: Essai, etiquettes: dict, reglage: str) -> tuple[str, bilan.Bilan]:
    """Mesures complètes, fichiers joints et modèle du meilleur essai d'un algorithme, puis sa version au registre."""
    budget, critique = budgets()
    complet = mesures_completes(jeux, essai.notes, essai.seuils)
    mesures = bilan.avec_prefixe("val", complet.resume)
    with mlflow.start_run(run_id=essai.execution, nested=True):
        mlflow.log_metrics(mesures)
        mlflow.log_text(bilan.courbe_pr(essai.notes), "courbe_pr_validation.csv")
        mlflow.log_dict(importances(essai.modele), "importances.json")
        mlflow.log_dict(jeux.decoupage, "decoupage.json")
        info = mlflow.spark.log_model(essai.modele, "modele", pip_requirements=[f"pyspark=={pyspark.__version__}"])
    version = mlflow.register_model(info.model_uri, service.NOM_MODELE, tags={
        **etiquettes, "algorithme": essai.algorithme, "schema_poids": essai.schema_poids,
        "seuil": repr(essai.seuils[budget]), "seuil_critique": repr(essai.seuils[critique]), "budget_jour": str(budget),
        "version_variables": reglage, "seuils": registre.ecrire_seuils(essai.seuils),
        "val_aucpr_journee": repr(mesures.get("val_aucpr_journee", float("nan"))),
        "val_personnes_detectees": repr(mesures.get("val_personnes_detectees", 0.0)), "execution": essai.execution})
    return str(version.version), complet


def regle(jeux: Jeux, etiquettes: dict) -> bilan.Bilan:
    """La règle simple, mesurée comme un modèle. Ses seuils restent dans l'exécution pour l'évaluation du test."""
    budget, critique = budgets()
    notes = noter(jeux, None, etiquettes["reglage"])
    seuils = bilan.seuils(notes, jeux.jours, bilan.tous_les_budgets())
    complet = mesures_completes(jeux, notes, seuils)
    etiquettes_regle = {**etiquettes, "genre": "regle", "algorithme": bilan.REGLE, "seuils": registre.ecrire_seuils(seuils),
                        "seuil": repr(seuils[budget]), "seuil_critique": repr(seuils[critique]), "budget_jour": str(budget)}
    with mlflow.start_run(run_name=bilan.REGLE, nested=True, tags=etiquettes_regle):
        mlflow.log_metrics(bilan.avec_prefixe("val", complet.resume))
        mlflow.log_text(bilan.courbe_pr(notes), "courbe_pr_validation.csv")
    return complet


def mesures_rapport(reglage: str, session: str, choix: str, jeux: Jeux, retenus: dict, meilleur: str, duree: float) -> dict:
    """Fichier preuves/mesures/apprentissage_<réglage>.json : effectifs, découpage et mesures val_ des modèles retenus."""
    a = jeux.decoupage["apprentissage"]
    sortie = {"session": session, "grille": choix, "nb_evenements": a["evenements"], "nb_positifs": a["positifs"],
              "nb_negatifs": a["negatifs"], "nb_personnes": a["personnes"], "nb_retires_zone_grise": a["retires_zone_grise"],
              "nb_lignes_apprises": a["lignes_apprises"], "premier_evenement": a["premier"], "dernier_evenement": a["dernier"],
              "meilleur_algorithme": meilleur, "duree_s": round(duree, 1)}
    for algorithme, (numero, b) in retenus.items():
        sortie.update({f"{algorithme}_{cle}": v for cle, v in bilan.avec_prefixe("val", b.resume).items()})
        if numero is not None:
            sortie[f"{algorithme}_version"] = int(numero)
    return bilan.rapport({f"apprentissage_{reglage}_{k}": v for k, v in sortie.items()})


def executer(reglage: str) -> None:
    debut, spark = time.monotonic(), commun.session(f"apprentissage-{reglage}")
    choix, session = grille(), registre.nouvelle_session(reglage)
    version = periodes.version_gold(spark, reglage)
    jeux = preparer(spark, reglage, version)
    etiquettes = {"session": session, "reglage": reglage, "date_service": periodes.date_service(), "jeu": config.jeu()}
    with mlflow.start_run(experiment_id=registre.experience(), run_name=f"session {session}",
                          tags={**etiquettes, "genre": "session", "grille": choix, "mode": config.mode()}):
        mlflow.log_dict(jeux.decoupage, "decoupage.json")
        mlflow.log_params({"grille": choix, "budget_jour": budgets()[0], "version_gold_variables": version})
        meilleurs: dict[str, Essai] = {}
        for algorithme, schema, reglages in GRILLES[choix]:
            garder(meilleurs, essayer(jeux, algorithme, schema, reglages, etiquettes, reglage))
        retenus = {algorithme: enregistrer(jeux, essai, etiquettes, reglage) for algorithme, essai in meilleurs.items()}
        meilleur = bilan.choisir([{"algorithme": a, **bilan.avec_prefixe("val", b.resume)} for a, (_, b) in retenus.items()])
        retenus[bilan.REGLE] = (None, regle(jeux, etiquettes))
        jeux.apprentissage.unpersist()
        jeux.validation.unpersist()
        # Dans la session : si l'écriture échoue, la session reste « échouée » et la promotion l'ignore.
        periodes.ecrire_bilans(spark, session, reglage, "validation", retenus)
        mlflow.set_tag("meilleur_algorithme", meilleur["algorithme"])
        mlflow.log_metric("duree_s", time.monotonic() - debut)
    duree = time.monotonic() - debut
    mesures = mesures_rapport(reglage, session, choix, jeux, retenus, meilleur["algorithme"], duree)
    config.ecrire_mesures(f"apprentissage_{reglage}", mesures)
    print(f"apprentissage {reglage} : session {session}, meilleur {meilleur['algorithme']} "
          f"(val_aucpr_journee={meilleur.get('val_aucpr_journee')})")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Apprentissage des modèles, mesures sur la validation, suivi MLflow.")
    parser.add_argument("--reglage", choices=sorted(REGLAGES), help="réglage des variables (défaut : celui en service)")
    arguments = parser.parse_args(argv)
    return bilan.lancer("apprentissage", executer, commun.reglage_demande(arguments.reglage))


if __name__ == "__main__":
    sys.exit(main())
