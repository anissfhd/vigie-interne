"""Mise en service : le candidat d'une session contre le modèle en service et contre la règle simple.

Toutes les mesures sont recalculées ici, sur les mêmes événements de validation : le candidat, le modèle en service avec
ses propres variables, et la règle. On ne compare jamais avec une ancienne mesure enregistrée. vigie.promotion.decider
ne reçoit que des mesures val_ ; le test n'est jamais ouvert.

Seule une décision sur le réglage en service change ce qui note (promotion.version_a_inscrire) : un candidat promu entre
dans supervision.versions_actives (la notation et le flux la lisent) ; une règle simple gardée y entre de nouveau, avec
les seuils de la session décidée. Une décision sur un autre réglage (rejeu Kappa) n'y écrit rien : la v1 reste en
service pendant tout le rejeu, et la bascule inscrira le modèle de la v2 en même temps que la v2 (traitements.md 8.5).
L'alias champion passe au candidat promu, quel que soit son réglage. L'alias candidat désigne toujours le meilleur
modèle de la dernière session examinée ; ses étiquettes decision et motif_decision disent s'il bat la règle simple.

    python -m vigie.modele.mise_en_service --reglage v1 [--session <identifiant>]
"""
from __future__ import annotations

import argparse
import math
import sys
from dataclasses import dataclass

import mlflow
from pyspark.sql import DataFrame, SparkSession

from vigie import config, promotion
from vigie.modele import bilan, periodes, registre, service
from vigie.profil import REGLAGES, VARIABLES
from vigie.traitements import commun


def choisir_candidat(session: str):
    """Version du registre retenue pour la session : meilleure AUC-PR par journée, puis personnes, puis simplicité."""
    versions = registre.versions(session)
    if not versions:
        raise bilan.Arret(f"aucun modèle enregistré pour la session {session}")
    choisi = bilan.choisir([{"algorithme": v.tags.get("algorithme", ""), "version": str(v.version),
                             "val_aucpr_journee": float(v.tags.get("val_aucpr_journee", "nan")),
                             "val_personnes_detectees": float(v.tags.get("val_personnes_detectees", "0"))} for v in versions])
    return next(v for v in versions if str(v.version) == choisi["version"])


def validation_commune(spark: SparkSession, reglage: str, autre: str | None) -> tuple[DataFrame, DataFrame | None]:
    """Validation du candidat et, si le modèle en service lit un autre réglage, la sienne, réduites aux mêmes événements."""
    colonnes = (*periodes.COLONNES_EVALUATION, *VARIABLES)
    candidat = periodes.validation(spark, reglage, periodes.version_gold(spark, reglage)).select(*colonnes)
    if autre is None or autre == reglage:
        candidat = candidat.cache()
        return candidat, candidat if autre else None
    sienne = periodes.validation(spark, autre, periodes.version_gold(spark, autre)).select(*colonnes)
    communs = candidat.select("id_evenement").join(sienne.select("id_evenement"), "id_evenement")
    return (candidat.join(communs, "id_evenement", "left_semi").cache(),
            sienne.join(communs, "id_evenement", "left_semi").cache())


@dataclass
class Mesure:
    decision: dict  # val_aucpr_journee et val_personnes_detectees, pour decider
    bilan: bilan.Bilan


def mesurer(notes: bilan.Notes, jours: int) -> Mesure:
    """Mesures de validation, seuils recalculés par budget sans étiquette, exactement comme à l'apprentissage."""
    budget = bilan.budget_jour()
    seuils = bilan.seuils(notes, jours, bilan.tous_les_budgets(budget))
    b = bilan.evaluer(notes, seuils, jours, budget, tirages=0)
    return Mesure(bilan.pour_decision(b.resume), b)


def decider(reglage: str, session: str) -> dict:
    """Mesure les trois concurrents et rend la décision, sans encore rien changer."""
    spark = commun.session(f"promotion-{reglage}")
    candidat = choisir_candidat(session)
    numero = str(candidat.version)
    en_service = commun.version_active("modele")
    base = {"session": session, "reglage": reglage, "decide_le": registre.maintenant(),
            "candidat": {"version": numero, "algorithme": candidat.tags.get("algorithme")}}
    if en_service == numero:
        return {**base, "promu": False, "raison": "déjà en service", "decision": "deja_en_service", "en_service": None}

    reglage_service = None if en_service == service.REGLE else registre.version(en_service).tags.get("version_variables", reglage)
    validation, sienne = validation_commune(spark, reglage, reglage_service)
    jours = periodes.jours_ouvres("validation")
    du_candidat = mesurer(periodes.rapatrier(service.noter(validation, service.charger(reglage, numero))), jours)
    de_la_regle = mesurer(periodes.rapatrier(validation.withColumn("score", periodes.score_regle())), jours)
    du_service = None
    if sienne is not None:
        du_service = mesurer(periodes.rapatrier(service.noter(sienne, service.charger(reglage_service, en_service))), jours)
    controle = {"nb_evenements": int(du_candidat.bilan.resume.get("evenements", 0)),
                "nb_personnes": int(du_candidat.bilan.resume.get("personnes", 0))}
    minima = config.conf_jeu().get("promotion")
    try:
        promu, raison = promotion.decider(du_candidat.decision, du_service.decision if du_service else None,
                                          de_la_regle.decision, controle, minima=minima)
    except promotion.ControleAbsent as erreur:
        raise bilan.Arret(f"aucune décision : {erreur} ({controle}, minima {minima})") from erreur
    finally:
        validation.unpersist()
        if sienne is not None:
            sienne.unpersist()
    return {**base, "promu": promu, "raison": raison, "decision": "promu" if promu else "refuse",
            "candidat": {**base["candidat"], **du_candidat.decision},
            "en_service": None if du_service is None else {"version": en_service, "reglage": reglage_service,
                                                           **du_service.decision},
            "en_service_avant": en_service, "regle": de_la_regle.decision, "controle": controle, "minima": minima}


def appliquer(decision: dict) -> None:
    """Écrit la décision : étiquettes et alias de la version, trace dans MLflow (decision_promotion.json), puis la ligne
    de supervision.versions_actives si la décision change ce qui note. La ligne vient en dernier : le flux, qui relit le
    modèle à chaque nouvelle ligne, trouve alors la décision dans MLflow (seuils de la règle simple)."""
    numero, session, reglage = decision["candidat"]["version"], decision["session"], decision["reglage"]
    reglage_en_service = commun.version_active("traitements")
    inscrite = promotion.version_a_inscrire(decision, reglage_en_service)
    if reglage != reglage_en_service:
        decision["versions_actives"] = (f"non écrite : réglage {reglage} hors service ({reglage_en_service} en service) ; "
                                        "la bascule inscrira le modèle en même temps que le réglage")
    elif inscrite is not None:
        decision["versions_actives"] = (f"('modele', '{inscrite}')" if config.suivi_actif()
                                        else "non écrite : suivi coupé (VIGIE_SUIVI=non)")
    # Étiquettes avant l'alias : l'alias candidat ne désigne jamais une version sans décision (bascule.candidat_mlflow).
    registre.etiqueter_version(numero, {"decision": decision["decision"], "motif_decision": decision["raison"],
                                        "decide_le": decision["decide_le"]})
    if decision["promu"]:
        registre.poser_alias(registre.CHAMPION, numero)
    registre.poser_alias(registre.CANDIDAT, numero)
    with mlflow.start_run(experiment_id=registre.experience(), run_name=f"promotion {session}",
                          tags={"genre": "promotion", "session": session, "reglage": reglage,
                                "decision": decision["decision"], "candidat": numero,
                                "en_service_avant": str(decision.get("en_service_avant", numero))}):
        mlflow.log_dict(decision, "decision_promotion.json")
    execution = registre.version(numero).run_id
    if execution:  # aussi à côté du modèle candidat, pour qui consulte son exécution
        registre.client().log_dict(execution, decision, "decision_promotion.json")
    if inscrite is not None and config.suivi_actif():
        if inscrite == service.REGLE:
            motif = f"règle simple gardée, seuils de la session {session} : le candidat {numero} {decision['raison']}"
        else:
            motif = f"promotion, session {session} ({decision['candidat']['algorithme']}) : {decision['raison']}"
        commun.executer("analytics", "INSERT INTO supervision.versions_actives (domaine, version, motif) "
                                     "VALUES ('modele', %s, %s)", (inscrite, motif))


def mesures_rapport(decision: dict) -> dict:
    r = f"promotion_{decision['reglage']}"
    sortie = {f"{r}_session": decision["session"], f"{r}_decision": decision["decision"], f"{r}_raison": decision["raison"],
              f"{r}_candidat_version": int(decision["candidat"]["version"]),
              f"{r}_candidat_algorithme": decision["candidat"]["algorithme"] or ""}
    for qui in ("candidat", "en_service", "regle"):
        for cle, valeur in (decision.get(qui) or {}).items():
            if cle.startswith("val_") and isinstance(valeur, float) and math.isfinite(valeur):
                sortie[f"{r}_{qui}_{cle}"] = valeur
    if decision.get("en_service_avant"):
        sortie[f"{r}_en_service_avant"] = str(decision["en_service_avant"])
    for cle, valeur in (decision.get("controle") or {}).items():
        sortie[f"{r}_{cle}"] = valeur
    return bilan.rapport(sortie)


def executer(reglage: str, session: str | None) -> None:
    session = session or registre.derniere_session(reglage)
    if session is None:
        raise bilan.Arret(f"aucune session d'apprentissage terminée pour le réglage {reglage}")
    decision = decider(reglage, session)
    appliquer(decision)
    config.ecrire_mesures(f"promotion_{reglage}", mesures_rapport(decision))
    print(f"promotion {reglage} : session {session}, version {decision['candidat']['version']} "
          f"{decision['decision']} ({decision['raison']})")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Décision de mise en service du candidat d'une session.")
    parser.add_argument("--reglage", choices=sorted(REGLAGES), help="réglage des variables (défaut : celui en service)")
    parser.add_argument("--session", help="session d'apprentissage (défaut : la dernière terminée pour ce réglage)")
    arguments = parser.parse_args(argv)
    return bilan.lancer("promotion", executer, commun.reglage_demande(arguments.reglage), arguments.session)


if __name__ == "__main__":
    sys.exit(main())
