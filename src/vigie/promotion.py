"""Décision de mise en service d'un modèle, prise sur la période de validation seulement.

Le test n'est lu qu'après, par un autre programme : choisir un modèle d'après son score de test rendrait ce score flatteur.
"""
from __future__ import annotations

from math import isnan

EVENEMENTS_MIN = 50_000
PERSONNES_MIN = 5
GAIN_MIN = 0.01
NE_BAT_PAS_LA_REGLE = "ne bat pas la règle simple"  # le seul refus qui écarte le modèle pour tous les réglages
REGLE = "regle"  # version de la règle simple dans supervision.versions_actives


class ControleAbsent(RuntimeError):
    """La validation est vide ou trop petite : ne rien conclure plutôt que de promouvoir sans contrôle."""


def decider(candidat: dict, en_service: dict | None, regle: dict, controle: dict,
            minima: dict | None = None) -> tuple[bool, str]:
    """Rend (promu, raison). Toutes les mesures portent sur les mêmes événements de validation.

    `candidat`, `en_service` et `regle` contiennent val_aucpr_journee et val_personnes_detectees.
    `controle` contient nb_evenements et nb_personnes réellement évalués.
    `minima` : clé « promotion » du jeu en cours (conf/cert.json, conf/essai.json) ; sans elle, EVENEMENTS_MIN et PERSONNES_MIN.
    """
    for mesures in (candidat, en_service or {}, regle):
        interdites = [nom for nom in mesures if not nom.startswith("val_")]
        if interdites:
            raise ValueError(f"mesure hors validation refusée : {', '.join(sorted(interdites))}")
    minima = minima or {}
    if (controle["nb_evenements"] < minima.get("evenements_min", EVENEMENTS_MIN)
            or controle["nb_personnes"] < minima.get("personnes_min", PERSONNES_MIN)):
        raise ControleAbsent(f"validation trop petite : {controle['nb_evenements']} événements, {controle['nb_personnes']} personnes")
    if any(isnan(m["val_aucpr_journee"]) for m in (candidat, regle)):
        raise ControleAbsent("AUC-PR non définie sur la validation")

    if candidat["val_aucpr_journee"] <= regle["val_aucpr_journee"]:
        return False, NE_BAT_PAS_LA_REGLE
    if en_service is None:
        return True, "premier modèle, meilleur que la règle simple"
    if candidat["val_personnes_detectees"] < en_service["val_personnes_detectees"]:
        return False, "détecte moins de personnes que le modèle en service"
    if candidat["val_aucpr_journee"] < en_service["val_aucpr_journee"] + GAIN_MIN:
        return False, f"gain inférieur à {GAIN_MIN} sur le modèle en service".replace(".", ",")
    return True, "meilleur que le modèle en service"


def bat_la_regle(decision: str | None, motif: str | None) -> bool:
    """Lu dans les étiquettes de décision d'une version (decision, motif_decision) : le modèle a battu la règle simple sur
    la validation. Un modèle refusé seulement face au modèle en service la bat ; sans décision, rien ne le prouve."""
    if decision in ("promu", "deja_en_service"):
        return True
    return decision == "refuse" and motif not in (None, NE_BAT_PAS_LA_REGLE)


def version_a_inscrire(decision: dict, reglage_en_service: str) -> str | None:
    """Version à ajouter dans supervision.versions_actives après une décision, ou None si ce qui note ne change pas.

    Seule une décision sur le réglage en service y touche. Pendant un rejeu Kappa, la v1 reste en service jusqu'à la
    bascule, qui inscrira le modèle de la v2 en même temps que la v2 (traitements.md 8.3 et 8.5) : un modèle appris sur
    les variables v2 ne peut pas noter la v1. Promu : le candidat. Refusé alors que la règle simple est en service : la
    règle de nouveau, car elle prend les seuils de la session décidée et le flux relit le modèle à chaque nouvelle ligne.
    """
    if decision["reglage"] != reglage_en_service:
        return None
    if decision["decision"] == "promu":
        return str(decision["candidat"]["version"])
    if decision["decision"] == "refuse" and decision.get("en_service_avant") == REGLE:
        return REGLE
    return None
