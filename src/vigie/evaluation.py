"""Mesures d'évaluation du modèle, sans Spark : elles s'appliquent aux scores rapatriés après l'apprentissage.

Un analyste n'examine pas un événement isolé mais la journée d'un compte. Une « alerte » regroupe donc tous les
événements signalés d'un même compte le même jour, et le budget se compte en alertes par jour.
Le compte n'est pas toujours celui du coupable : dans le scénario 3, un administrateur agit sous celui de son supérieur.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np


def _preparer(scores, etiquettes) -> tuple[np.ndarray, np.ndarray]:
    scores, etiquettes = np.asarray(scores, dtype=float), np.asarray(etiquettes, dtype=bool)
    if scores.shape != etiquettes.shape:
        raise ValueError("scores et étiquettes doivent avoir la même taille")
    if np.isnan(scores).any():
        raise ValueError("score manquant (NaN) : il ne peut pas être classé")
    if not etiquettes.any():
        raise ValueError("aucun événement positif : la précision moyenne n'est pas définie")
    return scores, etiquettes


def _fins_de_groupes(scores_tries: np.ndarray) -> np.ndarray:
    """Dernier rang de chaque groupe de scores égaux : leur ordre est arbitraire, on les compte donc ensemble."""
    return np.flatnonzero(np.append(np.diff(scores_tries) != 0, True))


def courbe_precision_rappel(scores, etiquettes) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Seuils distincts du plus strict au plus large (alerte si score >= seuil), avec précision et rappel."""
    scores, etiquettes = _preparer(scores, etiquettes)
    ordre = np.argsort(-scores, kind="stable")
    tries, vrais = scores[ordre], np.cumsum(etiquettes[ordre])
    fins = _fins_de_groupes(tries)
    return tries[fins], vrais[fins] / (fins + 1), vrais[fins] / vrais[-1]


def _aire(precisions: np.ndarray, rappels: np.ndarray) -> float:
    return float(np.sum(np.diff(rappels, prepend=0.0) * precisions))


def precision_moyenne(scores, etiquettes) -> float:
    """Aire sous la courbe précision-rappel (AUC-PR). Un modèle au hasard obtient le taux de positifs."""
    _, precisions, rappels = courbe_precision_rappel(scores, etiquettes)
    return _aire(precisions, rappels)


def intervalle_auc_pr(scores, etiquettes, comptes, tirages: int = 200, niveau: float = 0.95, graine: int = 0) -> tuple[float, float]:
    """Intervalle de confiance de l'AUC-PR, en retirant au sort des comptes entiers.

    Les événements d'un même compte ne sont pas indépendants : tirer des événements donnerait un intervalle trop étroit.
    """
    scores, etiquettes = _preparer(scores, etiquettes)
    ordre = np.argsort(-scores, kind="stable")
    noms, codes = np.unique(np.asarray(comptes), return_inverse=True)
    codes, positifs, fins = codes[ordre], etiquettes[ordre], _fins_de_groupes(scores[ordre])
    hasard, valeurs = np.random.default_rng(graine), []
    for _ in range(tirages):
        poids = hasard.multinomial(noms.size, np.full(noms.size, 1 / noms.size))[codes]
        vrais, tous = np.cumsum(poids * positifs)[fins], np.cumsum(poids)[fins]
        if vrais[-1] == 0:
            continue  # aucun malveillant dans ce tirage
        valeurs.append(_aire(vrais / np.maximum(tous, 1), vrais / vrais[-1]))
    bas, haut = np.quantile(valeurs, [(1 - niveau) / 2, (1 + niveau) / 2])
    return float(bas), float(haut)


def alertes_groupees(scores, comptes, instants) -> tuple[np.ndarray, int]:
    """Score maximal de chaque couple (compte, jour), et nombre de jours calendaires de la période."""
    _, codes = np.unique(np.asarray(comptes), return_inverse=True)
    jours = np.asarray(instants, dtype="datetime64[D]").astype("int64")
    jours = jours - jours.min()
    nb_jours = int(jours.max()) + 1
    groupes, rang = np.unique(codes.astype("int64") * nb_jours + jours, return_inverse=True)
    maxima = np.full(groupes.size, -np.inf)
    np.maximum.at(maxima, rang, np.asarray(scores, dtype=float))
    return maxima, nb_jours


def seuil_pour_budget(scores, comptes, instants, alertes_par_jour: float) -> float:
    """Plus petit seuil qui respecte le budget moyen d'alertes. À choisir sur la validation, jamais sur le test."""
    maxima, nb_jours = alertes_groupees(scores, comptes, instants)
    tries, autorisees = np.sort(maxima)[::-1], int(alertes_par_jour * nb_jours)
    if autorisees >= tries.size:
        return float(tries[-1])
    retenus = tries[tries > tries[autorisees]]  # les ex aequo du premier score exclu sont exclus aussi
    return float(retenus[-1]) if retenus.size else float(np.nextafter(tries[0], np.inf))


@dataclass(frozen=True)
class Detection:
    coupable: str
    scenario: int | None
    debut: np.datetime64
    premiere_alerte: np.datetime64 | None

    @property
    def delai_heures(self) -> float | None:
        return None if self.premiere_alerte is None else float((self.premiere_alerte - self.debut) / np.timedelta64(1, "h"))


def detections_par_personne(scores, etiquettes, coupables, instants, seuil: float, scenarios=None) -> list[Detection]:
    """Une personne est détectée si l'un de SES événements malveillants est signalé.

    Une fausse alerte sur cette personne, avant ou pendant les faits, ne compte pas comme une détection.
    Seuls les événements malveillants ont un coupable : les autres valeurs de `coupables` ne sont pas lues.
    """
    positif = np.asarray(etiquettes, dtype=bool)
    scores, coupables = np.asarray(scores, dtype=float)[positif], np.asarray(coupables)[positif]
    instants = np.asarray(instants, dtype="datetime64[s]")[positif]
    scenarios = None if scenarios is None else np.asarray(scenarios)[positif]
    resultat = []
    for nom in np.unique(coupables):
        siens = coupables == nom
        signales = instants[siens & (scores >= seuil)]
        resultat.append(Detection(
            coupable=str(nom),
            scenario=None if scenarios is None else int(scenarios[siens][0]),
            debut=instants[siens].min(),
            premiere_alerte=signales.min() if signales.size else None,
        ))
    return resultat


def bilan(scores, etiquettes, comptes, coupables, instants, seuil: float, scenarios=None) -> dict:
    """Toutes les mesures d'une période, par événement et par personne, prêtes à être enregistrées en JSON."""
    scores, etiquettes = _preparer(scores, etiquettes)
    signale = scores >= seuil
    vrais, signales, positifs = int((signale & etiquettes).sum()), int(signale.sum()), int(etiquettes.sum())
    maxima, nb_jours = alertes_groupees(scores, comptes, instants)
    alertes = int((maxima >= seuil).sum())
    personnes = detections_par_personne(scores, etiquettes, coupables, instants, seuil, scenarios)
    delais = [d.delai_heures for d in personnes if d.premiere_alerte is not None]
    par_scenario = {}
    for d in personnes if scenarios is not None else []:
        ligne = par_scenario.setdefault(str(d.scenario), {"personnes": 0, "detectees": 0})
        ligne["personnes"] += 1
        ligne["detectees"] += d.premiere_alerte is not None
    return {
        "evenements": int(scores.size), "positifs": positifs, "taux_positifs": positifs / scores.size,
        "auc_pr": precision_moyenne(scores, etiquettes), "seuil": float(seuil),
        "precision": vrais / signales if signales else 0.0, "rappel": vrais / positifs,
        "f1": 2 * vrais / (signales + positifs),
        "jours": nb_jours, "alertes": alertes, "alertes_par_jour": alertes / nb_jours,
        "personnes_malveillantes": len(personnes), "personnes_detectees": len(delais),
        "delai_median_heures": float(np.median(delais)) if delais else None, "par_scenario": par_scenario,
    }
