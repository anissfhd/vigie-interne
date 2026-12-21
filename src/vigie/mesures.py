"""Mesures d'évaluation, en numpy, sans Spark : elles s'appliquent aux scores rapatriés après la notation.

Trois niveaux, du plus technique au plus utile :
  - l'événement : une ligne de journal ;
  - la journée : un compte et un jour civil, c'est-à-dire ce qu'un analyste examine ;
  - la personne : un malveillant du corrigé. Elle n'est pas toujours titulaire du compte : dans le scénario 3, un
    administrateur agit sous le compte de son supérieur.

Spark fournit aussi une AUC-PR, mais il regroupe par défaut la courbe en 1 000 paquets, ce qui fausse une classe rare.
"""
from __future__ import annotations

from dataclasses import dataclass
from math import comb

import numpy as np


def _courbe(etiquettes: np.ndarray, scores: np.ndarray, poids: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Positifs et effectifs cumulés, du score le plus haut au plus bas. Les scores égaux forment un seul point."""
    ordre = np.argsort(-scores, kind="stable")
    fins = np.flatnonzero(np.append(np.diff(scores[ordre]) != 0, True))
    return np.cumsum((etiquettes * poids)[ordre])[fins], np.cumsum(poids[ordre])[fins]


def _aire(positifs: np.ndarray, effectifs: np.ndarray) -> float:
    if positifs[-1] <= 0:
        return float("nan")
    return float(np.sum(np.diff(positifs, prepend=0.0) / positifs[-1] * positifs / np.maximum(effectifs, 1e-12)))


def precision_moyenne(etiquettes, scores, poids=None) -> float:
    """AUC-PR sans interpolation. Un classement au hasard obtient le taux de positifs. Rend nan sans aucun positif."""
    etiquettes, scores = np.asarray(etiquettes, dtype=float), np.asarray(scores, dtype=float)
    if etiquettes.shape != scores.shape:
        raise ValueError("étiquettes et scores doivent avoir la même taille")
    if np.isnan(scores).any():
        raise ValueError("score manquant (nan) : il ne peut pas être classé")
    if not scores.size:
        return float("nan")
    return _aire(*_courbe(etiquettes, scores, np.ones_like(scores) if poids is None else np.asarray(poids, dtype=float)))


def intervalle_auc_pr(etiquettes, scores, employes, tirages: int = 1000, graine: int = 42) -> tuple[float, float]:
    """Intervalle à 95 % de l'AUC-PR, en tirant des EMPLOYÉS avec remise.

    Les événements d'un même compte se ressemblent : tirer des événements donnerait un intervalle trop étroit.
    """
    etiquettes, scores = np.asarray(etiquettes, dtype=float), np.asarray(scores, dtype=float)
    noms, codes = np.unique(np.asarray(employes), return_inverse=True)
    ordre = np.argsort(-scores, kind="stable")
    etiquettes, scores, codes = etiquettes[ordre], scores[ordre], codes.ravel()[ordre]
    fins = np.flatnonzero(np.append(np.diff(scores) != 0, True))
    hasard, aires = np.random.default_rng(graine), []
    for _ in range(tirages):
        poids = np.bincount(hasard.integers(0, noms.size, noms.size), minlength=noms.size)[codes].astype(float)
        aires.append(_aire(np.cumsum(etiquettes * poids)[fins], np.cumsum(poids)[fins]))
    bas, haut = np.nanpercentile(aires, [2.5, 97.5])
    return float(bas), float(haut)


def intervalle_proportion(succes: int, total: int, niveau: float = 0.95) -> tuple[float, float]:
    """Intervalle exact de Clopper-Pearson : adapté aux très petits effectifs, comme 14 personnes."""
    if not 0 <= succes <= total or total == 0:
        raise ValueError("il faut 0 <= succès <= total et total > 0")
    risque = (1 - niveau) / 2

    def au_plus(k: int, p: float) -> float:
        return sum(comb(total, i) * p ** i * (1 - p) ** (total - i) for i in range(k + 1))

    def resoudre(condition) -> float:  # condition(p) est vraie en dessous de la borne cherchée, fausse au-dessus
        bas, haut = 0.0, 1.0
        for _ in range(60):
            milieu = (bas + haut) / 2
            bas, haut = (milieu, haut) if condition(milieu) else (bas, milieu)
        return (bas + haut) / 2

    basse = 0.0 if succes == 0 else resoudre(lambda p: 1 - au_plus(succes - 1, p) < risque)
    haute = 1.0 if succes == total else resoudre(lambda p: au_plus(succes, p) > risque)
    return basse, haute


@dataclass(frozen=True)
class Journees:
    """Une ligne par compte et par jour civil : score maximal, et étiquette vraie si un événement du jour est malveillant."""
    employes: np.ndarray
    jours: np.ndarray
    scores: np.ndarray
    etiquettes: np.ndarray


def par_journee(employes, instants, scores, etiquettes) -> Journees:
    noms, codes = np.unique(np.asarray(employes), return_inverse=True)
    jours = np.asarray(instants, dtype="datetime64[D]").astype("int64")
    cles, rang = np.unique(np.stack([codes.ravel(), jours], axis=1), axis=0, return_inverse=True)
    rang = rang.ravel()
    maxima, positives = np.full(len(cles), -np.inf), np.zeros(len(cles), dtype=bool)
    np.maximum.at(maxima, rang, np.asarray(scores, dtype=float))
    np.logical_or.at(positives, rang, np.asarray(etiquettes, dtype=bool))
    return Journees(noms[cles[:, 0]], cles[:, 1].astype("datetime64[D]"), maxima, positives)


def jours_ouvres(debut, fin) -> int:
    """Jours du lundi au vendredi, bornes comprises."""
    return int(np.busday_count(np.datetime64(debut, "D"), np.datetime64(fin, "D") + 1))


def seuil_budget(scores_journees, nb_jours_ouvres: int, budget: float) -> float:
    """Plus petit score qui respecte le budget moyen d'alertes par jour ouvré. N'utilise aucune étiquette.

    Rend l'infini si même le meilleur score est partagé par trop de journées. À fixer sur la validation, jamais sur le test.
    """
    scores = np.sort(np.asarray(scores_journees, dtype=float))
    valeurs, premiers = np.unique(scores, return_index=True)
    convient = scores.size - premiers <= budget * nb_jours_ouvres  # nombre de journées de score >= valeur
    return float(valeurs[convient][0]) if convient.any() else float("inf")


def rappel_par_classement(journees: Journees, budget: int) -> float:
    """Rappel par journée si l'analyste ouvre les `budget` premières journées de chaque date. Compare sans seuil.

    Les journées à égalité au rang de coupure se partagent les places qui restent : chacune compte pour
    places restantes / journées à égalité. Le rappel ne dépend donc ni de l'ordre des lignes ni des pseudonymes.
    """
    poids = np.zeros(journees.scores.size, dtype=float)
    for jour in np.unique(journees.jours) if budget > 0 else ():
        du_jour = np.flatnonzero(journees.jours == jour)
        scores = np.nan_to_num(journees.scores[du_jour], nan=-np.inf)  # un score manquant passe en dernier
        if scores.size <= budget:
            poids[du_jour] = 1.0
            continue
        coupure = np.sort(scores)[::-1][budget - 1]
        au_dessus, egales = scores > coupure, scores == coupure
        poids[du_jour[au_dessus]] = 1.0
        poids[du_jour[egales]] = (budget - au_dessus.sum()) / egales.sum()
    positives = int(journees.etiquettes.sum())
    return float(poids[journees.etiquettes].sum() / positives) if positives else float("nan")


@dataclass(frozen=True)
class Detection:
    """Résultat pour une personne malveillante, d'après SES événements étiquetés seulement."""
    personne: str
    scenario: int
    nb_positifs: int
    premier_positif: np.datetime64
    premiere_alerte: np.datetime64 | None
    part_evitable: float  # part de ses actes survenus après la première alerte

    @property
    def detectee(self) -> bool:
        return self.premiere_alerte is not None

    @property
    def delai_heures(self) -> float | None:
        return float((self.premiere_alerte - self.premier_positif) / np.timedelta64(1, "h")) if self.detectee else None


def detections(personnes, scenarios, instants, scores, seuil: float) -> list[Detection]:
    """À appeler avec les événements malveillants seulement. Une fausse alerte sur la même personne ne compte donc pas."""
    personnes, scenarios = np.asarray(personnes), np.asarray(scenarios)
    instants, scores = np.asarray(instants, dtype="datetime64[s]"), np.asarray(scores, dtype=float)
    resultat = []
    for personne in np.unique(personnes):
        siens = personnes == personne
        signales = instants[siens & (scores >= seuil)]
        alerte = signales.min() if signales.size else None
        resultat.append(Detection(
            str(personne), int(scenarios[siens][0]), int(siens.sum()), instants[siens].min(), alerte,
            float((instants[siens] > alerte).mean()) if signales.size else 0.0,
        ))
    return resultat


def bilan(employes, instants, scores, etiquettes, personnes, scenarios, seuil: float, nb_jours_ouvres: int) -> dict:
    """Mesures d'une période à un seuil donné, prêtes pour JSON. `personnes` et `scenarios` ne sont lus que pour les positifs."""
    scores, positif = np.asarray(scores, dtype=float), np.asarray(etiquettes, dtype=bool)
    instants = np.asarray(instants, dtype="datetime64[s]")
    journees = par_journee(employes, instants, scores, positif)
    signalees = journees.scores >= seuil
    vraies = int((signalees & journees.etiquettes).sum())
    trouvees = detections(np.asarray(personnes)[positif], np.asarray(scenarios)[positif], instants[positif], scores[positif], seuil)
    delais = [d.delai_heures for d in trouvees if d.detectee]
    par_scenario = {
        str(s): {"personnes": sum(d.scenario == s for d in trouvees), "detectees": sum(d.scenario == s and d.detectee for d in trouvees)}
        for s in sorted({d.scenario for d in trouvees})
    }
    return {
        "evenements": int(scores.size), "positifs": int(positif.sum()),
        "journees": int(journees.scores.size), "journees_malveillantes": int(journees.etiquettes.sum()),
        "jours_ouvres": nb_jours_ouvres, "seuil": float(seuil),
        "aucpr_evenement": precision_moyenne(positif, scores),
        "aucpr_journee": precision_moyenne(journees.etiquettes, journees.scores),
        "alertes": int(signalees.sum()), "alertes_par_jour_ouvre": int(signalees.sum()) / nb_jours_ouvres,
        "precision_journee": vraies / int(signalees.sum()) if signalees.any() else None,
        "rappel_journee": vraies / int(journees.etiquettes.sum()) if journees.etiquettes.any() else None,
        "personnes": len(trouvees), "personnes_detectees": len(delais),
        "delai_median_heures": float(np.median(delais)) if delais else None,
        "part_evitable_moyenne": float(np.mean([d.part_evitable for d in trouvees])) if trouvees else None,
        "par_scenario": par_scenario,
    }
