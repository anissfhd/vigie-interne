"""Bilan d'un score sur une période : seuils par budget d'alertes, mesures, lignes de gold.mesures_modeles.

Python pur (numpy), sans Spark : les notes d'une période sont rapatriées une seule fois, puis toutes les mesures viennent
de vigie.mesures. La règle simple et les modèles passent exactement par ici, avec les mêmes budgets et le même calcul de
seuil (note modele.md, sections 8.4 et 9).

Noms des mesures : ceux de la colonne `mesure` de gold.mesures_modeles. MLflow et les fichiers du rapport les reçoivent
avec le préfixe de la période (val_, test_), le suffixe _bK pour le budget K et _sN pour le scénario N. Les mesures du
budget principal existent aussi sans suffixe : val_personnes_detectees est celle que lit vigie.promotion.
"""
from __future__ import annotations

import math
import os
import sys
import traceback
from dataclasses import dataclass, field

import numpy as np

from vigie import mesures

BUDGETS = (1, 2, 5, 10, 20)  # journées examinées par jour ouvré ; 5 par défaut, 1 pour la gravité critique
BUDGET_CRITIQUE = 1
SCENARIOS = (1, 2, 3)
# Du plus simple au plus complexe : à mesures égales, le plus simple l'emporte.
ALGORITHMES = ("regression_logistique", "foret_aleatoire", "gradient_boosting")
REGLE = "regle_simple"         # nom de la règle simple dans les mesures (colonne algorithme)
REGLE_EN_SERVICE = "regle"     # sa version : celle de service.REGLE et de supervision.versions_actives
# Mesures du budget principal recopiées sans suffixe de budget.
PRINCIPALES = ("seuil", "alertes", "alertes_par_jour_ouvre", "precision_journee", "rappel_journee", "rappel_classement",
               "personnes_detectees", "part_personnes", "delai_median_heures", "delai_max_heures", "part_evitable_moyenne")


@dataclass(frozen=True)
class Notes:
    """Un événement par ligne : compte, instant métier, score, étiquette et, pour un positif, coupable et scénario."""
    employes: np.ndarray
    instants: np.ndarray
    scores: np.ndarray
    etiquettes: np.ndarray
    personnes: np.ndarray
    scenarios: np.ndarray

    def __len__(self) -> int:
        return int(self.scores.size)


def notes(employes, secondes, scores, etiquettes, personnes, scenarios) -> Notes:
    """Notes à partir de colonnes rapatriées. `secondes` : instant métier en secondes depuis 1970 (pas de fuseau à gérer).

    Le coupable et le scénario ne sont gardés que pour les positifs : un négatif n'a ni l'un ni l'autre.
    """
    positif = np.asarray(etiquettes, dtype=float) > 0.5
    personnes = np.asarray(personnes, dtype=object)
    scenarios = np.nan_to_num(np.asarray(scenarios, dtype=float))
    return Notes(
        np.asarray(employes, dtype=str), np.asarray(secondes, dtype="int64").astype("datetime64[s]"),
        np.asarray(scores, dtype=float), positif,
        np.array([str(p) if vrai else "" for p, vrai in zip(personnes, positif)], dtype=str),
        np.where(positif, scenarios, 0).astype(int))


def budget_jour() -> int:
    """Budget principal d'alertes par jour ouvré : VIGIE_BUDGET_ALERTES, 5 par défaut (0,5 % de l'effectif CERT)."""
    budget = int(os.environ.get("VIGIE_BUDGET_ALERTES", "5"))
    if budget < 1:
        raise ValueError("VIGIE_BUDGET_ALERTES doit être un entier positif")
    return budget


def tous_les_budgets(budget: int | None = None) -> tuple[int, ...]:
    return tuple(sorted(set(BUDGETS) | {budget or budget_jour(), BUDGET_CRITIQUE}))


def seuils(n: Notes, jours_ouvres: int, budgets=BUDGETS) -> dict[int, float]:
    """Seuil de chaque budget, sans aucune étiquette. Il se fixe sur la validation et reste le même pour le test."""
    scores_journees = mesures.par_journee(n.employes, n.instants, n.scores, n.etiquettes).scores
    return {int(k): mesures.seuil_budget(scores_journees, jours_ouvres, k) for k in sorted(set(budgets))}


@dataclass
class Bilan:
    resume: dict[str, float] = field(default_factory=dict)  # nom -> valeur finie, sans préfixe de période
    lignes: list[tuple] = field(default_factory=list)       # (mesure, budget, scenario, valeur, borne_basse, borne_haute)
    detections: dict[int, list] = field(default_factory=dict)  # budget -> mesures.Detection de chaque personne

    def noter(self, mesure: str, valeur, budget: int | None = None, scenario: int | None = None,
              bornes: tuple | None = None) -> None:
        """Une valeur absente ou non définie (aucun positif, aucune alerte) n'est pas écrite : elle n'est pas nulle."""
        if valeur is None or not math.isfinite(float(valeur)):
            return
        basse, haute = (None, None) if bornes is None or any(b is None or not math.isfinite(b) for b in bornes) else bornes
        self.lignes.append((mesure, budget, scenario, float(valeur), basse, haute))
        nom = nom_mesure(mesure, budget, scenario)
        self.resume[nom] = float(valeur)
        if basse is not None:
            self.resume[nom + "_basse"], self.resume[nom + "_haute"] = float(basse), float(haute)


def nom_mesure(mesure: str, budget: int | None = None, scenario: int | None = None) -> str:
    return mesure + ("" if budget is None else f"_b{budget}") + ("" if scenario is None else f"_s{scenario}")


def evaluer(n: Notes, seuils_budget: dict[int, float], jours_ouvres: int, budget: int = 5,
            budget_critique: int = BUDGET_CRITIQUE, tirages: int = 1000) -> Bilan:
    """Toutes les mesures d'une période. `seuils_budget` vient de seuils(), calculé sur la validation.

    Les intervalles de l'AUC-PR tirent des employés entiers ; celui de la part de personnes détectées est exact
    (Clopper-Pearson) : avec 12 ou 14 personnes, une approximation normale serait fausse. Avec tirages=0, pas
    d'intervalle d'AUC-PR : c'est le cas des essais de la grille, dont seul le classement compte.
    """
    if budget not in seuils_budget or budget_critique not in seuils_budget:
        raise ValueError("il manque le seuil du budget principal ou du budget critique")
    b, positifs = Bilan(), int(n.etiquettes.sum())
    journees = mesures.par_journee(n.employes, n.instants, n.scores, n.etiquettes)
    b.noter("evenements", len(n))
    b.noter("positifs", positifs)
    b.noter("journees", journees.scores.size)
    b.noter("journees_malveillantes", int(journees.etiquettes.sum()))
    b.noter("jours_ouvres", jours_ouvres)
    if len(n):  # un classement au hasard obtient le taux de positifs : c'est la ligne « hasard » du rapport
        b.noter("taux_positifs_evenement", positifs / len(n))
        b.noter("taux_positifs_journee", float(journees.etiquettes.mean()))
    if positifs:
        b.noter("aucpr_evenement", mesures.precision_moyenne(n.etiquettes, n.scores),
                bornes=mesures.intervalle_auc_pr(n.etiquettes, n.scores, n.employes, tirages) if tirages else None)
        b.noter("aucpr_journee", mesures.precision_moyenne(journees.etiquettes, journees.scores),
                bornes=mesures.intervalle_auc_pr(journees.etiquettes, journees.scores, journees.employes, tirages)
                if tirages else None)
    for s in SCENARIOS:  # positifs d'un scénario contre tous les négatifs, positifs des autres scénarios retirés
        garder = ~n.etiquettes | (n.scenarios == s)
        if (n.etiquettes & (n.scenarios == s)).any():
            b.noter("aucpr_evenement", mesures.precision_moyenne(n.etiquettes[garder], n.scores[garder]), scenario=s)

    coupables = n.personnes[n.etiquettes]
    b.noter("personnes", np.unique(coupables).size)
    for s in SCENARIOS:
        b.noter("personnes", np.unique(coupables[n.scenarios[n.etiquettes] == s]).size, scenario=s)
    for k, seuil in sorted(seuils_budget.items()):
        _budget(b, n, journees, k, seuil, jours_ouvres)
    for nom in PRINCIPALES:
        for suffixe in ("", "_basse", "_haute"):
            if nom_mesure(nom, budget) + suffixe in b.resume:
                b.resume[nom + suffixe] = b.resume[nom_mesure(nom, budget) + suffixe]
    if math.isfinite(seuils_budget[budget_critique]):
        b.resume["seuil_critique"] = seuils_budget[budget_critique]
    return b


def _budget(b: Bilan, n: Notes, journees: mesures.Journees, k: int, seuil: float, jours_ouvres: int) -> None:
    """Mesures au seuil du budget k : alertes, précision, personnes retrouvées, délais."""
    r = mesures.bilan(n.employes, n.instants, n.scores, n.etiquettes, n.personnes, n.scenarios, seuil, jours_ouvres)
    trouvees = mesures.detections(n.personnes[n.etiquettes], n.scenarios[n.etiquettes], n.instants[n.etiquettes],
                                  n.scores[n.etiquettes], seuil)
    b.detections[k] = trouvees
    b.noter("seuil", seuil, k)
    b.noter("alertes", r["alertes"], k)
    b.noter("alertes_par_jour_ouvre", r["alertes_par_jour_ouvre"], k)
    b.noter("precision_journee", r["precision_journee"], k)
    b.noter("rappel_journee", r["rappel_journee"], k)
    b.noter("rappel_classement", mesures.rappel_par_classement(journees, k), k)
    detectees = [d for d in trouvees if d.detectee]
    b.noter("personnes_detectees", len(detectees), k)
    if trouvees:
        b.noter("part_personnes", len(detectees) / len(trouvees), k,
                bornes=mesures.intervalle_proportion(len(detectees), len(trouvees)))
        b.noter("part_evitable_moyenne", r["part_evitable_moyenne"], k)
    if detectees:
        b.noter("delai_median_heures", r["delai_median_heures"], k)
        b.noter("delai_max_heures", max(d.delai_heures for d in detectees), k)
    for s in SCENARIOS:
        du_scenario = [d for d in detectees if d.scenario == s]
        if any(d.scenario == s for d in trouvees):
            b.noter("personnes_detectees", len(du_scenario), k, s)
        if du_scenario:
            b.noter("delai_median_heures", float(np.median([d.delai_heures for d in du_scenario])), k, s)


def pour_decision(resume: dict[str, float]) -> dict[str, float]:
    """Les deux mesures lues par vigie.promotion.decider. Une AUC-PR non définie reste nan : decider s'arrête alors."""
    return {"val_aucpr_journee": resume.get("aucpr_journee", math.nan),
            "val_personnes_detectees": resume.get("personnes_detectees", 0.0)}


def avec_prefixe(prefixe: str, resume: dict[str, float]) -> dict[str, float]:
    """val_aucpr_journee, test_personnes_detectees_b5... : le nom dit toujours de quelle période vient la mesure."""
    return {f"{prefixe}_{nom}": valeur for nom, valeur in resume.items()}


def choisir(candidats: list[dict]) -> dict:
    """Candidat d'une session : meilleure AUC-PR par journée, puis plus de personnes détectées, puis le plus simple.

    Chaque candidat contient algorithme, val_aucpr_journee et val_personnes_detectees. Une AUC-PR non définie perd.
    """
    if not candidats:
        raise ValueError("aucun candidat")

    def cle(c: dict) -> tuple:
        aucpr = c.get("val_aucpr_journee", math.nan)
        rang = ALGORITHMES.index(c["algorithme"]) if c["algorithme"] in ALGORITHMES else len(ALGORITHMES)
        return (-aucpr if math.isfinite(aucpr) else math.inf, -c.get("val_personnes_detectees", 0.0), rang)

    return min(candidats, key=cle)


def courbe_pr(n: Notes) -> str:
    """Courbe précision-rappel par journée de compte, en CSV : un point par score distinct, du plus haut au plus bas."""
    j = mesures.par_journee(n.employes, n.instants, n.scores, n.etiquettes)
    ordre = np.argsort(-j.scores, kind="stable")
    scores, vraies = j.scores[ordre], np.cumsum(j.etiquettes[ordre])
    fins = np.flatnonzero(np.append(np.diff(scores) != 0, True))
    total = max(int(j.etiquettes.sum()), 1)
    lignes = ["score,journees_signalees,vraies_alertes,precision,rappel"]
    lignes += [f"{scores[i]!r},{i + 1},{int(vraies[i])},{vraies[i] / (i + 1):.6f},{vraies[i] / total:.6f}" for i in fins]
    return "\n".join(lignes) + "\n"


# --- Travaux : arrêts prévus et codes de sortie (docs/CONTRAT.md, section 5) ------------------------------------------

class Arret(RuntimeError):
    """Arrêt prévu d'un travail : un message clair suffit, le code de sortie est 2."""


def lancer(nom: str, travail, *arguments) -> int:
    """0 si le travail réussit, 2 sinon. Une erreur imprévue garde sa trace complète dans le journal du lanceur."""
    try:
        travail(*arguments)
        return 0
    except Arret as erreur:
        print(f"{nom} : {erreur}", file=sys.stderr)
        return 2
    except Exception:  # noqa: BLE001 : le lanceur n'attend que 0 ou 2
        traceback.print_exc()
        return 2


class LectureRefusee(Arret):
    """Le test a déjà été lu pour cette session : une nouvelle lecture doit être confirmée, puis comptée."""


def autoriser_lecture(lectures_session: int, confirmer: bool) -> None:
    """Le test se lit une fois par session, après la décision. Une lecture de plus demande --confirmer-test."""
    if lectures_session and not confirmer:
        raise LectureRefusee(f"le test a déjà été lu {lectures_session} fois pour cette session : relancer avec "
                             "--confirmer-test pour une nouvelle lecture, qui sera comptée et signalée")


# --- Mesures du rapport (outils/mesures_latex.py) ----------------------------------------------------------------------

POURCENTS = ("part_", "precision_", "rappel_", "taux_positifs_")
COMPTES = ("evenements", "positifs", "journees", "jours_ouvres", "personnes", "alertes", "nb_")


def pour_rapport(cle: str, valeur):
    """Valeur au format de outils/mesures_latex.py, choisi d'après le nom. None : valeur absente, à ne pas écrire."""
    if valeur is None or isinstance(valeur, str):
        return valeur
    if isinstance(valeur, bool):
        return "oui" if valeur else "non"
    if isinstance(valeur, int):
        return valeur
    valeur = float(valeur)
    if not math.isfinite(valeur):
        return None
    if any(mot in cle for mot in POURCENTS):
        return {"valeur": valeur, "pourcent": True, "decimales": 3 if "taux_positifs_" in cle else 1}
    if "delai_" in cle:
        return {"valeur": valeur, "decimales": 1, "unite": "h"}
    if "duree_" in cle:
        return {"valeur": valeur, "decimales": 0, "unite": "s"}
    if "par_jour" in cle:
        return {"valeur": valeur, "decimales": 2}
    if valeur.is_integer() and any(mot in cle for mot in COMPTES):
        return int(valeur)
    return {"valeur": valeur, "decimales": 3}


def rapport(mesures_brutes: dict) -> dict:
    """Prépare un fichier de mesures : chaque valeur absente ou non finie est retirée, jamais remplacée par zéro."""
    sortie = {}
    for cle, valeur in mesures_brutes.items():
        forme = pour_rapport(cle, valeur)
        if forme is not None:
            sortie[cle] = forme
    return sortie
