"""Motifs, gravité, regroupement et explication des alertes : Python pur, sans Spark.

Un SIGNAL est un événement qui porte au moins un motif. Une ALERTE réunit tous les signaux d'un employé pour un jour.
Un message part à l'ouverture de l'alerte, puis seulement si sa gravité augmente.
Une alerte demande un examen humain : elle ne prouve rien et ne sanctionne personne.
"""
from __future__ import annotations

from hashlib import sha256

JOUR = 86400
JOURS_OBSERVATION = 20  # journées actives nécessaires avant qu'un score puisse déclencher une alerte
JOURS_SILENCE = 7       # une règle de conformité seule ne rouvre pas d'alerte pour le même employé avant ce délai

GRAVITES = ("faible", "moyenne", "elevee", "critique")
MOTIFS = ("score_modele", "compte_parti", "usb_sans_habilitation", "poste_autrui_hors_horaires")
MOTIFS_SANS_SILENCE = frozenset({"score_modele", "compte_parti"})


def motifs(evenement: dict, variables: dict, contexte: dict, score: float, seuil: float,
           jours_observation: int = JOURS_OBSERVATION) -> list[str]:
    """Raisons de signaler l'événement.

    `variables` vient de profil.avancer. `contexte` décrit l'employé À LA DATE de l'événement : statut_employe et usb_autorise.
    usb_autorise vaut None tant qu'aucune décision sur les droits USB n'existe : la règle ne s'applique pas encore.
    """
    raisons, type_evenement = [], evenement["type_evenement"]
    if score >= seuil and variables["jours_historique"] >= jours_observation:
        raisons.append("score_modele")
    if contexte["statut_employe"] == "parti":
        raisons.append("compte_parti")
    if type_evenement == "branchement_usb" and contexte["usb_autorise"] is not None and not contexte["usb_autorise"]:
        raisons.append("usb_sans_habilitation")
    if (type_evenement == "connexion" and evenement["relation_poste"] == "autrui" and not variables["est_admin"]
            and variables["hors_horaires_inhabituel"] >= 0.80 and variables["rarete_poste"] >= 0.90):
        raisons.append("poste_autrui_hors_horaires")
    return raisons


def gravite(raisons, score_max: float, seuil_critique: float) -> str:
    raisons = set(raisons)
    par_modele, score_critique = "score_modele" in raisons, score_max >= seuil_critique
    if "compte_parti" in raisons or (par_modele and score_critique and len(raisons) > 1):
        return "critique"
    if par_modele and (score_critique or len(raisons) > 1):
        return "elevee"
    return "moyenne" if par_modele or "usb_sans_habilitation" in raisons else "faible"


def identifiant_alerte(employe_pseudo: str, jour: int, version_variables: str) -> str:
    """Identifiant stable : rejouer les mêmes événements ne crée pas de seconde alerte."""
    return sha256(f"{employe_pseudo}|{jour}|{version_variables}".encode()).hexdigest()[:16]


def construire_alerte(signaux, seuil_critique: float, version_variables: str) -> dict:
    """Alerte d'un employé pour un jour, recalculée à partir de TOUS ses signaux : le résultat ne dépend pas des lots."""
    signaux = sorted({s["id_evenement"]: s for s in signaux}.values(), key=lambda s: (s["ts"], s["id_evenement"]))
    premier = signaux[0]
    employe_pseudo, jour = premier["employe_pseudo"], premier["ts"] // JOUR
    if any((s["employe_pseudo"], s["ts"] // JOUR) != (employe_pseudo, jour) for s in signaux):
        raise ValueError("une alerte ne réunit que les signaux d'un même employé et d'un même jour")
    raisons = sorted({m for s in signaux for m in s["motifs"]})
    score_max = max(s["score"] for s in signaux)
    return {
        "id_alerte": identifiant_alerte(employe_pseudo, jour, version_variables),
        "employe_pseudo": employe_pseudo,
        "jour": jour,
        "ts_premier_signal": premier["ts"],
        "ts_dernier_signal": signaux[-1]["ts"],
        "nb_signaux": len(signaux),
        "motifs": raisons,
        "score_max": score_max,
        "gravite": gravite(raisons, score_max, seuil_critique),
        "id_evenement_declencheur": premier["id_evenement"],
    }


def action_a_publier(alerte: dict, gravite_publiee: str | None, derniers_jours: dict,
                     jours_silence: int = JOURS_SILENCE) -> str | None:
    """« ouverture », « aggravation », ou None s'il n'y a rien à envoyer.

    `gravite_publiee` : gravité déjà envoyée pour cette alerte. `derniers_jours` : {motif : jour de la dernière alerte
    envoyée pour cet employé, avant aujourd'hui}.
    """
    if gravite_publiee is not None:
        return "aggravation" if GRAVITES.index(alerte["gravite"]) > GRAVITES.index(gravite_publiee) else None
    if MOTIFS_SANS_SILENCE.isdisjoint(alerte["motifs"]):
        recents = [m in derniers_jours and alerte["jour"] - derniers_jours[m] < jours_silence for m in alerte["motifs"]]
        if all(recents):
            return None
    return "ouverture"


def _nombre(valeur: float) -> str:
    return f"{valeur:.1f}".replace(".", ",")


def expliquer(variables: dict, maximum: int = 3) -> list[dict]:
    """Raisons lisibles par l'analyste, de la plus parlante à la moins parlante."""
    candidates = (
        ("exces_usb", variables["exces_usb"] >= 2,
         f"{variables['usb_24h']} branchements USB en 24 h, contre {_nombre(variables['usb_habitude'])} par jour d'habitude"),
        ("rarete_usb", variables["rarete_usb"] >= 0.80, "clé USB presque jamais utilisée auparavant"),
        ("hors_horaires_inhabituel", variables["hors_horaires_inhabituel"] >= 0.80,
         "activité hors des heures ouvrées, rare pour cet employé"),
        ("poste_autrui", variables["poste_autrui"] == 1 and variables["rarete_poste"] >= 0.90,
         "poste d'un collègue, presque jamais utilisé auparavant"),
        ("rarete_executable", variables["rarete_executable"] >= 0.80, "copie d'un programme exécutable, rare pour cet employé"),
        ("exces_copies", variables["exces_copies"] >= 2,
         f"{variables['copies_24h']} copies de fichiers en 24 h, contre {_nombre(variables['copies_habitude'])} par jour d'habitude"),
    )
    retenues = [{"variable": nom, "valeur": round(variables[nom], 3), "texte": texte} for nom, vraie, texte in candidates if vraie]
    return retenues[:maximum]
