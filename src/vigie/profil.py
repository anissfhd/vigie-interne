"""Profil borné d'un employé et variables du modèle : Python pur, aucune dépendance.

    profil, variables = avancer(profil, evenement, reglage)

Le même code sert à l'apprentissage (par lot) et à la détection (en flux) : le modèle reçoit donc en service exactement
ce qu'il a vu pendant l'apprentissage. Les variables ne dépendent que du passé de l'employé et de l'événement courant :
ni futur, ni identité, ni date.

Vocabulaire : une journée est « active » si elle contient au moins un événement, et « close » quand une autre commence.
"""
from __future__ import annotations

from math import log1p, sqrt

VERSION_PROFIL = 1

# Définition des heures ouvrées. La version v2, plus large, sert au rejeu Kappa.
REGLAGES = {
    "v1": {"version": "v1", "debut": 8, "fin": 18},
    "v2": {"version": "v2", "debut": 7, "fin": 20},
}

HEURE, JOUR = 3600, 86400
NB_JOURS = 60              # journées actives closes gardées en mémoire
NB_POSTES = 64             # postes gardés en mémoire
PLAFOND_PAUSE = 7 * JOUR
MASQUE_JOURS = (1 << NB_JOURS) - 1
BIT_WEEKEND = 1 << 24      # dans le masque d'une journée : bits 0 à 23 = heures vues, bit 24 = week-end

# Ordre logique de deux événements datés de la même seconde.
RANG = {"connexion": 0, "branchement_usb": 1, "copie_fichier": 2, "retrait_usb": 3, "deconnexion": 4}
EXECUTABLES = frozenset({"exe"})

CHAMPS = ("id_evenement", "ts", "type_evenement", "poste", "relation_poste", "extension", "est_admin")

VARIABLES = (
    "est_connexion", "est_usb", "est_copie", "est_fermeture",
    "hors_horaires", "est_weekend", "rarete_heure", "hors_horaires_inhabituel",
    "nb_usb_24h", "exces_usb", "exces_usb_7j", "rarete_usb", "usb_inhabituel_hors_horaires",
    "nb_copies_24h", "exces_copies", "est_executable", "rarete_executable",
    "poste_autrui", "rarete_poste", "nb_postes_24h",
    "nb_connexions_24h", "exces_connexions", "log_pause",
    "est_admin",
)
# Rendus avec les variables pour les règles et les explications, mais jamais donnés au modèle.
CONTROLES = (
    "jours_historique", "usb_24h", "usb_habitude", "copies_24h", "copies_habitude", "part_jours_hors_horaires", "en_retard",
)


def profil_vide(reglage: dict) -> dict:
    """Profil d'un employé inconnu. Il ne contient que des types acceptés par JSON."""
    return {
        "v": VERSION_PROFIL,
        "reglage": reglage["version"],
        "cle": None,     # [ts, rang, id] du dernier événement compté
        "jour": None,    # journée en cours, en jours depuis 1970
        "cours": None,   # compteurs de la journée en cours : [jour, connexions, usb, copies, exécutables, masque]
        "jours": [],     # journées actives closes, la plus ancienne d'abord, au même format
        "heures": {},    # {heure absolue : [connexions, usb, copies]} pour les 24 dernières tranches horaires
        "postes": {},    # {poste : [masque des journées closes, dernier ts, vu aujourd'hui]}
        "resume": None,  # habitudes tirées de "jours", recalculées une fois par journée
    }


def _masque_hors_horaires(reglage: dict) -> int:
    ouvrees = sum(1 << h for h in range(reglage["debut"], reglage["fin"]))
    return (0xFFFFFF & ~ouvrees) | BIT_WEEKEND


def _resumer(jours: list, hors_horaires: int, aujourdhui: int) -> dict:
    """Habitudes de l'employé, calculées sur ses journées actives closes."""
    n = len(jours)
    diviseur = n or 1
    recentes = [j for j in jours[-6:] if j[0] > aujourdhui - 7]
    return {
        "n": n,
        "connexions": sum(j[1] for j in jours) / diviseur,
        "usb": sum(j[2] for j in jours) / diviseur,
        "copies": sum(j[3] for j in jours) / diviseur,
        "j_usb": sum(1 for j in jours if j[2]),
        "j_exe": sum(1 for j in jours if j[4]),
        "j_hh": sum(1 for j in jours if j[5] & hors_horaires),
        "h": [sum(j[5] >> h & 1 for j in jours) for h in range(24)],
        "usb_6j": sum(j[2] for j in recentes),
        "k_6j": len(recentes),
    }


def _changer_de_journee(p: dict, jour: int, reglage: dict) -> None:
    """Clôt la journée en cours si l'événement ouvre une nouvelle journée. Ne revient jamais en arrière."""
    if p["jour"] is not None and jour <= p["jour"]:
        return
    if p["jour"] is not None:
        p["jours"].append(p["cours"])
        del p["jours"][:-NB_JOURS]
        for poste, etat in list(p["postes"].items()):
            etat[0], etat[2] = (etat[0] << 1 | etat[2]) & MASQUE_JOURS, 0
            if not etat[0]:
                del p["postes"][poste]  # inutilisé depuis 60 journées actives
    p["resume"] = _resumer(p["jours"], _masque_hors_horaires(reglage), jour)
    p["jour"], p["cours"] = jour, [jour, 0, 0, 0, 0, 0]


def _compter(p: dict, evenement: dict, ts: int, weekend: bool) -> None:
    """Ajoute l'événement courant aux compteurs : il est connu au moment où on calcule son score."""
    heures, cours, type_evenement = p["heures"].setdefault(str(ts // HEURE), [0, 0, 0]), p["cours"], evenement["type_evenement"]
    if type_evenement == "connexion":
        heures[0] += 1
        cours[1] += 1
    elif type_evenement == "branchement_usb":
        heures[1] += 1
        cours[2] += 1
    elif type_evenement == "copie_fichier":
        heures[2] += 1
        cours[3] += 1
        cours[4] += evenement.get("extension") in EXECUTABLES
    cours[5] |= 1 << ts // HEURE % 24 | (BIT_WEEKEND if weekend else 0)

    postes, poste = p["postes"], evenement["poste"]
    if poste in postes:
        postes[poste][1:] = [ts, 1]
        return
    postes[poste] = [0, ts, 1]
    if len(postes) > NB_POSTES:
        del postes[min(postes, key=lambda nom: (postes[nom][1], nom))]  # on oublie le plus ancien


def _part(nb: int, n: int) -> float:
    """Part de journées passées, lissée : 0,5 quand il n'y a aucun historique."""
    return (nb + 0.5) / (n + 1.0)


def _exces(nb: float, habitude: float) -> float:
    """Écart à l'habitude, à l'échelle d'un comptage (racine de la moyenne), borné à [-5 ; 20]."""
    return min(20.0, max(-5.0, (nb - habitude) / sqrt(habitude + 1.0)))


def avancer(profil: dict | None, evenement: dict, reglage: dict = REGLAGES["v1"]) -> tuple[dict, dict]:
    """Fait entrer un événement dans le profil et rend (profil, variables et contrôles).

    `profil` vaut None pour un employé inconnu ; sinon il est modifié puis rendu. `evenement` contient CHAMPS, avec `ts` en
    secondes à l'heure de l'entreprise. Les événements d'un employé doivent suivre l'ordre (ts, rang, id_evenement) :
    un événement en retard ou en double reçoit des variables, mais ne change aucun compteur.
    """
    p = profil if profil is not None else profil_vide(reglage)
    if p["reglage"] != reglage["version"]:
        raise ValueError(f"profil construit avec le réglage {p['reglage']} : refaire le rejeu pour {reglage['version']}")

    ts, type_evenement = int(evenement["ts"]), evenement["type_evenement"]
    jour, heure = ts // JOUR, ts // HEURE % 24
    weekend = (jour + 3) % 7 >= 5  # le jour 0, 1er janvier 1970, était un jeudi
    cle = [ts, RANG[type_evenement], evenement["id_evenement"]]
    en_retard = p["cle"] is not None and cle <= p["cle"]
    pause = PLAFOND_PAUSE if p["cle"] is None else min(max(ts - p["cle"][0], 0), PLAFOND_PAUSE)

    _changer_de_journee(p, jour, reglage)
    for tranche in [t for t in p["heures"] if int(t) <= ts // HEURE - 24]:
        del p["heures"][tranche]
    connu = p["postes"].get(evenement["poste"])
    jours_poste = connu[0].bit_count() if connu else 0  # journées closes : l'usage d'aujourd'hui ne compte pas
    if not en_retard:
        _compter(p, evenement, ts, weekend)
        p["cle"] = cle

    r, n = p["resume"], p["resume"]["n"]
    connexions, usb, copies = (sum(c[i] for c in p["heures"].values()) for i in range(3))
    hors_horaires = weekend or not reglage["debut"] <= heure < reglage["fin"]
    hors_horaires_inhabituel = hors_horaires * (1.0 - _part(r["j_hh"], n))
    est_usb = type_evenement in ("branchement_usb", "retrait_usb")
    rarete_usb = est_usb * (1.0 - _part(r["j_usb"], n))
    est_executable = type_evenement == "copie_fichier" and evenement.get("extension") in EXECUTABLES

    valeurs = {
        "est_connexion": type_evenement == "connexion",
        "est_usb": est_usb,
        "est_copie": type_evenement == "copie_fichier",
        "est_fermeture": type_evenement in ("deconnexion", "retrait_usb"),
        "hors_horaires": hors_horaires,
        "est_weekend": weekend,
        "rarete_heure": 1.0 - _part(r["h"][heure], n),
        "hors_horaires_inhabituel": hors_horaires_inhabituel,
        "nb_usb_24h": log1p(usb),
        "exces_usb": _exces(usb, r["usb"]),
        "exces_usb_7j": _exces(r["usb_6j"] + p["cours"][2], r["usb"] * (r["k_6j"] + 1)),
        "rarete_usb": rarete_usb,
        "usb_inhabituel_hors_horaires": rarete_usb * hors_horaires_inhabituel,
        "nb_copies_24h": log1p(copies),
        "exces_copies": _exces(copies, r["copies"]),
        "est_executable": est_executable,
        "rarete_executable": est_executable * (1.0 - _part(r["j_exe"], n)),
        "poste_autrui": evenement.get("relation_poste") == "autrui",
        "rarete_poste": 1.0 - _part(jours_poste, n),
        "nb_postes_24h": log1p(sum(1 for etat in p["postes"].values() if etat[1] > ts - JOUR)),
        "nb_connexions_24h": log1p(connexions),
        "exces_connexions": _exces(connexions, r["connexions"]),
        "log_pause": log1p(pause),
        "est_admin": bool(evenement.get("est_admin")),
    }
    resultat = {nom: float(valeurs[nom]) for nom in VARIABLES}
    resultat.update(
        jours_historique=n,
        usb_24h=usb, usb_habitude=round(r["usb"], 2),
        copies_24h=copies, copies_habitude=round(r["copies"], 2),
        part_jours_hors_horaires=round(_part(r["j_hh"], n), 3),
        en_retard=int(en_retard),
    )
    return p, resultat
