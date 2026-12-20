"""Contrat des messages d'activité et règles de simulation : Python pur, bibliothèque standard seule.

La préparation, le générateur, les contrôles de qualité et les tests partagent ces fonctions : le format n'est écrit
qu'une fois. Toute simulation passe par `tirage`, reproductible et indépendant de l'ordre des appels.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta

from vigie.profil import RANG

GRAINE = os.environ.get("VIGIE_GRAINE", "vigie-2010")

# Journal CERT -> vocabulaire du projet.
PREFIXE = {"logon": "CNX", "device": "USB", "file": "FIC"}
JOURNAL = {"logon": "connexions", "device": "usb", "file": "fichiers"}
TYPE_EVENEMENT = {
    ("logon", "Logon"): "connexion", ("logon", "Logoff"): "deconnexion",
    ("device", "Connect"): "branchement_usb", ("device", "Disconnect"): "retrait_usb",
}
TYPES_PAR_JOURNAL = {
    "connexions": {"connexion", "deconnexion"}, "usb": {"branchement_usb", "retrait_usb"}, "fichiers": {"copie_fichier"},
}

# Premiers octets d'un fichier -> type réel, puis type attendu pour chaque extension.
ENTETES = (
    ("D0-CF-11-E0-A1-B1-1A-E1", "office"), ("25-50-44-46-2D", "pdf"), ("FF-D8", "jpeg"), ("50-4B-03-04", "zip"), ("4D-5A", "executable"),
)
TYPE_ATTENDU = {"doc": "office", "pdf": "pdf", "jpg": "jpeg", "zip": "zip", "exe": "executable", "txt": "texte"}

FORMAT_EMPLOYE = re.compile(r"[A-Z]{3}[0-9]{4}")
FORMAT_POSTE = re.compile(r"PC-[0-9]{4}")
FORMAT_EVENEMENT = re.compile(
    r"(CNX|USB|FIC)-[A-Z][0-9][A-Z][0-9]-[A-Z][0-9][A-Z]{2}[0-9]{2}[A-Z]{2}-[0-9]{4}[A-Z]{4}|GEN-[0-9A-F]{20}")
HORODATAGE_MIN, HORODATAGE_MAX = "2010-01-01T00:00:00", "2012-12-31T23:59:59"
OBLIGATOIRES = ("version", "id_evenement", "journal", "type_evenement", "horodatage", "id_employe", "id_poste", "origine")


# --- Conversion des journaux CERT -------------------------------------------------------------------------------------

def id_evenement(table: str, brut: str) -> str:
    """L'identifiant CERT n'est unique que dans son journal : le préfixe le rend unique partout."""
    return f"{PREFIXE[table]}-{brut.strip('{}')}"


def horodatage_iso(brut: str) -> str:
    return datetime.strptime(brut, "%m/%d/%Y %H:%M:%S").strftime("%Y-%m-%dT%H:%M:%S")


def type_reel(entete: str) -> str:
    for debut, nom in ENTETES:
        if entete == debut or entete.startswith(debut + "-"):
            return nom
    if re.fullmatch(r"[0-9A-F]{2}(-[0-9A-F]{2}){3}", entete) and all(0x20 <= int(o, 16) < 0x7F for o in entete.split("-")):
        return "texte"
    return "inconnu"


def decrire_fichier(nom: str, contenu: str) -> dict:
    """Quatre mesures remplacent le nom et le contenu du fichier, qui ne quittent jamais cette fonction."""
    mots = contenu.split()
    extension = nom.rsplit(".", 1)[-1].lower() if "." in nom else ""
    reel = type_reel(mots[0]) if mots else "inconnu"
    return {"extension": extension, "type_reel": reel,
            "extension_coherente": TYPE_ATTENDU.get(extension) == reel, "nb_mots": max(len(mots) - 1, 0)}


def vers_message(table: str, ligne: list[str]) -> dict:
    """`ligne` : id, date, user, pc, activity, ou bien id, date, user, pc, filename, content pour les copies."""
    copie = table == "file"
    return {
        "version": 1,
        "id_evenement": id_evenement(table, ligne[0]),
        "journal": JOURNAL[table],
        "type_evenement": "copie_fichier" if copie else TYPE_EVENEMENT[table, ligne[4]],
        "horodatage": horodatage_iso(ligne[1]),
        "id_employe": ligne[2],
        "id_poste": ligne[3],
        "fichier": decrire_fichier(ligne[4], ligne[5]) if copie else None,
        "origine": "rejeu",
    }


def encoder(message: dict) -> bytes:
    """Les mêmes données donnent toujours les mêmes octets : un second envoi se reconnaît."""
    return json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode()


def cle_tri(message: dict) -> tuple:
    return message["horodatage"], message["id_employe"], RANG[message["type_evenement"]], message["id_evenement"]


def controler(brut: bytes, employes_connus) -> list[str]:
    """Codes de rejet d'un message reçu ; liste vide s'il est valide."""
    try:
        m = json.loads(brut)
    except ValueError:
        return ["json_illisible"]
    if not isinstance(m, dict):
        return ["json_illisible"]
    codes = ["champ_absent"] if any(m.get(c) is None for c in OBLIGATOIRES) else []
    employe, poste, horodatage, type_evenement = (m.get(c) for c in ("id_employe", "id_poste", "horodatage", "type_evenement"))
    if employe is not None:
        if not FORMAT_EMPLOYE.fullmatch(str(employe)):
            codes.append("employe_invalide")
        elif employe not in employes_connus:
            codes.append("employe_inconnu")
    if poste is not None and not FORMAT_POSTE.fullmatch(str(poste)):
        codes.append("poste_invalide")
    if horodatage is not None:
        try:
            datetime.strptime(str(horodatage), "%Y-%m-%dT%H:%M:%S")
            if not HORODATAGE_MIN <= str(horodatage) <= HORODATAGE_MAX:
                codes.append("horodatage_hors_periode")
        except ValueError:
            codes.append("horodatage_invalide")
    if type_evenement is not None:
        if type_evenement not in RANG:
            codes.append("type_inconnu")
        elif m.get("journal") is not None and type_evenement not in TYPES_PAR_JOURNAL.get(m["journal"], ()):
            codes.append("journal_incoherent")
        elif (m.get("fichier") is not None) != (type_evenement == "copie_fichier"):
            codes.append("fichier_incoherent")
    return codes


# --- Tirage reproductible et calendrier -------------------------------------------------------------------------------

def tirage(*cles) -> float:
    """Nombre dans [0 ; 1[ qui ne dépend que de la graine et des clés."""
    texte = "|".join(map(str, (GRAINE, *cles)))
    return int.from_bytes(hashlib.sha256(texte.encode()).digest()[:8], "big") / 2**64


def mois_suivant(mois: str) -> str:
    annee, m = int(mois[:4]), int(mois[5:])
    return f"{annee + m // 12}-{m % 12 + 1:02d}"


def ecart_mois(avant: str, apres: str) -> int:
    return (int(apres[:4]) - int(avant[:4])) * 12 + int(apres[5:]) - int(avant[5:])


# --- Droits d'utiliser une clé USB (simulés, car CERT n'en contient aucun) ---------------------------------------------

def revue_usb(mois: str, premier_mois: str, usages: set, presents, etat: dict, dernier_usage: dict) -> list[tuple[str, str, str]]:
    """Revue mensuelle des droits : décisions (employé, statut, motif), datées du 1er du mois suivant.

    Elle ne regarde que l'usage passé, jamais le corrigé. `usages` : employés ayant branché une clé pendant `mois`.
    `presents` : employés encore là à la fin du mois. `etat` et `dernier_usage` sont mis à jour sur place.
    """
    for employe in usages:
        dernier_usage[employe] = mois
    decisions = []
    for employe in sorted(set(etat) | set(usages)):
        statut, nouveau = etat.get(employe), None
        if employe not in presents:
            if statut in ("active", "suspendue"):
                nouveau = ("revoquee", "depart")
        elif mois == premier_mois:
            nouveau = ("active", "usage_constate")
        elif statut != "active" and employe in usages and tirage("regularisation", mois, employe) < 0.5:
            nouveau = ("active", "regularisation")
        elif statut == "active" and ecart_mois(dernier_usage[employe], mois) >= 3:
            nouveau = ("suspendue", "non_usage")
        if nouveau:
            etat[employe] = nouveau[0]
            decisions.append((employe, *nouveau))
    return decisions


# --- Référentiel des postes -------------------------------------------------------------------------------------------

SEUIL_PARTAGE = 10  # employés différents à partir desquels un poste est considéré comme partagé


def construire_postes(connexions) -> tuple[list[dict], int]:
    """Attribue un poste à chaque employé d'après ses connexions (jour, employé, poste) du mois d'observation.

    Le poste principal d'un employé est celui où il vient le plus de jours ; à égalité, le moins partagé. Rend aussi le
    nombre de postes réclamés par plusieurs employés : le plus présent le garde.
    """
    jours, lignes, employes = defaultdict(set), Counter(), defaultdict(set)
    for jour, employe, poste in connexions:
        jours[employe, poste].add(jour)
        lignes[employe, poste] += 1
        employes[poste].add(employe)
    choix = {}
    for employe, poste in jours:
        if len(employes[poste]) < SEUIL_PARTAGE:
            rang = (-len(jours[employe, poste]), len(employes[poste]), -lignes[employe, poste], poste)
            choix[employe] = min(choix.get(employe, rang), rang)
    candidats = defaultdict(list)
    for employe, (*_, poste) in choix.items():
        candidats[poste].append((-len(jours[employe, poste]), -lignes[employe, poste], employe))
    postes, conflits = [], 0
    for poste in sorted(employes):
        titulaire = min(candidats[poste])[2] if poste in candidats else None
        conflits += len(candidats.get(poste, ())) > 1
        total = sum(lignes[employe, poste] for employe in employes[poste])
        postes.append({
            "version": 1, "id_poste": poste, "type_poste": "attribue" if titulaire else "partage",
            "id_employe_attribue": titulaire, "nb_employes": len(employes[poste]),
            "nb_jours": len(set().union(*(jours[employe, poste] for employe in employes[poste]))),
            "part_titulaire": round(lignes[titulaire, poste] / total, 3) if titulaire else None,
        })
    return postes, conflits


def relation_poste(employe: str, poste: dict | None, horodatage: str) -> str:
    """« personnel », « partage », « autrui », ou « inconnu » avant la publication du référentiel."""
    if poste is None or horodatage < poste["date_effet"]:
        return "inconnu"
    if poste["type_poste"] == "partage":
        return "partage"
    return "personnel" if poste["id_employe_attribue"] == employe else "autrui"


# --- Horloge et activité simulée après la fin des données --------------------------------------------------------------

class Horloge:
    """temps métier = départ + facteur x temps réel écoulé (lu avec time.monotonic)."""

    def __init__(self, depart: datetime, facteur: float, reel: float):
        self.depart, self.facteur, self.reel_initial = depart, facteur, reel

    def lire(self, reel: float) -> datetime:
        return self.depart + timedelta(seconds=int((reel - self.reel_initial) * self.facteur))


def prochain(dernier: datetime, heure: int, minute: int) -> datetime:
    """Première occurrence de HH:MM strictement après le dernier temps métier."""
    instant = dernier.replace(hour=heure, minute=minute, second=0, microsecond=0)
    return instant if instant > dernier else instant + timedelta(days=1)


def jour_modele(jour: date, employe: str, dernier_jour: date) -> date:
    """Un des quatre derniers jours réels qui portent le même nom (lundi, mardi...)."""
    plus_recent = dernier_jour - timedelta(days=(dernier_jour - jour).days % 7)
    return plus_recent - timedelta(days=7 * int(4 * tirage("jour", jour, employe)))


def identifiant_simule(*cles) -> str:
    return "GEN-" + hashlib.sha256("|".join(map(str, (GRAINE, *cles))).encode()).hexdigest()[:20].upper()


def evenements_du_jour(jour: date, modeles: dict, actifs, usb_actifs, dernier_jour: date) -> list[dict]:
    """Journée simulée : chaque employé présent rejoue une de ses vraies journées, décalée de 10 minutes au plus.

    `modeles[(date, employé)]` contient ses vrais messages triés. Sans droit USB actif, il n'utilise pas de clé.
    """
    sortie = []
    for employe in sorted(actifs):
        source = modeles.get((jour_modele(jour, employe, dernier_jour), employe), [])
        instants = [datetime.fromisoformat(m["horodatage"]) for m in source]
        decalage = timedelta(seconds=round((tirage("decalage", jour, employe) - 0.5) * 1200))
        if any((t + decalage).date() != t.date() for t in instants):
            decalage = timedelta(0)
        for rang, (message, instant) in enumerate(zip(source, instants)):
            if message["journal"] != "connexions" and employe not in usb_actifs:
                continue
            sortie.append({
                **message, "id_evenement": identifiant_simule(jour, employe, rang, message["type_evenement"]),
                "horodatage": datetime.combine(jour, (instant + decalage).time()).isoformat(), "origine": "generateur",
            })
    return sorted(sortie, key=cle_tri)


# (extension, type réel, cohérence, nombre de mots) : le dernier est un zip déguisé en texte.
FICHIERS_DEMO = (("zip", "zip", True, 60), ("pdf", "pdf", True, 55), ("doc", "office", True, 50), ("txt", "zip", False, 58))


def scenario_menace(nom: str, debut: datetime, employe: str, poste: str, copies: int) -> list[dict]:
    """Suite d'actes pour la démonstration : connexion, clé USB, copies toutes les 2 minutes, retrait, déconnexion."""
    etapes = [(0, "connexion"), (6, "branchement_usb")] + [(8 + 2 * i, "copie_fichier") for i in range(copies)]
    etapes += [(9 + 2 * copies, "retrait_usb"), (16 + 2 * copies, "deconnexion")]
    journal = {t: j for j, types in TYPES_PAR_JOURNAL.items() for t in types}
    sortie = []
    for rang, (minute, type_evenement) in enumerate(etapes):
        copie = type_evenement == "copie_fichier"
        fichier = dict(zip(("extension", "type_reel", "extension_coherente", "nb_mots"), FICHIERS_DEMO[(rang - 2) % 4])) if copie else None
        sortie.append({
            "version": 1, "id_evenement": identifiant_simule(debut.isoformat(), employe, rang, nom), "journal": journal[type_evenement],
            "type_evenement": type_evenement, "horodatage": (debut + timedelta(minutes=minute)).isoformat(),
            "id_employe": employe, "id_poste": poste, "fichier": fichier, "origine": "generateur",
        })
    return sortie
