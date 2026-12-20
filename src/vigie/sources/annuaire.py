"""Annuaire LDAP mensuel -> versions datées des tables `employes` et `habilitations`.

Le fichier du mois M décrit la FIN du mois M : un départ constaté dans ce fichier prend effet le 1er du mois M+1. Le dater
du début du mois annoncerait la réponse au modèle, car les 70 malveillants quittent tous l'entreprise.
"""
from __future__ import annotations

import csv
from pathlib import Path

from vigie.sources.contrat import mois_suivant, revue_usb

COLONNES = ["employee_name", "user_id", "email", "role", "business_unit", "functional_unit", "department", "team", "supervisor"]
FONCTION_ADMINISTRATEUR = "ITAdmin"
ORDRE_TABLES = {"employes": 0, "habilitations": 1}


def lire_annuaires(dossier: Path) -> dict[str, dict[str, dict]]:
    """{mois : {identifiant : ligne LDAP}}, dans l'ordre des mois."""
    annuaires = {}
    for chemin in sorted(dossier.glob("????-??.csv")):
        with open(chemin, encoding="utf-8", newline="") as flux:
            lecteur = csv.DictReader(flux)
            if lecteur.fieldnames != COLONNES:
                raise ValueError(f"{chemin.name} : colonnes inattendues {lecteur.fieldnames}")
            annuaires[chemin.stem] = {ligne["user_id"]: ligne for ligne in lecteur}
    if not annuaires:
        raise ValueError(f"aucun annuaire mensuel dans {dossier}")
    return annuaires


def premier_du_mois(mois: str) -> str:
    return f"{mois}-01T00:00:00"


def _employe(ligne: dict, identifiants: dict, date_effet: str, mois_depart: str | None = None) -> dict:
    responsable = ligne["supervisor"]
    if responsable and responsable not in identifiants:
        raise ValueError(f"responsable inconnu pour {ligne['user_id']}")
    return {"date_effet": date_effet, "table": "employes", "valeurs": {
        "id_employe": ligne["user_id"], "nom_complet": ligne["employee_name"], "courriel": ligne["email"], "fonction": ligne["role"],
        "unite_activite": int(ligne["business_unit"]), "unite_fonctionnelle": ligne["functional_unit"] or None,
        "departement": ligne["department"] or None, "equipe": ligne["team"] or None,
        "id_responsable": identifiants.get(responsable), "statut": "parti" if mois_depart else "actif",
        "mois_depart": mois_depart, "date_effet": date_effet, "origine": "ldap",
    }}


def _habilitation(employe: str, type_habilitation: str, statut: str, motif: str, date_effet: str, origine: str) -> dict:
    return {"date_effet": date_effet, "table": "habilitations", "valeurs": {
        "id_employe": employe, "type_habilitation": type_habilitation, "statut": statut, "motif": motif,
        "date_effet": date_effet, "origine": origine,
    }}


def construire_changements(annuaires: dict, usages_usb: dict) -> tuple[list[dict], dict]:
    """Toutes les versions des deux tables, triées par date d'effet, et le bilan des mouvements.

    Le premier annuaire donne l'état initial. `usages_usb` : {mois : employés ayant branché une clé}. Les droits USB sont
    simulés à partir de cet usage ; tout le reste vient de l'annuaire.
    """
    mois = list(annuaires)
    identifiants = {ligne["employee_name"]: e for annuaire in annuaires.values() for e, ligne in annuaire.items()}
    administrateurs, changements = set(), []
    bilan = {"departs": 0, "arrivees": 0, "modifications": 0, "departs_par_mois": {}}

    def ajouter_employe(employe, ligne, date_effet, mois_depart=None):
        changements.append(_employe(ligne, identifiants, date_effet, mois_depart))
        administre = ligne["role"] == FONCTION_ADMINISTRATEUR and not mois_depart
        if administre and employe not in administrateurs:
            administrateurs.add(employe)
            changements.append(_habilitation(employe, "administration", "active", "fonction", date_effet, "ldap"))
        elif not administre and employe in administrateurs:
            administrateurs.remove(employe)
            motif = "depart" if mois_depart else "fonction"
            changements.append(_habilitation(employe, "administration", "revoquee", motif, date_effet, "ldap"))

    for employe, ligne in annuaires[mois[0]].items():
        ajouter_employe(employe, ligne, premier_du_mois(mois_suivant(mois[0])))

    droits, dernier_usage = {}, {}
    for precedent, courant in zip(mois, mois[1:]):
        avant, apres, date_effet = annuaires[precedent], annuaires[courant], premier_du_mois(mois_suivant(courant))
        partis = avant.keys() - apres.keys()
        for employe in partis:
            ajouter_employe(employe, avant[employe], date_effet, mois_depart=courant)
        for employe in apres.keys() - avant.keys():  # peut agir dès le début du mois où il apparaît
            ajouter_employe(employe, apres[employe], premier_du_mois(courant))
        modifies = [e for e in apres.keys() & avant.keys() if apres[e] != avant[e]]
        for employe in modifies:
            ajouter_employe(employe, apres[employe], date_effet)
        bilan["departs"] += len(partis)
        bilan["departs_par_mois"][courant] = len(partis)
        bilan["arrivees"] += len(apres.keys() - avant.keys())
        bilan["modifications"] += len(modifies)
        for employe, statut, motif in revue_usb(courant, mois[1], usages_usb.get(courant, set()), apres.keys(), droits, dernier_usage):
            origine = "ldap" if motif == "depart" else "simulation"
            changements.append(_habilitation(employe, "usb", statut, motif, date_effet, origine))

    changements.sort(key=lambda c: (
        c["date_effet"], ORDRE_TABLES[c["table"]], c["valeurs"]["id_employe"], c["valeurs"].get("type_habilitation", "")))
    return changements, bilan
