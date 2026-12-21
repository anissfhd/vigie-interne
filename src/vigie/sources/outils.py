"""Outils communs aux programmes des sources : dates métier, registre des effacements, calendrier des changements RH et
des postes, temps métier déjà atteint dans Kafka, journaux locaux et mesures du rapport."""
from __future__ import annotations

import argparse
import csv
import json
import signal
import time
from collections.abc import Callable, Iterable
from contextlib import contextmanager
from datetime import datetime
from itertools import groupby
from pathlib import Path

from vigie import config, pseudo
from vigie.sources import contrat
from vigie.sources import topics as kafka
from vigie.sources.base_rh import INCONNU

FORMAT = "%Y-%m-%dT%H:%M:%S"


def texte(instant: datetime) -> str:
    return instant.strftime(FORMAT)


def date_metier(valeur: str) -> str:
    """Option d'une date métier : AAAA-MM-JJ ou AAAA-MM-JJTHH:MM:SS, rendue au format des messages."""
    try:
        instant = datetime.fromisoformat(valeur)
    except ValueError as erreur:
        raise argparse.ArgumentTypeError(f"date attendue (AAAA-MM-JJ ou AAAA-MM-JJTHH:MM:SS) : {valeur}") from erreur
    if instant.tzinfo is not None:
        raise argparse.ArgumentTypeError("le temps métier n'a pas de fuseau")
    return texte(instant)


def identifiants_rh(changements: Iterable[dict]) -> set[str]:
    return {c["valeurs"]["id_employe"] for c in changements if c["table"] == "employes"}


# --- Registre des effacements ---------------------------------------------------------------------------------------------

def effaces(base, identifiants: Iterable[str]) -> set[str]:
    """Identifiants dont l'empreinte est au registre : on ne les envoie plus, et on ne les recrée jamais."""
    empreintes = base.empreintes_effacees()
    if not empreintes:
        return set()
    cle = config.cle("VIGIE_CLE_REGISTRE")
    return {i for i in identifiants if pseudo.empreinte_registre(cle, i) in empreintes}


def filtrer_changements(changements: Iterable[dict], effaces: set[str]) -> list[dict]:
    """Retire les lignes des employés effacés, et leur identifiant quand ils sont responsables d'un autre."""
    sortie = []
    for c in changements:
        valeurs = c["valeurs"]
        if valeurs["id_employe"] in effaces:
            continue
        if valeurs.get("id_responsable") in effaces:
            c = {**c, "valeurs": {**valeurs, "id_responsable": None}}
        sortie.append(c)
    return sortie


def postes_publies(postes: Iterable[dict], effaces: set[str]) -> list[dict]:
    """Messages de ref.postes : un titulaire effacé devient nul, le poste reste attribué (donnees.md, § 4)."""
    return [{**p, "id_employe_attribue": None, "part_titulaire": None} if p.get("id_employe_attribue") in effaces else p
            for p in postes]


def grouper(objets: Iterable[dict]) -> list[tuple[str, list[dict]]]:
    """Groupes de même date d'effet, dans l'ordre des dates, l'ordre interne étant gardé."""
    tries = sorted(objets, key=lambda o: o["date_effet"])  # tri stable
    return [(date_effet, list(groupe)) for date_effet, groupe in groupby(tries, key=lambda o: o["date_effet"])]


# --- Calendrier des changements RH et des postes -----------------------------------------------------------------------

class Calendrier:
    """Changements RH et postes préparés, appliqués dans l'ordre des dates d'effet quand le temps métier les atteint.

    À la sortie de `atteindre(t)`, tout ce qui prend effet au plus tard à t est dans Kafka : les changements RH ont été lus
    dans leur topic CDC (barrière), les postes ont été confirmés par Kafka. Une activité datée de t peut donc partir.
    `barriere` à None : les changements RH ne sont pas appliqués (Kafka Connect absent), seuls les postes le sont.
    """

    def __init__(self, base, emetteur, barriere, topics: kafka.Topics, changements: list[dict], postes: list[dict],
                 publies: dict[str, bytes]):
        self.base, self.emetteur, self.barriere, self.topics = base, emetteur, barriere, topics
        self.groupes = grouper(changements) if barriere is not None else []
        self.postes = grouper(postes)
        self.publies = dict(publies)  # dernière valeur de chaque poste déjà dans ref.postes
        self.rang_rh = self.rang_postes = 0
        self.lignes_rh = self.postes_envoyes = 0
        self.duree_rh = 0.0

    def prochaine_date(self) -> str | None:
        """Prochaine date d'effet encore à appliquer, ou None."""
        dates = []
        if self.rang_rh < len(self.groupes):
            dates.append(self.groupes[self.rang_rh][0])
        if self.rang_postes < len(self.postes):
            dates.append(self.postes[self.rang_postes][0])
        return min(dates, default=None)

    def atteindre(self, instant: str) -> None:
        while self.rang_rh < len(self.groupes) and self.groupes[self.rang_rh][0] <= instant:
            debut = time.monotonic()
            self.barriere.noter()
            _, modifies = self.base.ecrire(changements=self.groupes[self.rang_rh][1])
            self.barriere.attendre(modifies)
            self.lignes_rh += len(modifies)
            self.duree_rh += time.monotonic() - debut  # prix de la garantie G1 pendant le rejeu
            self.rang_rh += 1
        envoyes = 0
        while self.rang_postes < len(self.postes) and self.postes[self.rang_postes][0] <= instant:
            for poste in self.postes[self.rang_postes][1]:
                valeur = contrat.encoder(poste)
                if self.publies.get(poste["id_poste"]) != valeur:  # une reprise ne republie pas un poste inchangé
                    self.emetteur.envoyer(self.topics.postes, poste["id_poste"].encode(), valeur)
                    self.publies[poste["id_poste"]] = valeur
                    envoyes += 1
            self.rang_postes += 1
        if envoyes:
            self.emetteur.vider()
            self.postes_envoyes += envoyes


# --- Temps métier déjà atteint dans Kafka --------------------------------------------------------------------------------

def dernier_temps_metier(lus: Iterable[kafka.Lu], coffre: dict[str, tuple[str, bytes]]) -> datetime | None:
    """Plus grande date métier valide parmi des messages d'activité lus dans Kafka.

    Les messages qui ne s'ouvrent pas ou que contrat.controler refuse (une date de 2099, par exemple) sont ignorés :
    sinon une seule anomalie bloquerait l'horloge du générateur pour toujours.
    """
    par_pseudo = {nom: cle for nom, cle in coffre.values()}
    connus = set(coffre) - {INCONNU}
    plus_grand = None
    for lu in lus:
        cle = par_pseudo.get((lu.cle or b"").decode(errors="replace"))
        if cle is None or not lu.valeur:
            continue
        try:
            clair = pseudo.ouvrir(lu.valeur, cle, lu.cle.decode())
        except Exception:  # noqa: BLE001 - valeur abîmée ou scellée avec une autre clé
            continue
        if not contrat.controler(clair, connus):
            horodatage = json.loads(clair)["horodatage"]
            plus_grand = max(plus_grand or horodatage, horodatage)
    return datetime.fromisoformat(plus_grand) if plus_grand else None


# --- Journaux locaux, mesures, arrêt -------------------------------------------------------------------------------------

def ajouter_csv(chemin: Path, colonnes: tuple[str, ...], lignes: Iterable[Iterable]) -> None:
    """Ajoute des lignes à un journal CSV local (donnees/<jeu>/journaux), en-tête compris s'il est nouveau."""
    chemin.parent.mkdir(parents=True, exist_ok=True)
    nouveau = not chemin.exists()
    with open(chemin, "a", encoding="utf-8", newline="") as flux:
        ecrivain = csv.writer(flux, lineterminator="\n")
        if nouveau:
            ecrivain.writerow(colonnes)
        ecrivain.writerows(lignes)


def lire_csv(chemin: Path) -> list[dict]:
    if not chemin.exists():
        return []
    with open(chemin, encoding="utf-8", newline="") as flux:
        return list(csv.DictReader(flux))


def deposer_mesures(nom: str, mesures: dict, sortie: Callable = print) -> None:
    """Mesures du rapport, seulement sur les vraies données : un chiffre du jeu d'essai n'a rien à faire dans le rapport."""
    if config.jeu() != "cert":
        sortie(f"(jeu « {config.jeu()} » : mesures non déposées)")
        return
    try:
        chemin = config.ecrire_mesures(nom, mesures)
        sortie(f"mesures déposées dans {chemin}")
    except OSError as erreur:
        sortie(f"ATTENTION : mesures non écrites ({erreur})")


@contextmanager
def arret_propre():
    """SIGTERM (docker stop) se comporte comme Ctrl-C : le programme confirme ce qui est parti avant de s'arrêter."""
    def interrompre(_signal, _cadre):
        raise KeyboardInterrupt

    try:
        precedent = signal.signal(signal.SIGTERM, interrompre)
    except ValueError:  # hors du fil principal : laisser le comportement par défaut
        yield
        return
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, precedent)
