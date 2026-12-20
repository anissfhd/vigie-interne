"""Lecture du corrigé officiel de CERT r4.2 : quels événements sont malveillants, et de qui.

Le corrigé joue le rôle des résultats d'enquête. Il est chargé à part et n'entre jamais dans le flux d'activité.
Dossier attendu (extrait de answers.tar.bz2) : insiders.csv, puis r4.2-<scenario>/r4.2-<scenario>-<coupable>.csv.
"""
from __future__ import annotations

import csv
from collections.abc import Collection, Iterator
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

FORMAT_DATE = "%m/%d/%Y %H:%M:%S"
SOURCES_RETENUES = ("logon", "device", "file")


@dataclass(frozen=True)
class Enquete:
    """Une personne malveillante et la période de ses actes."""
    coupable: str
    scenario: int
    debut: datetime
    fin: datetime
    fichier: str


@dataclass(frozen=True)
class EvenementMalveillant:
    source: str
    id_source: str  # unique dans son journal seulement : la clé est (source, id_source)
    instant: datetime
    compte: str  # compte enregistré dans le journal
    coupable: str  # personne qui agit : différente du compte en cas d'usurpation (scénario 3)
    poste: str
    scenario: int


def lire_enquetes(dossier: Path, version: str = "4.2") -> list[Enquete]:
    with open(dossier / "insiders.csv", encoding="utf-8", newline="") as flux:
        lignes = [l for l in csv.DictReader(flux) if l["dataset"] == version]
    if not lignes:
        raise ValueError(f"aucune personne pour la version {version} dans {dossier / 'insiders.csv'}")
    return [
        Enquete(l["user"], int(l["scenario"]), datetime.strptime(l["start"], FORMAT_DATE),
                datetime.strptime(l["end"], FORMAT_DATE), l["details"])
        for l in lignes
    ]


def lire_evenements(
    dossier: Path, enquetes: Collection[Enquete], sources: Collection[str] = SOURCES_RETENUES, version: str = "4.2",
) -> Iterator[EvenementMalveillant]:
    """Événements malveillants des journaux demandés. Un doublon arrête la lecture : il fausserait les comptes."""
    deja_vus = set()
    for enquete in enquetes:
        chemin = dossier / f"r{version}-{enquete.scenario}" / enquete.fichier
        with open(chemin, encoding="utf-8", newline="") as flux:
            for champs in csv.reader(flux):
                if champs[0] not in sources:
                    continue
                source, id_source, instant, compte, poste = champs[:5]
                if (source, id_source) in deja_vus:
                    raise ValueError(f"{chemin.name} : événement {source} {id_source} présent deux fois")
                deja_vus.add((source, id_source))
                yield EvenementMalveillant(
                    source, id_source, datetime.strptime(instant, FORMAT_DATE), compte, enquete.coupable, poste,
                    enquete.scenario)
