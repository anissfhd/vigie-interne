"""Dossier préparé (<VIGIE_DONNEES>/<VIGIE_JEU>/prepare) tel que l'écrit vigie.sources.preparer, en lecture seule.

Rien ne part sans un manifeste valide, et un fichier dont l'empreinte a changé depuis la préparation est refusé : le
rejeu ne vérifie plus rien d'autre, toutes les vérifications ont eu lieu avant le premier message.
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import json
from collections import defaultdict
from collections.abc import Iterator
from datetime import date, datetime, timedelta
from pathlib import Path

LUS = ("activites/", "changements_rh.jsonl", "postes.jsonl", "journees_modeles.jsonl.gz", "cibles_demo.csv")


class DossierRefuse(RuntimeError):
    pass


class Modeles:
    """Vraies journées réutilisées par le générateur. Les lignes restent en texte et ne sont décodées qu'à la demande :
    quatre semaines de CERT tiennent ainsi dans la mémoire du conteneur outils."""

    def __init__(self, lignes: dict[tuple[date, str], list[bytes]]):
        self._lignes = lignes
        self.employes = frozenset(employe for _, employe in lignes)

    def get(self, cle: tuple[date, str], defaut=None) -> list[dict]:
        """Même usage qu'un dictionnaire {(jour, employé) : messages triés}, comme l'attend contrat.evenements_du_jour."""
        lignes = self._lignes.get(cle)
        if lignes is None:
            return [] if defaut is None else defaut
        return [json.loads(ligne) for ligne in lignes]

    def messages(self) -> Iterator[dict]:
        for cle in sorted(self._lignes):
            yield from self.get(cle)


class Dossier:
    def __init__(self, chemin: Path, verifier: bool = True):
        self.chemin = Path(chemin)
        fichier = self.chemin / "manifeste.json"
        if not fichier.is_file():
            raise DossierRefuse(f"{fichier} absent : lancer d'abord la préparation (python -m vigie.sources.preparer)")
        try:
            self.manifeste = json.loads(fichier.read_text(encoding="utf-8"))
        except ValueError as erreur:
            raise DossierRefuse(f"{fichier} illisible : {erreur}") from erreur
        if self.manifeste.get("valide") is not True:
            raise DossierRefuse(f"{fichier} : préparation refusée par ses contrôles (valide = faux)")
        self.reperes = self.manifeste["reperes"]
        if verifier:
            self.verifier()

    @staticmethod
    def existe(chemin: Path) -> bool:
        return (Path(chemin) / "manifeste.json").is_file()

    def verifier(self) -> None:
        """Empreinte SHA-256 de chaque fichier lu par les sources, comparée au manifeste."""
        attendus = {nom: somme for nom, somme in self.manifeste["fichiers"].items() if nom.startswith(LUS)}
        if not any(nom.startswith("activites/") for nom in attendus):
            raise DossierRefuse(f"{self.chemin} : aucun fichier d'activité dans le manifeste")
        for nom, somme in sorted(attendus.items()):
            chemin = self.chemin / nom
            if not chemin.is_file():
                raise DossierRefuse(f"{chemin} absent alors que le manifeste le cite")
            with open(chemin, "rb") as flux:
                if hashlib.file_digest(flux, "sha256").hexdigest() != somme:
                    raise DossierRefuse(f"{chemin} a changé depuis la préparation : refaire la préparation")

    # --- Repères ---------------------------------------------------------------------------------------------------------

    @property
    def journaux(self) -> Path:
        """<VIGIE_DONNEES>/<VIGIE_JEU>/journaux : vérité de la démonstration et anomalies envoyées, jamais dans Kafka."""
        return self.chemin.parent / "journaux"

    @property
    def debut_simulation(self) -> datetime:
        return datetime.fromisoformat(self.reperes["debut_simulation"])

    @property
    def dernier_jour_modele(self) -> date:
        """Dernière journée complète des données : la journée du dernier événement est incomplète, donc exclue."""
        return date.fromisoformat(self.reperes["dernier_evenement"][:10]) - timedelta(days=1)

    # --- Contenu ---------------------------------------------------------------------------------------------------------

    def _jsonl(self, nom: str) -> list[dict]:
        return [json.loads(ligne) for ligne in (self.chemin / nom).read_text(encoding="utf-8").splitlines() if ligne]

    def changements(self) -> list[dict]:
        """Versions datées des lignes RH, triées par date d'effet (employés avant droits à date égale)."""
        return self._jsonl("changements_rh.jsonl")

    def postes(self) -> list[dict]:
        return self._jsonl("postes.jsonl")

    def mois(self) -> list[str]:
        return sorted(p.name[len("activites_"):len("activites_") + 7] for p in (self.chemin / "activites").glob("activites_*.jsonl.gz"))

    def lignes(self, mois: str) -> Iterator[bytes]:
        """Messages du mois dans l'ordre du rejeu, octets exacts de contrat.encoder (sans fin de ligne)."""
        with gzip.open(self.chemin / "activites" / f"activites_{mois}.jsonl.gz", "rb") as flux:
            for ligne in flux:
                ligne = ligne.rstrip(b"\r\n")
                if ligne:
                    yield ligne

    def modeles(self) -> Modeles:
        lignes = defaultdict(list)
        with gzip.open(self.chemin / "journees_modeles.jsonl.gz", "rb") as flux:
            for ligne in flux:
                ligne = ligne.rstrip(b"\r\n")
                if ligne:
                    m = json.loads(ligne)
                    lignes[date.fromisoformat(m["horodatage"][:10]), m["id_employe"]].append(ligne)
        return Modeles(dict(lignes))

    def cibles(self) -> list[tuple[str, str]]:
        """(id_employe, id_poste) des cibles possibles de la démonstration."""
        with open(self.chemin / "cibles_demo.csv", encoding="utf-8", newline="") as flux:
            return [(ligne["id_employe"], ligne["id_poste"]) for ligne in csv.DictReader(flux)]
