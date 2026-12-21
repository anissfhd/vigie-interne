"""Doublures pour les tests des sources sans Kafka ni PostgreSQL : base RH, producteur et barrière CDC en mémoire.

La fausse base suit les mêmes règles que vigie.sources.base_rh.BaseRh : une clé existante n'est jamais remplacée, une
ligne RH ne l'est que par une date d'effet plus récente. Les vraies requêtes SQL sont essayées par
tests/spark/test_sources_chaine.py, sur le PostgreSQL de GitHub Actions.
"""
from __future__ import annotations

import json
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path

import fabrique
from vigie import pseudo
from vigie.sources.base_rh import CLES, INCONNU, VERROU, Effacement, EmployeInconnu, Modifie, debut_empreinte


def copie_du_jeu() -> Path:
    """Copie du dossier préparé du jeu d'essai : les journaux écrits par un test ne gênent pas les autres."""
    racine = Path(tempfile.mkdtemp(prefix="vigie_sources_"))
    shutil.copytree(fabrique.prepare(), racine / "essai" / "prepare")
    return racine / "essai" / "prepare"


class FausseBase:
    def __init__(self):
        self.cles: dict[str, tuple[str, bytes]] = {}
        self.registre: dict[str, tuple[str, str]] = {}  # empreinte -> (id_demande, employe_pseudo)
        self.lignes = {"employes": {}, "habilitations": {}}
        self.avance: dict[str, tuple[int, bool]] = {}
        self.verrous: set[str] = set()

    def fermer(self) -> None:
        pass

    def verrouiller(self, nom: str = VERROU) -> bool:
        if nom in self.verrous:
            return False
        self.verrous.add(nom)
        return True

    def coffre(self) -> dict[str, tuple[str, bytes]]:
        return dict(self.cles)

    def empreintes_effacees(self) -> set[str]:
        return set(self.registre)

    def ecrire(self, cles=(), changements=()):
        crees = 0
        for identifiant in cles:
            if identifiant not in self.cles:
                cle = pseudo.nouvelle_cle()
                nom = pseudo.PSEUDO_INCONNU if identifiant == INCONNU else pseudo.pseudo_employe(cle, identifiant)
                self.cles[identifiant] = (nom, cle)
                crees += 1
        modifies = []
        for changement in changements:
            table, valeurs = changement["table"], changement["valeurs"]
            cle = tuple(valeurs[c] for c in CLES[table])
            avant = self.lignes[table].get(cle)
            if avant is None or avant["date_effet"] < valeurs["date_effet"]:
                self.lignes[table][cle] = dict(valeurs)
                modifies.append(Modifie(table, cle, valeurs["date_effet"]))
        return crees, modifies

    def statuts(self) -> dict[str, str]:
        return {cle[0]: ligne["statut"] for cle, ligne in self.lignes["employes"].items()}

    def droits_usb(self) -> set[str]:
        return {cle[0] for cle, ligne in self.lignes["habilitations"].items() if cle[1] == "usb" and ligne["statut"] == "active"}

    def compter(self) -> dict[str, int]:
        return {"cles": len(self.cles), "employes": len(self.lignes["employes"]), "habilitations": len(self.lignes["habilitations"])}

    def avancement(self) -> dict[str, tuple[int, bool]]:
        return dict(self.avance)

    def noter_avancement(self, mois: str, lignes: int, termine: bool) -> None:
        self.avance[mois] = (lignes, termine)

    def effacer(self, id_employe: str, id_demande: str, empreinte: str) -> Effacement:
        if empreinte in self.registre:
            demande, nom = self.registre[empreinte]
            return Effacement(nom, demande, False)
        if id_employe not in self.cles:  # même message que BaseRh : jamais l'identifiant
            raise EmployeInconnu(f"employé absent du coffre (empreinte {debut_empreinte(empreinte)}…)")
        nom = self.cles.pop(id_employe)[0]
        self.registre[empreinte] = (id_demande, nom)
        modifies = []
        for cle in sorted(c for c in self.lignes["habilitations"] if c[0] == id_employe):
            del self.lignes["habilitations"][cle]
            modifies.append(Modifie("habilitations", cle, None))
        if self.lignes["employes"].pop((id_employe,), None) is not None:
            modifies.append(Modifie("employes", (id_employe,), None))
        for ligne in self.lignes["employes"].values():  # REFERENCES ... ON DELETE SET NULL
            if ligne.get("id_responsable") == id_employe:
                ligne["id_responsable"] = None
        return Effacement(nom, id_demande, True, modifies)


@dataclass
class FauxAccuse:
    """Accusé de réception de Kafka, tel que le reçoit un rappel de confluent_kafka."""
    rang: int

    def partition(self) -> int:
        return self.rang % 3

    def offset(self) -> int:
        return self.rang


class FauxEmetteur:
    """Garde chaque envoi dans l'ordre ; `attendre` fait avancer une fausse montre, s'il y en a une."""

    def __init__(self, montre=None):
        self.envois: list[tuple[str, bytes | None, bytes | None]] = []
        self.envoyes = self.octets = self.vidages = 0
        self.montre = montre

    def envoyer(self, topic, cle, valeur, rappel=None) -> None:
        self.envois.append((topic, cle, valeur))
        self.envoyes += 1
        self.octets += len(valeur or b"")
        if rappel is not None:
            rappel(None, FauxAccuse(len(self.envois) - 1))

    def attendre(self, secondes: float) -> None:
        if self.montre is not None:
            self.montre.avancer(secondes)

    def vider(self, delai: float = 120.0) -> None:
        self.vidages += 1

    def du_topic(self, topic: str) -> list[tuple[bytes | None, bytes | None]]:
        return [(c, v) for t, c, v in self.envois if t == topic]


class FausseMontre:
    def __init__(self):
        self.temps = 1000.0

    def __call__(self) -> float:
        return self.temps

    def avancer(self, secondes: float) -> None:
        self.temps += secondes


class FausseBarriere:
    """Note, à chaque attente, le nombre de messages d'activité déjà partis : c'est ainsi qu'on vérifie la garantie G1."""

    def __init__(self, emetteur: FauxEmetteur, topic_activites: str):
        self.emetteur, self.topic = emetteur, topic_activites
        self.attentes: list[tuple[int, list[Modifie]]] = []
        self.departs = 0

    def au_depart(self) -> None:
        self.departs += 1

    def noter(self) -> None:
        pass

    def attendre(self, modifies) -> None:
        self.attentes.append((len(self.emetteur.du_topic(self.topic)), list(modifies)))

    def fermer(self) -> None:
        pass


def ouvrir(envois, coffre: dict[str, tuple[str, bytes]]) -> list[dict]:
    """Messages d'activité en clair, ouverts avec la clé que désigne leur clé Kafka."""
    cles = {nom: cle for nom, cle in coffre.values()}
    return [json.loads(pseudo.ouvrir(valeur, cles[cle.decode()], cle.decode())) for cle, valeur in envois]
