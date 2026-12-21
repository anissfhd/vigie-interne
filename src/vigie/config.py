"""Réglages lus dans l'environnement, connexions PostgreSQL et dépôt des mesures du rapport.

Les valeurs sont relues à chaque appel : un test peut changer l'environnement avant d'appeler une fonction.
Les noms des variables sont décrits dans docs/CONTRAT.md.
"""
from __future__ import annotations

import json
import os
from pathlib import Path


def variable(nom: str, defaut: str | None = None) -> str:
    """Valeur obligatoire : une variable absente arrête le programme avec un message clair."""
    valeur = os.environ.get(nom, defaut)
    if not valeur:
        raise RuntimeError(f"variable d'environnement {nom} absente")
    return valeur


def lac() -> str:
    return os.environ.get("VIGIE_LAC", "s3a://lac").rstrip("/")


def points() -> str:
    return os.environ.get("VIGIE_POINTS", "/var/lib/vigie/points").rstrip("/")


def kafka() -> str:
    return os.environ.get("VIGIE_KAFKA", "kafka:9092")


def connect() -> str:
    return os.environ.get("VIGIE_CONNECT", "http://connect:8083").rstrip("/")


def jeu() -> str:
    return os.environ.get("VIGIE_JEU", "cert")


def mode() -> str:
    return os.environ.get("VIGIE_MODE", "leger")


def dossier_conf() -> Path:
    return Path(os.environ.get("VIGIE_CONF", "conf"))


def dossier_donnees() -> Path:
    return Path(os.environ.get("VIGIE_DONNEES", "donnees"))


def dossier_prepare() -> Path:
    return dossier_donnees() / jeu() / "prepare"


def dossier_preuves() -> Path:
    return Path(os.environ.get("VIGIE_PREUVES", "preuves"))


def conf(nom: str) -> dict:
    return json.loads((dossier_conf() / f"{nom}.json").read_text(encoding="utf-8"))


def conf_jeu() -> dict:
    """conf/cert.json ou conf/essai.json : périodes, attendus et minima du jeu en cours."""
    return conf(jeu())


def periodes() -> dict[str, tuple[str, str]]:
    """{nom : (début inclus, fin exclue)}, dates AAAA-MM-JJ : chauffe, apprentissage, validation, attente, test."""
    return {nom: (debut, fin) for nom, (debut, fin) in conf_jeu()["periodes"].items()}


def cle(nom: str) -> bytes:
    """Clé secrète donnée en hexadécimal (VIGIE_CLE_POSTES, VIGIE_CLE_REGISTRE)."""
    valeur = bytes.fromhex(variable(nom))
    if len(valeur) < 16:
        raise RuntimeError(f"{nom} : clé trop courte")
    return valeur


def pg(base: str, role: str | None = None, mdp: str | None = None):
    """Connexion à une base PostgreSQL du projet, avec le rôle du conteneur sauf indication contraire."""
    import psycopg2

    return psycopg2.connect(
        host=variable("VIGIE_PG_HOTE", "postgres"), port=int(os.environ.get("VIGIE_PG_PORT", "5432")), dbname=base,
        user=role or variable("VIGIE_PG_ROLE"), password=mdp or variable("VIGIE_PG_MDP"),
        connect_timeout=10, application_name="vigie")


def erreur_pg(erreur: BaseException) -> str:
    """Erreur de PostgreSQL décrite sans aucune valeur de ligne, pour un journal qui peut être public. Le message et son
    DETAIL citent les valeurs en cause (« Failing row contains (...) », « Key (...)=(...) ») : un pseudonyme, un
    département ou une fonction de l'annuaire. Restent la classe, le code SQLSTATE et les noms du schéma."""
    diag = getattr(erreur, "diag", None)
    parties = [f"{type(erreur).__name__}, SQLSTATE {getattr(erreur, 'pgcode', None) or 'inconnu'}"]
    for libelle, champ in (("table", "table_name"), ("colonne", "column_name"), ("contrainte", "constraint_name")):
        nom = getattr(diag, champ, None)
        if nom:
            parties.append(f"{libelle} {nom}")
    return ", ".join(parties)


def suivi_actif() -> bool:
    """Faux seulement dans les tests sans PostgreSQL (VIGIE_SUIVI=non)."""
    return os.environ.get("VIGIE_SUIVI", "oui") != "non"


def ecrire_mesures(nom: str, mesures: dict) -> Path:
    """Dépose preuves/mesures/<nom>.json pour le rapport (outils/mesures_latex.py). Remplace le fichier précédent.

    Une clé ne doit apparaître que dans un seul fichier : un travail lancé avec deux réglages met le réglage dans `nom`.
    Le rapport ne montre que les chiffres du jeu cert. Avec un autre jeu, dans le dossier preuves par défaut (celui du
    projet), le nom du fichier et chaque clé commencent par le nom du jeu (essai_<nom>.json, clés essai_...) : ils ne
    remplacent jamais les fichiers du rapport, et mesures_latex.py les écarte. Dans un autre dossier, donné par
    VIGIE_PREUVES (les essais automatiques), les noms restent tels quels : ce dossier ne sert jamais au rapport.
    """
    if jeu() != "cert" and dossier_preuves().resolve() == Path("preuves").resolve():
        prefixe = f"{jeu()}_"
        nom = nom if nom.startswith(prefixe) else prefixe + nom  # outils/mesures_donnees.py met déjà le préfixe
        mesures = {(cle if cle.startswith(prefixe) else prefixe + cle): valeur for cle, valeur in mesures.items()}
    dossier = dossier_preuves() / "mesures"
    dossier.mkdir(parents=True, exist_ok=True)
    chemin = dossier / f"{nom}.json"
    temporaire = chemin.with_suffix(".tmp")
    temporaire.write_text(json.dumps(mesures, ensure_ascii=False, indent=1, sort_keys=True), encoding="utf-8")
    os.replace(temporaire, chemin)
    return chemin
