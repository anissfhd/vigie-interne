"""Connecteur Debezium de la base RH, installé et surveillé par l'API REST de Kafka Connect (VIGIE_CONNECT).

Le mot de passe n'est jamais envoyé : la configuration contient ${env:MDP_PG_CDC}, que Connect remplace lui-même
(EnvVarConfigProvider, réglé dans compose.yaml). Bibliothèque standard seulement.
"""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from collections.abc import Callable
from pathlib import Path

from vigie import config
from vigie.sources.topics import service_present

NOM = "vigie-rh"
CONFIGURATION = Path("infra/debezium/rh.json")  # relatif à la racine du projet, /opt/vigie dans le conteneur outils


class ConnecteurEnEchec(RuntimeError):
    pass


def appeler(methode: str, chemin: str, corps=None, delai: float = 10.0) -> tuple[int, object]:
    """(code HTTP, réponse JSON). Une erreur réseau rend le code 0."""
    donnees = None if corps is None else json.dumps(corps).encode()
    requete = urllib.request.Request(config.connect() + chemin, data=donnees, method=methode,
                                     headers={"Content-Type": "application/json", "Accept": "application/json"})
    try:
        with urllib.request.urlopen(requete, timeout=delai) as reponse:
            contenu = reponse.read()
            return reponse.status, json.loads(contenu) if contenu else None
    except urllib.error.HTTPError as erreur:
        contenu = erreur.read()
        try:
            return erreur.code, json.loads(contenu) if contenu else None
        except ValueError:
            return erreur.code, contenu.decode(errors="replace")
    except (urllib.error.URLError, OSError, ValueError):
        return 0, None


def present() -> bool:
    """Faux si Kafka Connect ne fait pas partie du groupe démarré (son nom ne se résout pas)."""
    return service_present(config.connect())


def attendre_connect(attente: float) -> bool:
    limite = time.monotonic() + attente
    while True:
        code, _ = appeler("GET", "/connectors")
        if code == 200:
            return True
        if time.monotonic() > limite:
            return False
        time.sleep(3)


def etat(nom: str = NOM) -> tuple[str | None, list[str], str]:
    """(état du connecteur, états des tâches, trace d'erreur éventuelle)."""
    code, corps = appeler("GET", f"/connectors/{nom}/status")
    if code != 200 or not isinstance(corps, dict):
        return None, [], ""
    taches = corps.get("tasks") or []
    traces = [corps.get("connector", {}).get("trace", "")] + [t.get("trace", "") for t in taches]
    return corps.get("connector", {}).get("state"), [t.get("state") for t in taches], "\n".join(t for t in traces if t)


def en_marche(nom: str = NOM) -> bool:
    """Vrai si le connecteur et toutes ses tâches tournent. Sans Kafka Connect, faux sans attendre."""
    if not present():
        return False
    connecteur, taches, _ = etat(nom)
    return connecteur == "RUNNING" and bool(taches) and all(t == "RUNNING" for t in taches)


def lire_configuration(chemin: Path = CONFIGURATION) -> dict[str, str]:
    return json.loads(Path(chemin).read_text(encoding="utf-8"))


def installer(configuration: dict[str, str], nom: str = NOM, attente: float = 120.0, sortie: Callable = print) -> bool:
    """Crée ou met à jour le connecteur, puis attend qu'il tourne. Rend vrai si la configuration a été envoyée.

    Une configuration identique n'est pas renvoyée : Connect redémarrerait le connecteur pour rien.
    """
    voulue = {**configuration, "name": nom}
    code, actuelle = appeler("GET", f"/connectors/{nom}/config")
    envoyee = not (code == 200 and actuelle == voulue)
    limite = time.monotonic() + attente
    while envoyee:
        code, reponse = appeler("PUT", f"/connectors/{nom}/config", configuration, delai=30.0)
        if code in (200, 201):
            sortie(f"connecteur {nom} {'créé' if code == 201 else 'mis à jour'}")
            break
        if code not in (0, 409) or time.monotonic() > limite:  # 409 : Connect se réorganise, réessayer
            raise ConnecteurEnEchec(f"configuration du connecteur {nom} refusée (HTTP {code}) : {reponse}")
        time.sleep(3)
    else:
        sortie(f"connecteur {nom} déjà installé avec la même configuration")
    while True:
        etat_connecteur, taches, trace = etat(nom)
        if etat_connecteur == "RUNNING" and taches and all(t == "RUNNING" for t in taches):
            sortie(f"connecteur {nom} en marche ({len(taches)} tâche)")
            return envoyee
        if "FAILED" in (etat_connecteur, *taches):
            raise ConnecteurEnEchec(f"connecteur {nom} en échec :\n{trace[:4000]}")
        if time.monotonic() > limite:
            raise ConnecteurEnEchec(f"connecteur {nom} pas en marche après {attente:.0f} s (état {etat_connecteur}, tâches {taches})")
        time.sleep(2)
