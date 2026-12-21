"""Lanceur d'essai : un vrai serveur vigie.lanceur dans un fil, sur un port libre, avec le faux travail des essais.

Les noms des travaux sont ceux du projet (l'opérateur Airflow refuse les autres), mais tous lancent
tests/orchestration_faux_travail.py, qui ne demande ni Spark ni Java.
"""
import json
import os
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

from vigie import lanceur

JETON = "jeton-des-essais-" + "x" * 32  # fictif, pour les essais seulement
ICI = Path(__file__).resolve().parent
SRC = ICI.parent / "src"
FAUX = "orchestration_faux_travail"
PARAMETRES = {"code": "0|2|7|99", "texte": "[^\\r\\n\"]{0,200}", "attendre": "[a-z]{1,20}", "dormir": "[0-9.]{1,4}"}


def catalogue(limite_lente: float = 0.02) -> dict:
    """Quelques travaux du projet, tous branchés sur le faux travail. `lent` s'arrête au bout de limite_lente minutes."""
    return {
        "porte": {"module": FAUX, "minutes": 1, "parametres": {**PARAMETRES, "derogation": "[^\\r\\n\"]{10,200}",
                                                               "reglage": "v1|v2"}},
        "bronze": {"module": FAUX, "minutes": 1, "parametres": PARAMETRES},
        "silver": {"module": FAUX, "minutes": 1, "parametres": {**PARAMETRES, "reglage": "v1|v2"}},
        "gold": {"module": FAUX, "minutes": limite_lente, "parametres": PARAMETRES},
        "effacement": {"module": "orchestration_module_absent", "minutes": 1, "parametres": {}},
    }


class LanceurEssai:
    """Démarre un lanceur et son serveur ; `fermer()` arrête tout et efface le dossier."""

    def __init__(self, dossier=None, arret_s: float = 2.0, garder: int = 500, limite_lente: float = 0.02):
        self._temporaire = None if dossier else tempfile.TemporaryDirectory(prefix="vigie_lanceur_")
        self.dossier = Path(dossier or self._temporaire.name)
        self.signaux = self.dossier / "signaux"
        self.signaux.mkdir(parents=True, exist_ok=True)
        env = dict(os.environ, FAUX_DOSSIER=str(self.signaux), JETON_LANCEUR=JETON,
                   PYTHONPATH=os.pathsep.join([str(ICI), str(SRC)]))
        self.messages = []  # ce que le lanceur écrirait dans le journal du conteneur
        self.lanceur = lanceur.Lanceur(catalogue(limite_lente), self.dossier / "etat", env=env, arret_s=arret_s,
                                       garder=garder, dire=self.messages.append)
        self.serveur = lanceur.creer_serveur(self.lanceur, JETON, 0, "127.0.0.1")
        self.url = f"http://127.0.0.1:{self.serveur.server_address[1]}"
        self._fil = threading.Thread(target=self.serveur.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self._fil.start()

    def signaler(self, nom: str) -> None:
        """Laisse finir les faux travaux lancés avec --attendre nom."""
        (self.signaux / nom).touch()

    def attendre_fin(self, ident: str, delai: float = 60) -> dict:
        fin = time.monotonic() + delai
        while time.monotonic() < fin:
            travail = self.lanceur.etat(ident)
            if travail["etat"] != "en_cours":
                return travail
            time.sleep(0.02)
        raise AssertionError(f"travail {ident} toujours en cours après {delai} s")

    def attendre_libre(self, delai: float = 60) -> None:
        fin = time.monotonic() + delai
        while self.lanceur.actif and time.monotonic() < fin:
            time.sleep(0.02)

    def appeler(self, methode: str, chemin: str, corps=None, jeton=JETON, brut: bytes | None = None):
        """Requête HTTP ; rend (code, en-têtes, octets)."""
        donnees = brut if brut is not None else (None if corps is None else json.dumps(corps).encode("utf-8"))
        entetes = {"Content-Type": "application/json"}
        if jeton is not None:
            entetes["Authorization"] = f"Bearer {jeton}"
        requete = urllib.request.Request(self.url + chemin, data=donnees, method=methode, headers=entetes)
        ouvreur = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        try:
            with ouvreur.open(requete, timeout=30) as reponse:
                return reponse.status, dict(reponse.headers), reponse.read()
        except urllib.error.HTTPError as erreur:
            return erreur.code, dict(erreur.headers), erreur.read()

    def json(self, methode: str, chemin: str, corps=None, jeton=JETON):
        code, _, octets = self.appeler(methode, chemin, corps, jeton)
        return code, json.loads(octets.decode("utf-8"))

    def fermer(self) -> None:
        for travail in self.lanceur.liste(500):
            if travail["etat"] == "en_cours":
                self.lanceur.annuler(travail["id"])
        self.attendre_libre()
        self.serveur.shutdown()
        self.serveur.server_close()
        if self._temporaire:
            for _ in range(50):  # Windows : un journal encore ouvert empêche l'effacement un court instant
                try:
                    self._temporaire.cleanup()
                    break
                except OSError:
                    time.sleep(0.1)


def python_ok() -> bool:
    """Les essais lancent de vrais processus Python : sys.executable doit exister."""
    return bool(sys.executable) and Path(sys.executable).exists()
