"""Lanceur de travaux Spark : serveur HTTP du conteneur spark-lots (python -m vigie.lanceur 8070).

Airflow et la commande « ./vigie.sh travail » demandent un travail par son nom. Le lanceur n'accepte que les travaux et
les paramètres de conf/travaux.json : chaque valeur doit correspondre en entier à l'expression du fichier. Il exécute
`python -m <module> --<paramètre>=<valeur>` sans jamais passer par un shell, un seul travail à la fois, avec la durée
maximale du fichier. Aucun conteneur n'a accès à docker.sock (décision D10) : ce lanceur est le seul chemin d'Airflow
vers Spark, et sa surface d'attaque se limite à une liste fermée de noms.

L'état et le journal de chaque travail sont écrits dans DOSSIER_LANCEUR, sur un volume : après un redémarrage du
conteneur, l'historique reste lisible et un travail qui tournait est marqué « interrompu ». Une écriture impossible
(disque plein) est signalée dans le journal du conteneur, mais n'empêche jamais un travail de finir et de libérer le
lanceur, ni le lanceur de redémarrer.

  GET    /sante                              sans jeton : {"etat": "ok", "travail_en_cours": null}
  GET    /metrics                            sans jeton : format Prometheus
  GET    /catalogue                          travaux permis, leurs paramètres et leur durée maximale
  POST   /travaux                            {"travail", "parametres", "cle", "forcer"} : 201 lancé ; 200 même demande déjà
                                             en cours ou réussie ; 409 un autre travail tourne ; 400 refus ; 404 nom
                                             inconnu ; 413 corps trop grand
  GET    /travaux?derniers=20                derniers travaux, le plus récent d'abord
  GET    /travaux/<id>                       état d'un travail
  GET    /travaux/<id>/journal?derniers=200  fin du journal ; ?depuis=<octet> : suite du journal (en-têtes X-Position et
                                             X-Taille), pour le recopier au fil de l'eau
  DELETE /travaux/<id>                       arrêt demandé (202)

Toutes les routes sauf /sante et /metrics demandent l'en-tête « Authorization: Bearer <JETON_LANCEUR> ».
États d'un travail : en_cours, reussi (code 0), rien_de_nouveau (code 99), echoue (autre code), annule, expire,
interrompu. Bibliothèque standard seule.
"""
from __future__ import annotations

import argparse
import hmac
import importlib.util
import json
import os
import re
import secrets
import shlex
import signal
import subprocess
import sys
import threading
import time
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from vigie import config

ETATS_FINAUX = ("reussi", "rien_de_nouveau", "echoue", "annule", "expire", "interrompu")
CODE_RIEN_DE_NOUVEAU = 99
CLE = re.compile(r"[A-Za-z0-9_.:+|\-]{1,200}")
IDENTIFIANT = re.compile(r"[0-9a-f]{12}")
NOM_PARAMETRE = re.compile(r"[a-z][a-z0-9_]{0,39}")
NOM_MODULE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*")
CONTROLE = re.compile(r"[\x00-\x1f\x7f]")  # aucun caractère de contrôle dans un argument, quel que soit le catalogue
CORPS_MAX = 8192
JETON_MIN = 32
GARDER = 500             # travaux gardés dans l'historique : environ deux mois au rythme des DAG
FIN_MAX = 262144         # octets lus à la fin d'un journal pour en rendre les dernières lignes
MORCEAU_MAX = 1 << 20    # octets rendus au plus par appel quand on suit un journal
SESSION = {"start_new_session": True} if os.name == "posix" else {}


class Refus(Exception):
    """Demande refusée : code HTTP et corps JSON de la réponse."""

    def __init__(self, code: int, message: str, **details):
        super().__init__(message)
        self.code, self.corps = code, {"erreur": message, **details}


def maintenant() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def duree_lisible(secondes: float) -> str:
    return f"{secondes:.1f} s".replace(".", ",")


# --- Catalogue ----------------------------------------------------------------------------------------------------------

def verifier_catalogue(travaux: dict) -> dict:
    """Contrôle la forme de conf/travaux.json au démarrage : une erreur se voit tout de suite, pas la nuit suivante."""
    if not isinstance(travaux, dict) or not travaux:
        raise ValueError("aucun travail dans le catalogue")
    for nom, definition in travaux.items():
        if not NOM_PARAMETRE.fullmatch(nom):
            raise ValueError(f"nom de travail invalide : {nom!r}")
        if not isinstance(definition.get("module"), str) or not NOM_MODULE.fullmatch(definition["module"]):
            raise ValueError(f"{nom} : module invalide")
        if not isinstance(definition.get("minutes"), (int, float)) or definition["minutes"] <= 0:
            raise ValueError(f"{nom} : durée maximale invalide")
        for parametre, motif in definition.get("parametres", {}).items():
            if not NOM_PARAMETRE.fullmatch(parametre):
                raise ValueError(f"{nom} : nom de paramètre invalide {parametre!r}")
            re.compile(motif)
    return travaux


def lire_catalogue() -> dict:
    """Travaux permis : conf/travaux.json, lu une seule fois. Le modifier demande de redémarrer spark-lots."""
    return verifier_catalogue(config.conf("travaux")["travaux"])


def modules_absents(catalogue: dict) -> list[str]:
    """Modules du catalogue introuvables. Ce n'est pas bloquant : le travail échouera avec un message clair."""
    absents = set()
    for definition in catalogue.values():
        try:
            if importlib.util.find_spec(definition["module"]) is None:
                absents.add(definition["module"])
        except ImportError:
            absents.add(definition["module"])
    return sorted(absents)


# --- Exécution des travaux ----------------------------------------------------------------------------------------------

def _signaler(processus: subprocess.Popen, fort: bool) -> None:
    """Arrête le travail et tous ses enfants (la JVM de Spark est un enfant du processus Python)."""
    try:
        if os.name == "posix":
            os.killpg(processus.pid, signal.SIGKILL if fort else signal.SIGTERM)
        elif fort:
            processus.kill()
        else:
            processus.terminate()
    except (ProcessLookupError, PermissionError, OSError):
        pass  # déjà terminé


class Lanceur:
    """Exécute les travaux du catalogue un par un et garde leur historique dans un dossier."""

    def __init__(self, catalogue: dict, dossier, commande=None, env=None, arret_s: float = 30.0, garder: int = GARDER,
                 dire=None):
        self.catalogue = verifier_catalogue(catalogue)
        self.dossier = Path(dossier)
        self.dossier.mkdir(parents=True, exist_ok=True)
        self.commande = list(commande or [sys.executable, "-m"])
        environnement = dict(os.environ if env is None else env)
        environnement.pop("JETON_LANCEUR", None)  # un travail n'a aucune raison de pouvoir en demander un autre
        environnement.setdefault("PYTHONUNBUFFERED", "1")  # journal au fil de l'eau
        environnement.setdefault("PYTHONIOENCODING", "utf-8")  # journal lisible quelle que soit la langue du système
        self.env = environnement
        self.arret_s, self.garder = arret_s, garder
        self.dire = dire or (lambda texte: print(texte, flush=True))  # journal du conteneur spark-lots
        self.verrou = threading.RLock()
        self.travaux: dict[str, dict] = {}
        self.actif: str | None = None
        self.processus: subprocess.Popen | None = None
        self.fil: threading.Thread | None = None
        self.demandes: dict[str, str] = {}  # identifiant -> « annulation » ou « interruption »
        self.compteurs: dict[tuple[str, str], int] = {}
        self.en_arret = False
        self._reprendre()

    # --- Historique sur disque

    def _chemin(self, ident: str, extension: str) -> Path:
        return self.dossier / f"{ident}{extension}"

    def _ecrire(self, travail: dict) -> None:
        """Écriture atomique : un arrêt brutal laisse l'ancien état ou le nouveau, jamais un fichier coupé."""
        temporaire = self._chemin(travail["id"], ".tmp")
        temporaire.write_text(json.dumps(travail, ensure_ascii=False, indent=1), encoding="utf-8")
        os.replace(temporaire, self._chemin(travail["id"], ".json"))

    def _noter(self, ident: str, texte: str) -> None:
        with open(self._chemin(ident, ".log"), "ab") as journal:
            journal.write(f"[lanceur] {maintenant()} {texte}\n".encode("utf-8"))

    def _reprendre(self) -> None:
        """Relit l'historique. Un travail resté « en_cours » tournait quand le conteneur s'est arrêté."""
        for fichier in sorted(self.dossier.glob("*.json")):
            try:
                travail = json.loads(fichier.read_text(encoding="utf-8"))
                ident = travail["id"]
            except (OSError, ValueError, KeyError, TypeError):
                self.dire(f"lanceur : état illisible ignoré : {fichier.name}")
                continue
            if travail.get("etat") == "en_cours":
                travail.update(etat="interrompu", fin=maintenant(),
                               cause="le lanceur a redémarré pendant le travail (conteneur arrêté ou relancé)")
                try:
                    self._noter(ident, f"travail {travail['travail']} interrompu : redémarrage du lanceur")
                    self._ecrire(travail)
                except OSError as erreur:  # disque plein : le lanceur démarre quand même, état corrigé en mémoire
                    self.dire(f"lanceur : état interrompu du travail {ident} non écrit sur le disque : {erreur}")
            self.travaux[ident] = travail
        self._elaguer()

    def _elaguer(self) -> None:
        """Garde les derniers travaux terminés : le volume ne grossit pas sans limite."""
        with self.verrou:
            finis = sorted((t for t in self.travaux.values() if t["etat"] != "en_cours"), key=lambda t: t["debut_ns"])
            anciens = finis[:max(0, len(self.travaux) - self.garder)]
            for travail in anciens:
                del self.travaux[travail["id"]]
        for travail in anciens:
            for extension in (".json", ".log"):
                try:
                    self._chemin(travail["id"], extension).unlink(missing_ok=True)
                except OSError:
                    pass  # journal ouvert par un lecteur : il partira au prochain passage

    # --- Demandes

    def arguments(self, nom, parametres) -> list[str]:
        """Arguments de la ligne de commande, après contrôle de chaque nom et de chaque valeur."""
        if not isinstance(nom, str) or nom not in self.catalogue:
            raise Refus(404, f"travail inconnu : {nom!r} ; travaux permis : {', '.join(sorted(self.catalogue))}",
                        travaux=sorted(self.catalogue))
        permis = self.catalogue[nom].get("parametres", {})
        if parametres is None:
            parametres = {}
        if not isinstance(parametres, dict):
            raise Refus(400, "« parametres » doit être un objet JSON")
        inconnus = sorted(set(parametres) - set(permis))
        if inconnus:
            raise Refus(400, f"paramètre non permis pour {nom} : {', '.join(inconnus)} ; "
                             f"paramètres permis : {', '.join(sorted(permis)) or 'aucun'}", permis=sorted(permis))
        arguments = []
        for parametre in sorted(parametres):
            valeur = parametres[parametre]
            if not isinstance(valeur, str) or CONTROLE.search(valeur) or not re.fullmatch(permis[parametre], valeur):
                apercu = valeur[:60] if isinstance(valeur, str) else valeur
                raise Refus(400, f"valeur refusée pour {nom} --{parametre} : {apercu!r} ne correspond pas à "
                                 f"« {permis[parametre]} »", parametre=parametre, attendu=permis[parametre])
            # --nom=valeur et non « --nom valeur » : une valeur qui commence par un tiret reste une valeur pour argparse
            arguments.append(f"--{parametre}={valeur}")
        return arguments

    def soumettre(self, nom, parametres=None, cle=None, forcer: bool = False) -> tuple[int, dict]:
        """Lance un travail. Rend (201, travail) pour un nouveau travail, (200, travail) pour la même demande déjà
        en cours ou déjà réussie : une reprise d'Airflow retrouve ainsi son travail au lieu de le doubler."""
        if cle is not None and (not isinstance(cle, str) or not CLE.fullmatch(cle)):
            raise Refus(400, "clé invalide : 1 à 200 caractères parmi les lettres, les chiffres et _.:+|-")
        arguments = self.arguments(nom, parametres)
        parametres = dict(parametres or {})
        with self.verrou:
            if self.en_arret:
                raise Refus(503, "le lanceur s'arrête : nouvel essai dans un instant")
            deja = self._meme_demande(nom, parametres, cle)
            if deja and (deja["etat"] == "en_cours" or (deja["etat"] == "reussi" and not forcer)):
                return 200, dict(deja)
            if self.actif:
                courant = self.travaux[self.actif]
                raise Refus(409, f"un autre travail tourne : {courant['travail']} ({courant['id']}) depuis "
                                 f"{courant['debut']}", travail_en_cours=self._resume(courant))
            return 201, self._lancer(nom, parametres, arguments, cle)

    def _meme_demande(self, nom, parametres, cle) -> dict | None:
        if cle is None:
            return None
        memes = [t for t in self.travaux.values()
                 if t["cle"] == cle and t["travail"] == nom and t["parametres"] == parametres]
        return max(memes, key=lambda t: t["debut_ns"]) if memes else None

    def _nouvel_identifiant(self) -> str:
        while True:
            ident = secrets.token_hex(6)
            if ident not in self.travaux:
                return ident

    def _lancer(self, nom: str, parametres: dict, arguments: list[str], cle) -> dict:
        definition = self.catalogue[nom]
        ident = self._nouvel_identifiant()
        travail = {
            "id": ident, "travail": nom, "module": definition["module"], "parametres": parametres,
            "cle": cle or f"sans_cle|{ident}", "commande": shlex.join(["python", "-m", definition["module"], *arguments]),
            "etat": "en_cours", "debut": maintenant(), "debut_ns": time.time_ns(), "fin": None, "duree_s": None,
            "code_retour": None, "cause": None, "limite_min": definition["minutes"],
        }
        chemin_journal = self._chemin(ident, ".log")
        try:
            self._noter(ident, f"début du travail {nom} (id {ident}) : {travail['commande']}")
            with open(chemin_journal, "ab") as journal:
                processus = subprocess.Popen([*self.commande, definition["module"], *arguments], stdin=subprocess.DEVNULL,
                                             stdout=journal, stderr=subprocess.STDOUT, env=self.env, **SESSION)
        except (OSError, ValueError) as erreur:
            # Aucun travail n'existe : son journal, que rien n'effacerait (_elaguer ne connaît que les travaux), part aussi.
            try:
                chemin_journal.unlink(missing_ok=True)
            except OSError:
                pass
            raise Refus(500, f"lancement impossible : {erreur}") from None
        self.travaux[ident], self.actif, self.processus = travail, ident, processus
        try:
            self._ecrire(travail)
        except OSError as erreur:  # disque plein : le travail tourne déjà, son suivi doit commencer quand même
            self.dire(f"lanceur : état du travail {ident} non écrit sur le disque : {erreur}")
        self.fil = threading.Thread(target=self._attendre_fin, args=(travail, processus), daemon=True,
                                    name=f"travail-{ident}")
        self.fil.start()
        self.dire(f"lanceur : travail {nom} ({ident}) lancé : {travail['commande']}")
        return dict(travail)

    def _attendre_fin(self, travail: dict, processus: subprocess.Popen) -> None:
        depasse = False
        try:
            processus.wait(float(travail["limite_min"]) * 60)
        except subprocess.TimeoutExpired:
            depasse = True
            self._terminer(processus)
        code = processus.returncode
        with self.verrou:
            demande = self.demandes.pop(travail["id"], None)
        etat, cause = self._issue(travail, code, depasse, demande)
        duree = round((time.time_ns() - travail["debut_ns"]) / 1e9, 1)
        try:
            # Journal complet et historique élagué avant que l'état ne devienne final : qui lit l'état final lit tout.
            try:
                self._noter(travail["id"], f"fin du travail {travail['travail']} : code {code}, état {etat}, "
                                           f"durée {duree_lisible(duree)}" + (f" ; {cause}" if cause else ""))
            except OSError as erreur:  # disque plein : journal incomplet, l'élagage qui suit libère de la place
                self.dire(f"lanceur : fin du journal du travail {travail['id']} non écrite : {erreur}")
            self._elaguer()
        finally:
            # Quoi qu'il arrive (disque plein, état illisible...), le travail quitte « en_cours » : sinon le lanceur
            # resterait occupé jusqu'au redémarrage (409 à chaque demande) et le client attendrait sans fin.
            self._finir(travail, etat, code, duree, cause)

    def _finir(self, travail: dict, etat: str, code, duree: float, cause: str | None) -> None:
        with self.verrou:
            travail.update(etat=etat, code_retour=code, fin=maintenant(), duree_s=duree, cause=cause)
            if self.actif == travail["id"]:
                self.actif = self.processus = None
            cle = (travail["travail"], etat)
            self.compteurs[cle] = self.compteurs.get(cle, 0) + 1
            try:
                self._ecrire(travail)
            except OSError as erreur:  # état final en mémoire seulement : après un redémarrage, travail « interrompu »
                self.dire(f"lanceur : état final du travail {travail['id']} non écrit sur le disque : {erreur}")
        self.dire(f"lanceur : travail {travail['travail']} ({travail['id']}) terminé : {etat}, code {code}, "
                  f"{duree_lisible(duree)}")

    @staticmethod
    def _issue(travail: dict, code: int, depasse: bool, demande: str | None) -> tuple[str, str | None]:
        if depasse:
            return "expire", f"durée maximale dépassée ({travail['limite_min']} min) : travail arrêté"
        if code == 0:
            return "reussi", None  # fini avant que l'arrêt demandé ne le touche
        if code == CODE_RIEN_DE_NOUVEAU:
            return "rien_de_nouveau", None
        if demande == "interruption":
            return "interrompu", "arrêt du lanceur pendant le travail (conteneur arrêté ou relancé)"
        if demande == "annulation":
            return "annule", "arrêt demandé"
        if code in (-9, 137):
            return "echoue", "arrêté par le système (signal 9) : mémoire insuffisante probable"
        if code < 0:
            return "echoue", f"arrêté par le signal {-code}"
        return "echoue", None

    def _terminer(self, processus: subprocess.Popen) -> None:
        """Demande l'arrêt, puis force l'arrêt si le travail ne s'est pas arrêté à temps."""
        _signaler(processus, fort=False)
        try:
            processus.wait(self.arret_s)
        except subprocess.TimeoutExpired:
            _signaler(processus, fort=True)
            processus.wait()

    def annuler(self, ident: str) -> tuple[int, dict]:
        with self.verrou:
            travail = self._trouver(ident)
            if travail["etat"] != "en_cours":
                return 200, dict(travail)
            self.demandes[ident] = "annulation"
            processus = self.processus
        # l'arrêt peut prendre arret_s secondes : la réponse HTTP n'attend pas
        threading.Thread(target=self._terminer, args=(processus,), daemon=True).start()
        self.dire(f"lanceur : arrêt demandé pour {travail['travail']} ({ident})")
        return 202, dict(travail)

    def arreter(self) -> None:
        """Arrêt du lanceur (SIGTERM du conteneur) : le travail en cours est arrêté et noté « interrompu »."""
        with self.verrou:
            self.en_arret = True
            ident, processus, fil = self.actif, self.processus, self.fil
            if ident:
                self.demandes[ident] = "interruption"
        if processus:
            self._terminer(processus)
        if fil:
            fil.join(self.arret_s + 5)

    # --- Lecture

    def _trouver(self, ident: str) -> dict:
        if ident not in self.travaux:
            raise Refus(404, f"identifiant inconnu : {ident}")
        return self.travaux[ident]

    def etat(self, ident: str) -> dict:
        with self.verrou:
            return dict(self._trouver(ident))

    def journal(self, ident: str, derniers: int = 200, depuis: int | None = None) -> tuple[bytes, int, int]:
        """Rend (octets, position atteinte, taille du journal). Avec `depuis`, la suite du journal à partir de cet octet ;
        sinon ses `derniers` lignes."""
        with self.verrou:
            self._trouver(ident)
        chemin = self._chemin(ident, ".log")
        try:
            with open(chemin, "rb") as fichier:
                taille = os.fstat(fichier.fileno()).st_size
                if depuis is not None:
                    debut = min(max(0, depuis), taille)
                    fichier.seek(debut)
                    octets = fichier.read(min(MORCEAU_MAX, taille - debut))
                    return octets, debut + len(octets), taille
                debut = max(0, taille - FIN_MAX)
                fichier.seek(debut)
                lignes = fichier.read(taille - debut).splitlines()
        except FileNotFoundError:
            return b"", 0, 0
        if debut > 0:
            lignes = lignes[1:]  # la première ligne lue est coupée
        lignes = lignes[-derniers:] if derniers > 0 else []
        return b"".join(ligne + b"\n" for ligne in lignes), taille, taille

    def liste(self, derniers: int = 20) -> list[dict]:
        with self.verrou:
            recents = sorted(self.travaux.values(), key=lambda t: t["debut_ns"], reverse=True)
            return [dict(t) for t in recents[:derniers]]

    @staticmethod
    def _resume(travail: dict) -> dict:
        return {"id": travail["id"], "travail": travail["travail"], "debut": travail["debut"]}

    def sante(self) -> dict:
        with self.verrou:
            courant = self.travaux.get(self.actif) if self.actif else None
            return {"etat": "arret" if self.en_arret else "ok",
                    "travail_en_cours": self._resume(courant) if courant else None}

    def catalogue_public(self) -> dict:
        return {nom: {"module": d["module"], "minutes": d["minutes"], "parametres": d.get("parametres", {})}
                for nom, d in sorted(self.catalogue.items())}

    def metriques(self) -> str:
        """Métriques lues par Prometheus (noms attendus par le module restitution)."""
        with self.verrou:
            lignes = [
                "# HELP vigie_lanceur_occupe 1 si un travail Spark tourne",
                "# TYPE vigie_lanceur_occupe gauge",
                f"vigie_lanceur_occupe {int(bool(self.actif))}",
                "# HELP vigie_lanceur_travaux_total Travaux terminés depuis le démarrage du lanceur, par état",
                "# TYPE vigie_lanceur_travaux_total counter",
            ]
            lignes += [f'vigie_lanceur_travaux_total{{travail="{nom}",etat="{etat}"}} {nombre}'
                       for (nom, etat), nombre in sorted(self.compteurs.items())]
            derniers: dict[str, dict] = {}
            for travail in sorted(self.travaux.values(), key=lambda t: t["debut_ns"]):
                if travail["duree_s"] is not None:
                    derniers[travail["travail"]] = travail  # le plus récent l'emporte
            lignes += ["# HELP vigie_lanceur_duree_secondes Durée du dernier passage terminé de chaque travail",
                       "# TYPE vigie_lanceur_duree_secondes gauge"]
            lignes += [f'vigie_lanceur_duree_secondes{{travail="{nom}"}} {t["duree_s"]}' for nom, t in sorted(derniers.items())]
        memoire = []
        for mesure, fichier in (("usage", "memory.current"), ("limite", "memory.max")):
            try:
                valeur = Path("/sys/fs/cgroup", fichier).read_text(encoding="ascii").strip()
            except OSError:
                continue
            if valeur.isdigit():
                memoire.append(f'vigie_conteneur_memoire_octets{{conteneur="spark-lots",mesure="{mesure}"}} {valeur}')
        if memoire:
            lignes += ["# HELP vigie_conteneur_memoire_octets Mémoire du conteneur (cgroup v2)",
                       "# TYPE vigie_conteneur_memoire_octets gauge", *memoire]
        return "\n".join(lignes) + "\n"


# --- Serveur HTTP -------------------------------------------------------------------------------------------------------

def _entier(requete: dict, nom: str, defaut: int | None, minimum: int, maximum: int) -> int | None:
    valeurs = requete.get(nom)
    if not valeurs:
        return defaut
    if not re.fullmatch(r"\d{1,12}", valeurs[0]):
        raise Refus(400, f"paramètre « {nom} » : nombre entier attendu")
    return min(max(int(valeurs[0]), minimum), maximum)


def creer_serveur(lanceur: Lanceur, jeton: str, port: int, hote: str = "0.0.0.0") -> ThreadingHTTPServer:
    if not jeton or len(jeton) < JETON_MIN:
        raise ValueError(f"JETON_LANCEUR absent ou trop court ({JETON_MIN} caractères au moins)")
    attendu = ("Bearer " + jeton).encode("latin-1", "replace")

    class Requete(BaseHTTPRequestHandler):
        timeout = 30
        wbufsize = -1  # réponse en un seul bloc, demandé par le module restitution : en deux écritures, la connexion
        # se coupait parfois
        server_version = "vigie-lanceur"
        sys_version = ""

        def log_message(self, format, *args):  # noqa: A002 : signature imposée
            pass  # /sante et /metrics sont appelés toutes les 15 à 30 s : rien à faire dans le journal

        def _repondre(self, code: int, corps, genre="application/json; charset=utf-8", entetes=()):
            brut = corps if isinstance(corps, bytes) else json.dumps(corps, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", genre)
            self.send_header("Content-Length", str(len(brut)))
            self.send_header("Cache-Control", "no-store")
            for nom, valeur in entetes:
                self.send_header(nom, valeur)
            self.end_headers()
            self.wfile.write(brut)

        def _lire_corps(self) -> bytes | None:
            """Lit toujours le corps avant de répondre : sinon la connexion est coupée et le client ne voit pas le refus."""
            annonce = self.headers.get("Content-Length") or "0"
            taille = int(annonce) if annonce.isdigit() else 0
            if taille <= CORPS_MAX:
                return self.rfile.read(taille)
            reste = min(taille, 1 << 20)  # on vide au plus 1 Mio, puis on ferme
            while reste > 0:
                lu = self.rfile.read(min(reste, 65536))
                if not lu:
                    break
                reste -= len(lu)
            self.close_connection = True
            return None

        def _autorise(self) -> bool:
            recu = self.headers.get("Authorization", "").encode("latin-1", "replace")
            return hmac.compare_digest(recu, attendu)  # comparaison en temps constant

        def _traiter(self, methode: str):
            try:
                adresse = urlsplit(self.path)
                chemin, requete = adresse.path, parse_qs(adresse.query)
                corps = self._lire_corps()
                if methode == "GET" and chemin == "/sante":
                    sante = lanceur.sante()
                    return self._repondre(200 if sante["etat"] == "ok" else 503, sante)
                if methode == "GET" and chemin == "/metrics":
                    return self._repondre(200, lanceur.metriques().encode("utf-8"), "text/plain; version=0.0.4; charset=utf-8")
                if not self._autorise():
                    raise Refus(401, "jeton absent ou faux : en-tête « Authorization: Bearer <JETON_LANCEUR> » attendu")
                if methode == "GET" and chemin == "/catalogue":
                    return self._repondre(200, {"travaux": lanceur.catalogue_public()})
                if chemin == "/travaux" and methode == "POST":
                    return self._soumettre(corps)
                if chemin == "/travaux" and methode == "GET":
                    derniers = _entier(requete, "derniers", 20, 1, GARDER)
                    return self._repondre(200, {"travaux": lanceur.liste(derniers), **lanceur.sante()})
                trouve = re.fullmatch(r"/travaux/([0-9a-f]{12})(/journal)?", chemin)
                if trouve and methode == "GET" and trouve[2]:
                    depuis = _entier(requete, "depuis", None, 0, 1 << 62)
                    derniers = _entier(requete, "derniers", 200, 0, 100000)
                    octets, position, taille = lanceur.journal(trouve[1], derniers, depuis)
                    return self._repondre(200, octets, "text/plain; charset=utf-8",
                                          (("X-Position", str(position)), ("X-Taille", str(taille))))
                if trouve and methode == "GET":
                    return self._repondre(200, lanceur.etat(trouve[1]))
                if trouve and methode == "DELETE" and not trouve[2]:
                    code, travail = lanceur.annuler(trouve[1])
                    return self._repondre(code, travail)
                raise Refus(404, f"chemin inconnu : {methode} {chemin}")
            except Refus as refus:
                entetes = (("WWW-Authenticate", "Bearer"),) if refus.code == 401 else ()
                self._repondre(refus.code, refus.corps, entetes=entetes)
            except Exception:  # noqa: BLE001 : le serveur doit répondre même après une erreur imprévue
                traceback.print_exc()
                self._repondre(500, {"erreur": "erreur interne du lanceur : voir « ./vigie.sh journal spark-lots »"})

        def _soumettre(self, corps: bytes | None):
            if corps is None:
                raise Refus(413, f"corps trop grand ({CORPS_MAX} octets au plus)")
            try:
                demande = json.loads(corps.decode("utf-8"))
            except (UnicodeDecodeError, ValueError):
                raise Refus(400, "corps JSON invalide") from None
            if not isinstance(demande, dict):
                raise Refus(400, "corps JSON invalide : objet attendu")
            code, travail = lanceur.soumettre(demande.get("travail"), demande.get("parametres"), demande.get("cle"),
                                              demande.get("forcer") is True)
            return self._repondre(code, travail)

        def do_GET(self):  # noqa: N802 : noms imposés par http.server
            self._traiter("GET")

        def do_POST(self):  # noqa: N802
            self._traiter("POST")

        def do_DELETE(self):  # noqa: N802
            self._traiter("DELETE")

    return ThreadingHTTPServer((hote, port), Requete)


# --- Programme ----------------------------------------------------------------------------------------------------------

def main(argv=None) -> int:
    lecteur = argparse.ArgumentParser(prog="python -m vigie.lanceur", description="Lanceur HTTP des travaux Spark.")
    lecteur.add_argument("port", nargs="?", type=int, default=8070)
    lecteur.add_argument("--hote", default="0.0.0.0", help="adresse d'écoute (défaut : toutes)")
    lecteur.add_argument("--dossier", default=os.environ.get("DOSSIER_LANCEUR", "/var/lib/vigie/lanceur"),
                         help="état et journaux des travaux (défaut : DOSSIER_LANCEUR)")
    args = lecteur.parse_args(argv)
    jeton = os.environ.get("JETON_LANCEUR", "")
    if len(jeton) < JETON_MIN:
        print(f"ERREUR : JETON_LANCEUR absent ou trop court ({JETON_MIN} caractères au moins)", file=sys.stderr)
        return 2
    try:
        catalogue = lire_catalogue()
    except (OSError, ValueError, KeyError, TypeError, re.error) as erreur:
        print(f"ERREUR : catalogue des travaux illisible ({config.dossier_conf() / 'travaux.json'}) : {erreur}",
              file=sys.stderr)
        return 2
    absents = modules_absents(catalogue)
    if absents:
        print("lanceur : modules encore absents (ces travaux échoueront) : " + ", ".join(absents), flush=True)
    lanceur = Lanceur(catalogue, args.dossier)
    serveur = creer_serveur(lanceur, jeton, args.port, args.hote)

    def arreter(*_):
        def fermer():
            lanceur.arreter()
            serveur.shutdown()
        threading.Thread(target=fermer, daemon=True).start()  # shutdown() bloque : jamais depuis la boucle du serveur

    signal.signal(signal.SIGTERM, arreter)
    signal.signal(signal.SIGINT, arreter)
    hote, port = serveur.server_address[:2]
    print(f"lanceur prêt sur {hote}:{port} : {len(catalogue)} travaux, historique dans {args.dossier}", flush=True)
    try:
        serveur.serve_forever()
    finally:
        serveur.server_close()
    print("lanceur arrêté", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
