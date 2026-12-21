"""Client du lanceur de travaux Spark : commande « ./vigie.sh travail » et opérateur Airflow (dags/vigie_operateurs.py).

    python -m vigie.travail silver --reglage v1
    python -m vigie.travail porte --derogation "format accepté, voir ticket 12"
    python -m vigie.travail --liste | --catalogue | --suivre <id> | --annuler <id>

Le client envoie la demande au lanceur de spark-lots (URL_LANCEUR, JETON_LANCEUR), recopie le journal du travail au fil
de l'eau, puis rend le code de sortie du travail : 0 réussi, 2 échec ou contrôle non satisfait, 99 rien de nouveau.
Une demande refusée ou un lanceur injoignable rendent 2. Les paramètres s'écrivent « --nom valeur », « --nom=valeur »
ou « nom=valeur ».

Une coupure du réseau est retentée sans risque : la demande porte une clé, et le lanceur rend le travail déjà lancé
avec cette clé au lieu d'en lancer un second. Bibliothèque standard seule : le même fichier sert dans le conteneur
outils et dans Airflow.
"""
from __future__ import annotations

import argparse
import codecs
import http.client
import json
import os
import re
import secrets
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone

URL_DEFAUT = "http://spark-lots:8070"
MARGE_SUIVI_S = 300.0  # le lanceur arrête lui-même un travail trop long : au-delà de cette marge, il est bloqué
OUVREUR = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # jamais de mandataire : le lanceur est interne
COUPURES = (OSError, http.client.HTTPException)  # URLError, refus de connexion, délai dépassé, réponse coupée
LIBELLES = {
    "en_cours": "en cours",
    "reussi": "réussi",
    "rien_de_nouveau": "rien de nouveau à traiter",
    "echoue": "en échec",
    "annule": "annulé",
    "expire": "arrêté : durée maximale dépassée",
    "interrompu": "interrompu : le lanceur a redémarré pendant le travail",
}


class Refuse(Exception):
    """Le lanceur refuse la demande (jeton, nom, paramètre) : la recommencer telle quelle ne sert à rien."""


class Injoignable(Exception):
    """Lanceur injoignable, en erreur ou occupé trop longtemps : une reprise plus tard a un sens."""


@dataclass
class Reponse:
    code: int
    entetes: dict
    octets: bytes

    def json(self):
        return json.loads(self.octets.decode("utf-8"))

    def erreur(self) -> str:
        """Message du lanceur, ou début du texte reçu si ce n'est pas du JSON."""
        try:
            return str(self.json()["erreur"])
        except (ValueError, KeyError, TypeError):
            return self.octets.decode("utf-8", "replace")[:300] or f"HTTP {self.code}"


@dataclass
class Demande:
    travail: dict
    nouveau: bool  # faux : le lanceur a rendu un travail déjà lancé avec la même clé


def resume(travail: dict) -> str:
    """Une ligne lisible sur l'issue d'un travail."""
    texte = f"travail {travail['travail']} ({travail['id']}) : {LIBELLES.get(travail['etat'], travail['etat'])}"
    if travail.get("code_retour") is not None:
        texte += f", code {travail['code_retour']}"
    if travail.get("duree_s") is not None:
        texte += f", {travail['duree_s']:.1f} s".replace(".", ",")
    if travail.get("cause"):
        texte += f" ; {travail['cause']}"
    return texte


def code_sortie(travail: dict) -> int:
    """Code de sortie du travail, ramené à ce qu'un shell sait rendre (0 à 255)."""
    code = travail.get("code_retour")
    if code is None:
        return 2
    if code < 0:
        return min(128 - code, 255)  # tué par un signal : convention des shells (143 pour SIGTERM, 137 pour SIGKILL)
    return code if code <= 255 else 2


def cle_manuelle(nom: str) -> str:
    """Clé d'un lancement à la main : unique, donc jamais confondu avec un autre."""
    return f"manuel|{nom}|{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}|{secrets.token_hex(3)}"


class Client:
    """Appels au lanceur. `dire` reçoit les messages destinés à la personne qui suit le travail."""

    def __init__(self, url: str | None = None, jeton: str | None = None, pause: float = 2.0, tolerance: float = 120.0,
                 dire=None, pause_place: float = 5.0):
        self.url = (url or os.environ.get("URL_LANCEUR") or URL_DEFAUT).rstrip("/")
        self.jeton = os.environ.get("JETON_LANCEUR", "") if jeton is None else jeton
        self.pause, self.tolerance, self.pause_place = pause, tolerance, pause_place
        # Messages sur la sortie standard, comme le journal : « docker compose exec » mélangerait l'ordre des deux flux.
        self.dire = dire or (lambda texte: print(texte, flush=True))

    def _appel(self, methode: str, chemin: str, corps=None, tolerance: float | None = None) -> Reponse:
        """Une requête ; une coupure ou une erreur 5xx est retentée pendant `tolerance` secondes."""
        fin = time.monotonic() + (self.tolerance if tolerance is None else tolerance)
        while True:
            requete = urllib.request.Request(
                self.url + chemin, method=methode,
                data=None if corps is None else json.dumps(corps, ensure_ascii=False).encode("utf-8"),
                headers={"Authorization": f"Bearer {self.jeton}", "Content-Type": "application/json"})
            try:
                try:
                    with OUVREUR.open(requete, timeout=30) as reponse:
                        return Reponse(reponse.status, dict(reponse.headers), reponse.read())
                except urllib.error.HTTPError as erreur:
                    resultat = Reponse(erreur.code, dict(erreur.headers), erreur.read())  # cette lecture peut être coupée
                if resultat.code < 500:
                    return resultat
                cause = f"HTTP {resultat.code} : {resultat.erreur()}"
            except COUPURES as erreur:
                cause = str(getattr(erreur, "reason", None) or erreur) or type(erreur).__name__
            if time.monotonic() >= fin:
                raise Injoignable(f"lanceur injoignable ({self.url}) : {cause}")
            time.sleep(min(self.pause, 2.0))

    def _refus(self, reponse: Reponse) -> Refuse:
        if reponse.code == 401:
            return Refuse("jeton refusé par le lanceur : JETON_LANCEUR diffère de celui de spark-lots")
        return Refuse(f"demande refusée par le lanceur (HTTP {reponse.code}) : {reponse.erreur()}")

    def _json(self, methode: str, chemin: str, corps=None, attendus=(200,), tolerance: float | None = None):
        reponse = self._appel(methode, chemin, corps, tolerance)
        if reponse.code not in attendus:
            raise self._refus(reponse)
        return reponse.json()

    def sante(self) -> dict:
        reponse = self._appel("GET", "/sante")
        if reponse.code != 200:
            raise Injoignable(f"lanceur pas prêt (HTTP {reponse.code}) : {reponse.erreur()}")
        return reponse.json()

    def catalogue(self) -> dict:
        return self._json("GET", "/catalogue")["travaux"]

    def liste(self, derniers: int = 20) -> list[dict]:
        return self._json("GET", f"/travaux?derniers={int(derniers)}")["travaux"]

    def etat(self, ident: str) -> dict:
        return self._json("GET", f"/travaux/{ident}")

    def annuler(self, ident: str, tolerance: float | None = None) -> dict:
        return self._json("DELETE", f"/travaux/{ident}", attendus=(200, 202), tolerance=tolerance)

    def journal(self, ident: str, derniers: int = 200) -> str:
        reponse = self._appel("GET", f"/travaux/{ident}/journal?derniers={int(derniers)}")
        if reponse.code != 200:
            raise self._refus(reponse)
        return reponse.octets.decode("utf-8", "replace")

    def morceau(self, ident: str, depuis: int) -> tuple[bytes, int, int]:
        """Suite du journal à partir de l'octet `depuis` : (octets, position atteinte, taille du journal)."""
        reponse = self._appel("GET", f"/travaux/{ident}/journal?depuis={int(depuis)}")
        if reponse.code != 200:
            raise self._refus(reponse)
        entetes = {nom.lower(): valeur for nom, valeur in reponse.entetes.items()}
        position = int(entetes.get("x-position", depuis + len(reponse.octets)))
        return reponse.octets, position, int(entetes.get("x-taille", position))

    def soumettre(self, travail: str, parametres: dict | None = None, cle: str | None = None, forcer: bool = False,
                  attente_place: float = 0.0) -> Demande:
        """Demande un travail. Si le lanceur est occupé, redemande pendant `attente_place` secondes au plus."""
        corps = {"travail": travail, "parametres": parametres or {}, "cle": cle or cle_manuelle(travail),
                 "forcer": bool(forcer)}
        fin = time.monotonic() + attente_place
        while True:
            reponse = self._appel("POST", "/travaux", corps)
            if reponse.code in (200, 201):
                return Demande(reponse.json(), nouveau=reponse.code == 201)
            if reponse.code != 409:
                raise self._refus(reponse)
            if time.monotonic() >= fin:
                raise Injoignable(f"lanceur occupé : {reponse.erreur()}")
            self.dire(f"lanceur occupé ({reponse.erreur()}) : nouvelle demande dans {self.pause_place:.0f} s")
            time.sleep(self.pause_place)

    def suivre(self, ident: str, ecrire, depuis: int = 0, marge_s: float = MARGE_SUIVI_S) -> dict:
        """Recopie le journal ligne par ligne avec `ecrire` jusqu'à la fin du travail, puis rend son état final.

        Le lanceur arrête lui-même un travail qui dépasse sa durée maximale (limite_min). Un travail encore « en_cours »
        `marge_s` secondes après cette durée, comptée depuis le début du suivi, veut dire un lanceur bloqué : le suivi
        s'arrête alors avec Injoignable, au lieu d'attendre sans fin."""
        decodeur = codecs.getincrementaldecoder("utf-8")(errors="replace")  # un caractère peut être coupé en deux
        reste, position, limite = "", depuis, None
        debut = time.monotonic()
        while True:
            travail = self.etat(ident)  # l'état d'abord : s'il est final, le journal lu ensuite est complet
            if limite is None and travail.get("limite_min") is not None:
                limite = debut + float(travail["limite_min"]) * 60 + marge_s
            while True:
                octets, position, taille = self.morceau(ident, position)
                *lignes, reste = (reste + decodeur.decode(octets)).split("\n")
                for ligne in lignes:
                    ecrire(ligne.rstrip("\r"))
                if not octets or position >= taille:
                    break
            if travail["etat"] != "en_cours":
                reste += decodeur.decode(b"", final=True)
                if reste:
                    ecrire(reste.rstrip("\r"))
                return travail
            if limite is not None and time.monotonic() > limite:
                raise Injoignable(f"travail {travail['travail']} ({ident}) toujours en cours bien après sa durée maximale "
                                  f"({travail['limite_min']} min) : lanceur bloqué ? voir « ./vigie.sh journal spark-lots »")
            time.sleep(self.pause)


# --- Commande -------------------------------------------------------------------------------------------------------------

def parametres_du_travail(mots: list[str]) -> dict:
    """« --nom valeur », « --nom=valeur » ou « nom=valeur » : le lanceur contrôle ensuite chaque nom et chaque valeur."""
    parametres, rang = {}, 0
    while rang < len(mots):
        mot = mots[rang]
        if mot.startswith("--") and "=" in mot:
            nom, valeur = mot[2:].split("=", 1)
            rang += 1
        elif mot.startswith("--"):
            if rang + 1 >= len(mots):
                raise ValueError(f"valeur manquante après {mot}")
            nom, valeur = mot[2:], mots[rang + 1]
            rang += 2
        elif "=" in mot and not mot.startswith("-"):
            nom, valeur = mot.split("=", 1)
            rang += 1
        else:
            raise ValueError(f"argument incompris : {mot!r} (attendu : --parametre valeur)")
        nom = nom.replace("-", "_")
        if not re.fullmatch(r"[a-z][a-z0-9_]{0,39}", nom):
            raise ValueError(f"nom de paramètre invalide : {nom!r}")
        if nom in parametres:
            raise ValueError(f"paramètre donné deux fois : {nom}")
        parametres[nom] = valeur
    return parametres


def lecteur_arguments() -> argparse.ArgumentParser:
    lecteur = argparse.ArgumentParser(
        prog="./vigie.sh travail", allow_abbrev=False,
        description="Lance un travail Spark par le lanceur de spark-lots, comme Airflow, et recopie son journal.",
        epilog="Exemples : travail silver --reglage v1 ; travail porte --derogation \"format accepté, voir ticket 12\" ; "
               "travail --liste. Code de sortie : celui du travail (0 réussi, 2 échec, 99 rien de nouveau).")
    lecteur.add_argument("nom", nargs="?", help="nom du travail, dans conf/travaux.json")
    lecteur.add_argument("--forcer", action="store_true", help="relancer même si la même clé a déjà réussi")
    lecteur.add_argument("--cle", help="clé de la demande (par défaut : manuel|<nom>|<date>|<hasard>)")
    lecteur.add_argument("--attendre", type=float, default=0.0, metavar="MINUTES",
                         help="si le lanceur est occupé, attendre sa place pendant ce nombre de minutes")
    actions = lecteur.add_mutually_exclusive_group()
    actions.add_argument("--liste", action="store_true", help="derniers travaux et leur état")
    actions.add_argument("--catalogue", action="store_true", help="travaux permis et leurs paramètres")
    actions.add_argument("--suivre", metavar="ID", help="recopier le journal d'un travail jusqu'à sa fin")
    actions.add_argument("--annuler", metavar="ID", help="arrêter un travail en cours")
    return lecteur


def afficher_liste(travaux: list[dict]) -> None:
    if not travaux:
        print("aucun travail dans l'historique du lanceur")
    for travail in travaux:
        code = "" if travail.get("code_retour") is None else f"code {travail['code_retour']}"
        parametres = " ".join(f"--{nom}={valeur}" for nom, valeur in sorted(travail["parametres"].items()))
        print(f"{travail['id']}  {travail['debut']}  {travail['travail']:<14} {travail['etat']:<16} {code:<8} {parametres}")


def afficher_catalogue(catalogue: dict) -> None:
    for nom, definition in catalogue.items():
        parametres = ", ".join(f"--{p} « {motif} »" for p, motif in definition["parametres"].items()) or "aucun paramètre"
        print(f"{nom:<14} {definition['minutes']:>4} min  {definition['module']:<34} {parametres}")


def terminer(travail: dict) -> int:
    print(f"== {resume(travail)}", flush=True)
    return code_sortie(travail)


def main(argv=None) -> int:
    lecteur = lecteur_arguments()
    args, reste = lecteur.parse_known_args(argv)
    try:
        parametres = parametres_du_travail(reste)
    except ValueError as erreur:
        lecteur.error(str(erreur))
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(errors="replace")  # un caractère imprévu du journal ne doit pas arrêter le suivi
    client = Client()
    if not client.jeton:
        print("ERREUR : JETON_LANCEUR absent : lancer la commande par « ./vigie.sh travail ... »", file=sys.stderr)
        return 2
    ident = args.suivre
    try:
        if args.liste:
            afficher_liste(client.liste())
            return 0
        if args.catalogue:
            afficher_catalogue(client.catalogue())
            return 0
        if args.annuler:
            travail = client.annuler(args.annuler)
            print(f"arrêt demandé : {resume(travail)}" if travail["etat"] == "en_cours" else f"déjà fini : {resume(travail)}")
            return 0
        if not ident:
            if not args.nom:
                lecteur.print_help(sys.stderr)
                return 2
            demande = client.soumettre(args.nom, parametres, args.cle, args.forcer, args.attendre * 60)
            ident = demande.travail["id"]
            if demande.nouveau:
                client.dire(f"travail {args.nom} accepté par le lanceur : identifiant {ident}")
            else:
                client.dire(f"même demande déjà connue du lanceur : {resume(demande.travail)}")
        return terminer(client.suivre(ident, ecrire=lambda ligne: print(ligne, flush=True)))
    except Refuse as erreur:
        print(f"ERREUR : {erreur}", file=sys.stderr)
        return 2
    except Injoignable as erreur:
        print(f"ERREUR : {erreur}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        if ident:
            print(f"\nsuivi interrompu : le travail {ident} continue dans le lanceur. Le suivre : "
                  f"./vigie.sh travail --suivre {ident} ; l'arrêter : ./vigie.sh travail --annuler {ident}", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
