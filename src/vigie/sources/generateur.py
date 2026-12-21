"""Activité simulée après la fin des données, envoyée en continu dans activites.brutes.

    python -m vigie.sources.generateur [--facteur 60] [--debut prochain:22:30] [--heures 6 | --jusqu-au AAAA-MM-JJ]
                                       [--menace fuite_usb [--menace-a 23:00] [--cible EMP0001] [--copies 18]]

Chaque employé encore présent rejoue une de ses vraies journées (contrat.evenements_du_jour) ; l'horloge commune
(contrat.Horloge) fait avancer le temps métier de --facteur secondes par seconde réelle. Les messages sont scellés comme
ceux du rejeu, avec origine = "generateur". Le départ reprend après le dernier temps métier valide lu à la fin du topic :
relancer le générateur ne remonte jamais le temps.

--menace ajoute un scénario de menace (contrat.scenario_menace) sur une cible de démonstration encore active, sans droit
USB et jamais utilisée. La vérité est écrite dans <VIGIE_DONNEES>/<VIGIE_JEU>/journaux/verite_demo.csv, jamais dans Kafka.
Ctrl-C (ou docker stop) arrête proprement : ce qui est parti est confirmé par Kafka avant la sortie. Lancé par
« ./vigie.sh outil » (docker exec sans terminal), Ctrl-C n'atteint pas le programme : l'arrêter alors avec
« ./vigie.sh outil vigie.sources.generateur --arreter », qui lui envoie le même signal.
"""
from __future__ import annotations

import argparse
import os
import re
import signal
import sys
import tempfile
import time
import traceback
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

from vigie import config, pseudo
from vigie.sources import connecteur, contrat, outils
from vigie.sources import topics as kafka
from vigie.sources.barriere import BarriereCdc, BarriereNonFranchie
from vigie.sources.base_rh import INCONNU, BaseRh
from vigie.sources.dossier import Dossier, DossierRefuse

MENACES = ("fuite_usb",)
VERITE = ("id_evenement", "scenario", "id_employe", "id_poste", "horodatage")
LECTURE_FIN = 50          # derniers messages lus par partition pour retrouver le temps métier atteint
MENACE_APRES_MIN = 30     # sans --menace-a, la menace commence 30 minutes métier après le départ
AFFICHAGE_S = 10.0
HEURE = re.compile(r"([01][0-9]|2[0-3]):([0-5][0-9])")
FICHIER_PID = Path(tempfile.gettempdir()) / "vigie-generateur.pid"  # dans le conteneur : partagé par les docker exec


class Refus(ValueError):
    """Demande impossible : rien n'est envoyé."""


# --- Options -------------------------------------------------------------------------------------------------------------

def moment(valeur: str):
    """« HH:MM » (prochaine occurrence), « prochain:HH:MM » ou date métier."""
    texte = valeur.removeprefix("prochain:")
    if trouve := HEURE.fullmatch(texte):
        return int(trouve[1]), int(trouve[2])
    if texte != valeur:
        raise argparse.ArgumentTypeError(f"heure attendue après « prochain: » (HH:MM) : {valeur}")
    return datetime.fromisoformat(outils.date_metier(valeur))


def resoudre(demande, apres: datetime) -> datetime:
    """Instant demandé, au plus tôt `apres` : une heure HH:MM désigne sa première occurrence à partir de `apres`."""
    if demande is None:
        return apres
    if isinstance(demande, tuple):
        return contrat.prochain(apres - timedelta(seconds=1), *demande)
    return demande


def depart(dossier: Dossier, reprise: datetime | None, demande=None, sortie=print) -> datetime:
    """Premier instant simulé : après la fin des données, après le temps métier déjà atteint, au plus tôt la demande."""
    t0 = dossier.debut_simulation
    if reprise is not None and reprise + timedelta(seconds=1) > t0:
        t0 = reprise + timedelta(seconds=1)
    voulu = resoudre(demande, t0)
    if voulu < t0:
        sortie(f"début demandé ({outils.texte(voulu)}) avant le temps métier déjà atteint : départ à {outils.texte(t0)}")
        return t0
    return voulu


def choisir_cible(cibles: list[tuple[str, str]], statuts: dict[str, str], usb: set[str], exclus: set[str],
                  deja: set[str], demandee: str | None = None) -> tuple[str, str]:
    """Cible de la démonstration : encore active, sans droit USB, jamais utilisée (donnees.md, § 8.4)."""
    if demandee is not None:
        postes = [p for e, p in cibles if e == demandee]
        if not postes:
            raise Refus(f"{demandee} n'est pas dans cibles_demo.csv")
        if statuts.get(demandee) != "actif" or demandee in exclus:
            raise Refus(f"{demandee} n'est plus actif, ou n'a plus de clé")
        return demandee, postes[0]
    possibles = [(e, p) for e, p in cibles if statuts.get(e) == "actif" and e not in usb and e not in exclus and e not in deja]
    if not possibles:
        raise Refus("plus aucune cible de démonstration disponible (toutes utilisées dans verite_demo.csv, parties ou "
                    "avec un droit USB) : donner --cible")
    return min(possibles, key=lambda c: contrat.tirage("cible", c[0]))


# --- Simulation ----------------------------------------------------------------------------------------------------------

@dataclass
class Bilan:
    messages: int = 0
    menace: int = 0
    jours: int = 0
    dernier: str | None = None
    verite: list[tuple] = field(default_factory=list)


class Generateur:
    def __init__(self, dossier: Dossier, base, emetteur, barriere, topics: kafka.Topics, debut: datetime, fin: datetime | None,
                 facteur: float, coffre: dict, effaces: set[str], menace: list[dict] = (), publies: dict[str, bytes] | None = None,
                 sortie=print, montre=time.monotonic):
        """`barriere` à None : Debezium ne tourne pas, les changements RH ne sont pas appliqués. `publies` : état de ref.postes."""
        self.dossier, self.base, self.emetteur, self.barriere, self.topics = dossier, base, emetteur, barriere, topics
        self.publies = publies
        self.debut, self.fin, self.facteur = debut, fin, facteur
        self.coffre, self.effaces, self.sortie, self.montre = coffre, effaces, sortie, montre
        self.menace = sorted(menace, key=contrat.cle_tri)
        self.ids_menace = {m["id_evenement"] for m in self.menace}
        self.bilan = Bilan()
        self.verite_en_attente: list[tuple] = []

    def executer(self) -> Bilan:
        changements = outils.filtrer_changements(self.dossier.changements(), self.effaces)
        publies = self.publies if self.publies is not None else kafka.etat_compacte(self.topics.postes)
        self.calendrier = outils.Calendrier(self.base, self.emetteur, self.barriere, self.topics, changements,
                                            outils.postes_publies(self.dossier.postes(), self.effaces), publies)
        modeles, dernier_jour = self.dossier.modeles(), self.dossier.dernier_jour_modele
        if self.barriere is not None:
            self.barriere.au_depart()
        self.horloge = contrat.Horloge(self.debut, self.facteur, self.montre())
        self.dernier_affichage = self.montre()
        jour, premier = self.debut.date(), outils.texte(self.debut)
        try:
            while True:
                minuit = max(datetime.combine(jour, datetime.min.time()), self.debut)
                if self.fin is not None and minuit >= self.fin:
                    break
                self._attendre(minuit)
                self.calendrier.atteindre(outils.texte(minuit))  # changements RH du jour, avant de savoir qui travaille
                statuts, usb = self.base.statuts(), self.base.droits_usb()
                actifs = {e for e in modeles.employes if statuts.get(e) == "actif" and e in self.coffre} - self.effaces
                evenements = contrat.evenements_du_jour(jour, modeles, actifs, usb, dernier_jour)
                evenements += [m for m in self.menace if m["horodatage"][:10] == jour.isoformat()]
                for message in sorted(evenements, key=contrat.cle_tri):
                    if message["horodatage"] < premier:
                        continue
                    if self.fin is not None and message["horodatage"] >= outils.texte(self.fin):
                        return self.bilan
                    instant = datetime.fromisoformat(message["horodatage"])
                    self.calendrier.atteindre(message["horodatage"])  # G1
                    self._attendre(instant)
                    self._envoyer(message)
                self.bilan.jours += 1
                jour += timedelta(days=1)
        finally:
            self.confirmer()
        return self.bilan

    def _envoyer(self, message: dict) -> None:
        nom, cle = self.coffre.get(message["id_employe"], self.coffre[INCONNU])
        self.emetteur.envoyer(self.topics.activites, nom.encode(), pseudo.sceller(contrat.encoder(message), cle, nom))
        self.bilan.messages += 1
        self.bilan.dernier = message["horodatage"]
        if message["id_evenement"] in self.ids_menace:
            self.bilan.menace += 1
            self.verite_en_attente.append((message["id_evenement"], "fuite_usb", message["id_employe"], message["id_poste"],
                                           message["horodatage"]))
            if self.bilan.menace == len(self.menace):
                self.sortie(f"{message['horodatage']} | scénario de menace terminé : {self.bilan.menace} événements")
                self.confirmer()

    def confirmer(self) -> None:
        """Vide le producteur, puis écrit la vérité des événements de menace partis : elle ne cite que ce que Kafka a reçu."""
        self.emetteur.vider()
        if self.verite_en_attente:
            outils.ajouter_csv(self.dossier.journaux / "verite_demo.csv", VERITE, self.verite_en_attente)
            self.bilan.verite += self.verite_en_attente
            self.verite_en_attente = []

    def _attendre(self, instant: datetime) -> None:
        """Attend que l'horloge commune atteigne `instant`, en traitant les accusés de réception de Kafka."""
        if self.facteur > 0:
            while (ecart := (instant - self.horloge.lire(self.montre())).total_seconds()) > 0:
                self.emetteur.attendre(min(ecart / self.facteur, 1.0))
                self._afficher()
        self._afficher()

    def _afficher(self) -> None:
        maintenant = self.montre()
        if maintenant - self.dernier_affichage < AFFICHAGE_S:
            return
        self.dernier_affichage = maintenant
        courant = self.horloge.lire(maintenant) if self.facteur > 0 else None
        temps = outils.texte(courant) if courant else self.bilan.dernier
        self.sortie(f"{temps} | {self.bilan.messages} messages envoyés, dont {self.bilan.menace} de menace")


# --- Programme -----------------------------------------------------------------------------------------------------------

def analyseur() -> argparse.ArgumentParser:
    a = argparse.ArgumentParser(prog="python -m vigie.sources.generateur", description="Activité simulée après la fin des données")
    a.add_argument("--facteur", type=float, default=60.0,
                   help="secondes métier par seconde réelle (défaut : 60) ; 0 : au plus vite, avec --heures ou --jusqu-au")
    a.add_argument("--debut", type=moment, help="prochain:HH:MM, HH:MM ou date métier ; jamais avant le temps métier atteint")
    a.add_argument("--heures", type=float, help="durée simulée, en heures métier")
    a.add_argument("--jusqu-au", dest="jusqu_au", type=outils.date_metier, help="date métier de fin")
    a.add_argument("--menace", choices=MENACES, help="ajoute un scénario de menace")
    a.add_argument("--menace-a", dest="menace_a", type=moment,
                   help=f"début de la menace : HH:MM ou date métier (défaut : {MENACE_APRES_MIN} minutes métier après le départ)")
    a.add_argument("--cible", help="employé visé par la menace (défaut : tirage parmi cibles_demo.csv)")
    a.add_argument("--copies", type=int, default=18, help="copies de fichiers de la menace (défaut : 18)")
    a.add_argument("--dossier", type=Path, help="dossier préparé (défaut : <VIGIE_DONNEES>/<VIGIE_JEU>/prepare)")
    a.add_argument("--arreter", action="store_true", help="arrête proprement le générateur qui tourne dans ce conteneur")
    return a


def arreter() -> int:
    """Envoie Ctrl-C (SIGINT) au générateur en marche : il confirme ses envois et écrit la vérité avant de sortir."""
    try:
        pid = int(FICHIER_PID.read_text(encoding="utf-8"))
        # Un fichier resté après un arrêt brutal peut désigner un autre programme : vérifier avant d'envoyer le signal.
        if b"vigie.sources.generateur" not in Path(f"/proc/{pid}/cmdline").read_bytes():
            raise ProcessLookupError(pid)
        os.kill(pid, signal.SIGINT)
    except (OSError, ValueError):
        FICHIER_PID.unlink(missing_ok=True)
        print("aucun générateur en marche dans ce conteneur")
        return 0
    print(f"arrêt demandé au générateur (processus {pid}) : il confirme ses envois, puis s'arrête")
    return 0


def preparer_menace(options, dossier: Dossier, base, coffre: dict, effaces: set[str], debut: datetime) -> list[dict]:
    if options.menace is None:
        return []
    demande = options.menace_a if options.menace_a is not None else debut + timedelta(minutes=MENACE_APRES_MIN)
    instant = resoudre(demande, debut)
    if instant < debut:
        raise Refus(f"la menace ({outils.texte(instant)}) tomberait avant le départ ({outils.texte(debut)})")
    deja = {ligne["id_employe"] for ligne in outils.lire_csv(dossier.journaux / "verite_demo.csv")}
    exclus = effaces | {e for e in (c[0] for c in dossier.cibles()) if e not in coffre}
    employe, poste = choisir_cible(dossier.cibles(), base.statuts(), base.droits_usb(), exclus, deja, options.cible)
    if options.copies < 1:
        raise Refus("--copies doit valoir au moins 1")
    print(f"menace {options.menace} : {employe} sur {poste}, à partir de {outils.texte(instant)} ({options.copies} copies)")
    return contrat.scenario_menace(options.menace, instant, employe, poste, options.copies)


def main(argv=None, *, topics: kafka.Topics | None = None, barriere=None) -> int:
    options = analyseur().parse_args(argv)
    if options.arreter:
        return arreter()
    if options.facteur < 0 or (options.facteur == 0 and options.heures is None and options.jusqu_au is None):
        print("ERREUR : --facteur positif ; avec --facteur 0, donner --heures ou --jusqu-au", file=sys.stderr)
        return 2
    topics = topics or kafka.Topics()
    try:
        dossier = Dossier(options.dossier or config.dossier_prepare())
    except DossierRefuse as erreur:
        print(f"ERREUR : {erreur}", file=sys.stderr)
        return 2
    base, generateur, debut_reel = BaseRh(), None, time.monotonic()
    try:
        if not base.verrouiller():
            print("ERREUR : un autre programme des sources tient le verrou (rejeu, générateur, effacement ou amorçage)",
                  file=sys.stderr)
            return 2
        avancement = base.avancement()
        restants = [m for m in dossier.mois() if not avancement.get(m, (0, False))[1]]
        if restants:
            raise Refus(f"rejeu inachevé (mois {restants[0]}) : le terminer d'abord, sinon l'historique arriverait après la simulation")
        coffre = base.coffre()
        if INCONNU not in coffre:
            raise Refus("coffre vide : lancer d'abord « python -m vigie.sources.amorcer »")
        effaces = outils.effaces(base, outils.identifiants_rh(dossier.changements()) | set(coffre))
        reprise = outils.dernier_temps_metier(kafka.lire(topics.activites, derniers=LECTURE_FIN), coffre)
        debut = depart(dossier, reprise, options.debut)
        fins = [datetime.fromisoformat(options.jusqu_au)] if options.jusqu_au else []
        if options.heures is not None:
            fins.append(debut + timedelta(hours=options.heures))
        fin = min(fins, default=None)
        menace = preparer_menace(options, dossier, base, coffre, effaces, debut)
        if barriere is None:
            if connecteur.en_marche():
                barriere = BarriereCdc(base, topics)
            else:
                print("ATTENTION : Debezium ne tourne pas : les changements RH datés de la simulation ne seront pas appliqués")
        print(f"départ au temps métier {outils.texte(debut)}, facteur {options.facteur:g}"
              + (f", fin à {outils.texte(fin)}" if fin else ", jusqu'à Ctrl-C"))
        generateur = Generateur(dossier, base, kafka.Emetteur(), barriere, topics, debut, fin, options.facteur, coffre, effaces, menace)
        FICHIER_PID.write_text(str(os.getpid()), encoding="utf-8")
        with outils.arret_propre():
            try:
                bilan = generateur.executer()
            except KeyboardInterrupt:
                bilan = generateur.bilan
                print("arrêt demandé")
            finally:
                if FICHIER_PID.exists() and FICHIER_PID.read_text(encoding="utf-8") == str(os.getpid()):
                    FICHIER_PID.unlink()
    except Refus as erreur:
        print(f"ERREUR : {erreur}", file=sys.stderr)
        return 2
    except (kafka.EnvoiEchoue, BarriereNonFranchie) as erreur:
        print(f"ERREUR : {erreur}", file=sys.stderr)
        return 2
    except Exception as erreur:  # noqa: BLE001 - le programme rend 2 et dit pourquoi
        traceback.print_exc()
        print(f"ERREUR : {type(erreur).__name__} : {erreur}", file=sys.stderr)
        return 2
    finally:
        if barriere is not None:
            barriere.fermer()
        base.fermer()
    print(f"{bilan.messages} messages envoyés jusqu'au temps métier {bilan.dernier or '-'}, dont {bilan.menace} de menace ; "
          f"{generateur.calendrier.lignes_rh} ligne(s) RH écrite(s), {time.monotonic() - debut_reel:.1f} s")
    if menace and bilan.menace < len(menace):
        print(f"ATTENTION : {len(menace) - bilan.menace} événement(s) de menace non envoyés (arrêt avant la fin du scénario)")
    if menace:
        # Le rapport décrit l'exécution de démonstration, celle qui joue une menace : un générateur lancé seulement pour
        # produire de l'activité (pendant la panne provoquée de la chaîne, par exemple) ne remplace pas ses chiffres.
        outils.deposer_mesures("sources_generateur", {
            "sources_generateur_nb_messages": bilan.messages, "sources_generateur_nb_menace": bilan.menace})
    else:
        print("(générateur sans scénario de menace : mesures du rapport non déposées)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
