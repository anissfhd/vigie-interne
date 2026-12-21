"""Rejeu de l'historique préparé dans activites.brutes, dans l'ordre du temps métier.

    python -m vigie.sources.rejeu [--facteur 0] [--jusqu-au 2010-06-01] [--dossier donnees/cert/prepare]

Chaque message est scellé avec la clé de son employé : clé Kafka = employe_pseudo, valeur =
pseudo.sceller(contrat.encoder(message), clé, employe_pseudo). Les changements RH sont écrits dans PostgreSQL quand le
temps métier atteint leur date d'effet, et Debezium les porte dans Kafka : une activité ne part qu'après lecture de ces
changements dans leur topic CDC (garantie G1). Le référentiel des postes part dans ref.postes à sa date d'effet.

Reprise : technique.avancement garde, pour chaque mois, le nombre de lignes confirmées par Kafka. Après un arrêt propre
(fin, --jusqu-au, Ctrl-C ou docker stop), la reprise n'envoie aucun doublon ; après une coupure brutale, au plus les
20 000 dernières lignes repartent, avec le même contenu (Silver dédoublonne sur id_evenement).

Mesures du rapport (sources_rejeu.json) : un rejeu fait au plus vite (--facteur 0) peut l'être en plusieurs tronçons,
--jusqu-au puis la suite, comme dans tests/integration/chaine.sh. Chaque tronçon note ses chiffres dans
preuves/rejeu/troncons.json, et le dernier dépose leur somme, à condition que chaque tronçon commence exactement où le
précédent s'est arrêté. Un tronçon interrompu, en échec ou ralenti rompt la suite : rien n'est alors déposé.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import traceback
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from vigie import config, pseudo
from vigie.sources import outils
from vigie.sources import topics as kafka
from vigie.sources.amorcer import charger_donnees
from vigie.sources.barriere import BarriereCdc, BarriereNonFranchie
from vigie.sources.base_rh import INCONNU, BaseRh
from vigie.sources.dossier import Dossier, DossierRefuse

LOT = 20_000            # lignes entre deux confirmations
CONFIRMATION_S = 10.0   # au plus 10 s réelles entre deux confirmations, même au ralenti
AFFICHAGE_S = 5.0


@dataclass
class Bilan:
    lignes: int = 0          # lignes du dossier traitées pendant cette exécution
    messages: int = 0        # messages d'activité envoyés
    ignores: int = 0         # lignes d'employés effacés, jamais envoyées
    mois_termines: int = 0
    arret: str | None = None  # date métier d'arrêt, si --jusqu-au l'a atteinte
    termine: bool = False     # tout le dossier a été envoyé


class Rejeu:
    def __init__(self, dossier: Dossier, base, emetteur, barriere, topics: kafka.Topics, facteur: float = 0.0,
                 jusqu_au: str | None = None, publies: dict[str, bytes] | None = None, sortie=print, montre=time.monotonic):
        """`publies` : dernière valeur de chaque poste dans ref.postes (lue dans Kafka si absente)."""
        self.dossier, self.base, self.emetteur, self.barriere, self.topics = dossier, base, emetteur, barriere, topics
        self.facteur, self.publies, self.sortie, self.montre = facteur, publies, sortie, montre
        fin = dossier.reperes["debut_simulation"]  # au-delà, c'est le générateur qui fait avancer le temps métier
        self.fin = min(jusqu_au, fin) if jusqu_au else fin
        self.bilan = Bilan()
        self.repere = None  # (temps métier, temps réel) du premier message, pour la cadence
        self.debut_reel = self.derniere_confirmation = self.dernier_affichage = montre()

    def executer(self) -> Bilan:
        changements = self.dossier.changements()
        self.coffre = self.base.coffre()
        if INCONNU not in self.coffre:
            raise RuntimeError("coffre vide : lancer d'abord « python -m vigie.sources.amorcer »")
        self.effaces = outils.effaces(self.base, outils.identifiants_rh(changements) | set(self.coffre))
        publies = self.publies if self.publies is not None else kafka.etat_compacte(self.topics.postes)
        self.calendrier = outils.Calendrier(
            self.base, self.emetteur, self.barriere, self.topics, outils.filtrer_changements(changements, self.effaces),
            outils.postes_publies(self.dossier.postes(), self.effaces), publies)
        avancement = self.avancement_depart = self.base.avancement()
        self.repris = any(n or termine for n, termine in avancement.values())
        debut = self.montre()
        self.barriere.au_depart()
        self.attente_depart = self.montre() - debut
        self.debut_envoi = self.montre()
        for mois in self.dossier.mois():
            confirmees, termine = avancement.get(mois, (0, False))
            if termine:
                continue
            if not self._mois(mois, confirmees):
                break
            self.bilan.mois_termines += 1
        else:
            self.bilan.termine = True
        self.calendrier.atteindre(self.fin)
        self.emetteur.vider()
        self.duree_envoi = self.montre() - self.debut_envoi
        return self.bilan

    def _mois(self, mois: str, confirmees: int) -> bool:
        """Envoie la suite du mois à partir de la première ligne non confirmée. Rend faux si la date d'arrêt est atteinte."""
        position = 0  # lignes du mois traitées, envoyées ou ignorées
        try:
            for ligne in self.dossier.lignes(mois):
                if position < confirmees:
                    position += 1
                    continue
                message = json.loads(ligne)
                horodatage = message["horodatage"]
                if horodatage >= self.fin:
                    self.bilan.arret = self.fin
                    self._confirmer(mois, position, False, confirmees)
                    return False
                self.calendrier.atteindre(horodatage)  # G1 : changements RH et postes de date <= horodatage déjà dans Kafka
                self._cadencer(horodatage)
                self._envoyer(message["id_employe"], ligne)
                position += 1
                if position % LOT == 0 or self.montre() - self.derniere_confirmation >= CONFIRMATION_S:
                    self._confirmer(mois, position, False)
                self._afficher(mois, horodatage, position)
        except KeyboardInterrupt:
            self.sortie(f"arrêt demandé : confirmation des {position} premières lignes de {mois}")
            self._confirmer(mois, position, False, confirmees)
            raise
        self._confirmer(mois, position, True)
        self.sortie(f"{mois} terminé : {position} lignes")
        return True

    def _envoyer(self, id_employe: str, ligne: bytes) -> None:
        """`ligne` contient déjà les octets exacts de contrat.encoder(message) : la préparation les a écrits ainsi."""
        self.bilan.lignes += 1
        if id_employe in self.effaces:
            self.bilan.ignores += 1
            return
        nom, cle = self.coffre.get(id_employe, self.coffre[INCONNU])
        self.emetteur.envoyer(self.topics.activites, nom.encode(), pseudo.sceller(ligne, cle, nom))
        self.bilan.messages += 1

    def _confirmer(self, mois: str, lignes: int, termine: bool, deja: int | None = None) -> None:
        """Vide le producteur, puis note la position : une ligne n'est confirmée qu'une fois acceptée par Kafka."""
        if not termine and lignes == deja:
            return
        self.emetteur.vider()
        self.base.noter_avancement(mois, lignes, termine)
        self.derniere_confirmation = self.montre()

    def _cadencer(self, horodatage: str) -> None:
        """Avec --facteur F, une seconde réelle vaut F secondes métier. Les accusés de réception continuent pendant l'attente."""
        if self.facteur <= 0:
            return
        instant = datetime.fromisoformat(horodatage)
        if self.repere is None:
            self.repere = (instant, self.montre())
            return
        cible = self.repere[1] + (instant - self.repere[0]).total_seconds() / self.facteur
        while (reste := cible - self.montre()) > 0:
            self.emetteur.attendre(min(reste, 1.0))

    def _afficher(self, mois: str, horodatage: str, position: int) -> None:
        maintenant = self.montre()
        if maintenant - self.dernier_affichage < AFFICHAGE_S:
            return
        self.dernier_affichage = maintenant
        debit = self.bilan.messages / max(maintenant - self.debut_reel, 1e-9)
        self.sortie(f"{horodatage} | {mois} : {position} lignes | {self.bilan.messages} messages envoyés, {debit:.0f} par seconde")


def fichier_troncons() -> Path:
    return config.dossier_preuves() / "rejeu" / "troncons.json"


def signature(avancement: dict) -> dict:
    """Avancement {mois: (lignes confirmées, terminé)} sous une forme que JSON garde telle quelle."""
    return {mois: [int(n), bool(termine)] for mois, (n, termine) in sorted(avancement.items())}


def cumuler(chemin: Path, depart: dict, fin: dict, troncon: dict) -> list[dict] | None:
    """Ajoute ce tronçon à ceux déjà notés, s'il commence exactement où le précédent s'est arrêté. Rend la suite des
    tronçons du rejeu, ou None si elle est rompue (reprise après une coupure, tronçon ralenti) : le fichier est alors
    supprimé, et rien ne sera déposé pour le rapport."""
    depart, fin = signature(depart), signature(fin)
    troncons = None
    if not any(n or termine for n, termine in depart.values()):
        troncons = []  # un rejeu qui commence : les tronçons d'un rejeu précédent sont oubliés
    else:
        try:
            note = json.loads(chemin.read_text(encoding="utf-8"))
            if note["fin"] == depart:
                troncons = list(note["troncons"])
        except (OSError, ValueError, KeyError, TypeError):
            troncons = None
    if troncons and fin == depart and not any(troncon[c] for c in ("messages", "ignores", "lignes_rh", "postes")):
        return troncons  # relance sans rien à envoyer (historique déjà rejoué) : la suite et le fichier restent tels quels
    if troncons is None or troncon["facteur"] != 0:
        oublier_troncons(chemin)
        return None
    troncons.append(troncon)
    chemin.parent.mkdir(parents=True, exist_ok=True)
    chemin.write_text(json.dumps({"fin": fin, "troncons": troncons}, ensure_ascii=False, indent=1), encoding="utf-8")
    return troncons


def oublier_troncons(chemin: Path | None = None) -> None:
    try:
        (chemin or fichier_troncons()).unlink(missing_ok=True)
    except OSError:
        pass


def mesures_rejeu(troncons: list[dict]) -> dict:
    """Somme des tronçons d'un rejeu complet : volumes, durées, débit d'envoi et taille moyenne d'un message."""
    def total(cle):
        return sum(t[cle] for t in troncons)

    def secondes(cle):
        return {"valeur": round(total(cle), 1), "decimales": 1, "unite": "s"}

    messages = total("messages")
    return {
        "sources_rejeu_nb_messages": messages,
        "sources_rejeu_nb_ignores_effaces": total("ignores"),
        "sources_rejeu_nb_lignes_rh": total("lignes_rh"),
        "sources_rejeu_nb_postes": total("postes"),
        "sources_rejeu_nb_troncons": len(troncons),
        "sources_rejeu_duree_s": secondes("duree_s"),
        "sources_rejeu_attente_depart_s": secondes("attente_depart_s"),
        "sources_rejeu_attente_rh_s": secondes("attente_rh_s"),
        "sources_rejeu_debit": {"valeur": round(messages / max(total("duree_envoi_s"), 1e-9)), "decimales": 0},
        "sources_rejeu_octets_moyens": {"valeur": round(total("octets") / max(total("envoyes"), 1), 1), "decimales": 0}}


def analyseur() -> argparse.ArgumentParser:
    a = argparse.ArgumentParser(prog="python -m vigie.sources.rejeu", description="Rejoue l'historique préparé dans Kafka")
    a.add_argument("--facteur", type=float, default=0.0,
                   help="secondes métier par seconde réelle ; 0 : au plus vite (défaut)")
    a.add_argument("--jusqu-au", dest="jusqu_au", type=outils.date_metier,
                   help="date métier d'arrêt : les activités datées avant partent, ainsi que les changements RH et les postes "
                        "qui prennent effet au plus tard à cette date ; relancer reprend ensuite sans doublon")
    a.add_argument("--dossier", type=Path, help="dossier préparé (défaut : <VIGIE_DONNEES>/<VIGIE_JEU>/prepare)")
    return a


def main(argv=None, *, topics: kafka.Topics | None = None, barriere=None, emetteur=None) -> int:
    """`topics`, `barriere` et `emetteur` ne servent qu'aux essais : préfixe des topics, Debezium absent, envois comptés."""
    options = analyseur().parse_args(argv)
    if options.facteur < 0:
        print("ERREUR : --facteur doit être positif ou nul", file=sys.stderr)
        return 2
    topics = topics or kafka.Topics()
    try:
        dossier = Dossier(options.dossier or config.dossier_prepare())
    except DossierRefuse as erreur:
        print(f"ERREUR : {erreur}", file=sys.stderr)
        return 2
    base = BaseRh()
    barriere = barriere if barriere is not None else BarriereCdc(base, topics)
    debut = time.monotonic()
    try:
        if not base.verrouiller():
            print("ERREUR : un autre programme des sources tient le verrou (rejeu, générateur, effacement ou amorçage)",
                  file=sys.stderr)
            return 2
        bilan_rh = charger_donnees(base, dossier)
        if bilan_rh["cles_creees"] or bilan_rh["lignes_modifiees"]:
            print(f"coffre et état RH initial complétés : {bilan_rh['cles_creees']} clé(s), {bilan_rh['lignes_modifiees']} ligne(s)")
        emetteur = emetteur if emetteur is not None else kafka.Emetteur()
        rejeu = Rejeu(dossier, base, emetteur, barriere, topics, options.facteur, options.jusqu_au)
        with outils.arret_propre():
            bilan = rejeu.executer()
        avancement_fin = base.avancement()
    except KeyboardInterrupt:
        oublier_troncons()  # un tronçon interrompu : les chiffres des tronçons ne s'additionnent plus
        print("rejeu interrompu : relancer la même commande pour reprendre", file=sys.stderr)
        return 2
    except (kafka.EnvoiEchoue, BarriereNonFranchie) as erreur:
        oublier_troncons()
        print(f"ERREUR : {erreur}", file=sys.stderr)
        return 2
    except Exception as erreur:  # noqa: BLE001 - le programme rend 2 et dit pourquoi
        oublier_troncons()
        traceback.print_exc()
        print(f"ERREUR : {type(erreur).__name__} : {erreur}", file=sys.stderr)
        return 2
    finally:
        barriere.fermer()
        base.fermer()
    duree = time.monotonic() - debut
    etat = "historique complet envoyé" if bilan.termine else f"arrêt au temps métier {bilan.arret or rejeu.fin}"
    print(f"{etat} : {bilan.messages} messages, {bilan.ignores} ligne(s) d'employés effacés ignorée(s), "
          f"{rejeu.calendrier.lignes_rh} ligne(s) RH écrite(s), {rejeu.calendrier.postes_envoyes} poste(s) publié(s), {duree:.1f} s "
          f"(dont {rejeu.attente_depart:.1f} s d'attente de Debezium au départ et {rejeu.calendrier.duree_rh:.1f} s pour les "
          f"changements RH)")
    troncon = {"facteur": options.facteur, "messages": bilan.messages, "ignores": bilan.ignores,
               "lignes_rh": rejeu.calendrier.lignes_rh, "postes": rejeu.calendrier.postes_envoyes, "duree_s": duree,
               "attente_depart_s": rejeu.attente_depart, "attente_rh_s": rejeu.calendrier.duree_rh,
               "duree_envoi_s": rejeu.duree_envoi, "octets": emetteur.octets, "envoyes": emetteur.envoyes}
    try:
        troncons = cumuler(fichier_troncons(), rejeu.avancement_depart, avancement_fin, troncon)
    except OSError as erreur:
        print(f"ATTENTION : tronçon du rejeu non noté ({erreur})")
        troncons = None
    if troncons is None:
        print("(rejeu repris après une coupure, ou ralenti : mesures du rapport non déposées)")
    elif bilan.termine:
        # Seul un rejeu complet, au plus vite et sans tronçon rompu, donne des chiffres comparables pour le rapport.
        outils.deposer_mesures("sources_rejeu", mesures_rejeu(troncons))
    else:
        print(f"tronçon {len(troncons)} du rejeu noté : ses chiffres s'ajouteront à ceux de la suite")
    return 0


if __name__ == "__main__":
    sys.exit(main())
