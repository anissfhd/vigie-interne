"""Rejeu de l'historique préparé dans activites.brutes, dans l'ordre du temps métier.

    python -m vigie.sources.rejeu [--facteur 0] [--jusqu-au 2010-06-01] [--dossier donnees/cert/prepare]

Chaque message est scellé avec la clé de son employé : clé Kafka = employe_pseudo, valeur =
pseudo.sceller(contrat.encoder(message), clé, employe_pseudo). Les changements RH sont écrits dans PostgreSQL quand le
temps métier atteint leur date d'effet, et Debezium les porte dans Kafka : une activité ne part qu'après lecture de ces
changements dans leur topic CDC (garantie G1). Le référentiel des postes part dans ref.postes à sa date d'effet.

Reprise : technique.avancement garde, pour chaque mois, le nombre de lignes confirmées par Kafka. Après un arrêt propre
(fin, --jusqu-au, Ctrl-C ou docker stop), la reprise n'envoie aucun doublon ; après une coupure brutale, au plus les
20 000 dernières lignes repartent, avec le même contenu (Silver dédoublonne sur id_evenement).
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
        avancement = self.base.avancement()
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
    except KeyboardInterrupt:
        print("rejeu interrompu : relancer la même commande pour reprendre", file=sys.stderr)
        return 2
    except (kafka.EnvoiEchoue, BarriereNonFranchie) as erreur:
        print(f"ERREUR : {erreur}", file=sys.stderr)
        return 2
    except Exception as erreur:  # noqa: BLE001 - le programme rend 2 et dit pourquoi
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
    if bilan.termine and not rejeu.repris and options.facteur == 0:
        # Seul un rejeu complet, d'une traite et au plus vite, donne des chiffres comparables pour le rapport.
        outils.deposer_mesures("sources_rejeu", {
            "sources_rejeu_nb_messages": bilan.messages,
            "sources_rejeu_nb_ignores_effaces": bilan.ignores,
            "sources_rejeu_nb_lignes_rh": rejeu.calendrier.lignes_rh,
            "sources_rejeu_nb_postes": rejeu.calendrier.postes_envoyes,
            "sources_rejeu_duree_s": {"valeur": round(duree, 1), "decimales": 1, "unite": "s"},
            "sources_rejeu_attente_depart_s": {"valeur": round(rejeu.attente_depart, 1), "decimales": 1, "unite": "s"},
            "sources_rejeu_attente_rh_s": {"valeur": round(rejeu.calendrier.duree_rh, 1), "decimales": 1, "unite": "s"},
            "sources_rejeu_debit": {"valeur": round(bilan.messages / max(rejeu.duree_envoi, 1e-9)), "decimales": 0},
            "sources_rejeu_octets_moyens": {"valeur": round(emetteur.octets / max(emetteur.envoyes, 1), 1), "decimales": 0}})
    else:
        print("(rejeu partiel, repris ou ralenti : mesures du rapport non déposées)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
