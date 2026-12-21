"""Lot étiqueté de messages défectueux, pour montrer la quarantaine de Silver et le refus de la porte qualité.

    python -m vigie.sources.anomalies [--par-type 1] [--types json_illisible,doublon,...] [--a AAAA-MM-JJTHH:MM:SS]

Chaque anomalie part d'un vrai message d'un employé actif (journées modèles), daté du temps métier courant, avec un
nouvel identifiant GEN-... et origine = "generateur". Le code attendu de chaque type est celui de traitements.md, § 3.4.
Chaque envoi est noté, avec sa partition et sa position Kafka, dans <VIGIE_DONNEES>/<VIGIE_JEU>/journaux/anomalies_injectees.csv.

Par défaut partent les défauts de la source (criticité majeure) et le doublon. Les défauts de chiffrement (cle_absente,
mauvaise_cle, valeur_abimee) sont des défauts « de notre propre chaîne » : un seul suffit à faire refuser la publication
par la porte qualité. Eux et le retard ne partent que demandés (--types chiffrement,retard ou --types tout).
"""
from __future__ import annotations

import argparse
import hashlib
import sys
import traceback
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

from vigie import config, pseudo
from vigie.sources import contrat, outils
from vigie.sources import topics as kafka
from vigie.sources.base_rh import INCONNU, BaseRh
from vigie.sources.dossier import Dossier, DossierRefuse

QUARANTAINE = "quarantaine"
QUARANTAINE_BLOQUANTE = "quarantaine, défaut bloquant : la porte qualité refuse la publication"


@dataclass(frozen=True)
class Envoi:
    """Un message du lot : `valeur` est déjà scellée (ou abîmée), `cle` est la clé Kafka."""
    type_anomalie: str
    code_attendu: str
    destin_attendu: str
    id_evenement: str
    cle: str
    valeur: bytes


# (type, code attendu, destin attendu) ; un type peut donner plusieurs messages (doublon, conflit, retard).
TYPES = {
    "json_illisible": ("json_illisible", QUARANTAINE),
    "champ_absent": ("champ_absent", QUARANTAINE),
    "identifiant_invalide": ("identifiant_invalide", QUARANTAINE),
    "employe_invalide": ("employe_invalide", QUARANTAINE + " (clé technique INCONNU)"),
    "employe_inconnu": ("employe_inconnu", QUARANTAINE + " (clé technique INCONNU)"),
    "poste_invalide": ("poste_invalide", QUARANTAINE),
    "horodatage_invalide": ("horodatage_invalide", QUARANTAINE),
    "horodatage_hors_periode": ("horodatage_hors_periode", QUARANTAINE),
    "type_inconnu": ("type_inconnu", QUARANTAINE),
    "journal_incoherent": ("journal_incoherent", QUARANTAINE),
    "fichier_incoherent": ("fichier_incoherent", QUARANTAINE),
    "conflit_identifiant": ("conflit_identifiant", QUARANTAINE + " (le premier envoi, sans défaut, est inséré)"),
    "doublon": ("", "une seule ligne en Silver, le second envoi compté dans nb_doublons"),
    "cle_absente": ("cle_absente", QUARANTAINE_BLOQUANTE),
    "mauvaise_cle": ("dechiffrement_impossible", QUARANTAINE_BLOQUANTE),
    "valeur_abimee": ("dechiffrement_impossible", QUARANTAINE_BLOQUANTE),
    "retard": ("evenement_tardif", "insérée, marquée evenement_tardif (mineure)"),
}
GROUPES = {
    "defaut": [t for t in TYPES if t not in ("cle_absente", "mauvaise_cle", "valeur_abimee", "retard")],
    "chiffrement": ["cle_absente", "mauvaise_cle", "valeur_abimee"],
    "tout": list(TYPES),
}
COLONNES = ("envoye_le", "type_anomalie", "code_attendu", "destin_attendu", "id_evenement", "kafka_cle", "kafka_partition", "kafka_offset")
RETARD = timedelta(hours=2)  # au-delà de VIGIE_RETARD_MAX_S (1 h) : marqué tardif


def types_demandes(valeur: str) -> list[str]:
    choisis = []
    for nom in (v.strip() for v in valeur.split(",") if v.strip()):
        if nom in GROUPES:
            choisis += GROUPES[nom]
        elif nom in TYPES:
            choisis.append(nom)
        else:
            raise argparse.ArgumentTypeError(f"type inconnu : {nom} (types : {', '.join(TYPES)} ; groupes : {', '.join(GROUPES)})")
    return list(dict.fromkeys(choisis))


class Fabrique:
    """Construit les messages abîmés. Tout est déterminé par le temps métier choisi : relancer à la même date redonne
    les mêmes identifiants, ce qui ferait des doublons, d'où un nouveau temps métier à chaque lancement par défaut."""

    def __init__(self, bases: list[dict], coffre: dict[str, tuple[str, bytes]], instant: datetime):
        if len(bases) < 2:
            raise ValueError("il faut au moins deux employés actifs dans les journées modèles")
        self.bases, self.coffre, self.instant = bases, coffre, instant

    def base(self, type_anomalie: str, rang: int, decalage: int = 0) -> dict:
        """Vrai message (connexion d'un employé actif), daté du temps métier choisi, avec un nouvel identifiant."""
        n = int(contrat.tirage("anomalie", self.instant, type_anomalie, rang) * len(self.bases))
        horodatage = outils.texte(self.instant + timedelta(seconds=decalage))
        return {**self.bases[n], "id_evenement": contrat.identifiant_simule("anomalie", self.instant, type_anomalie, rang, decalage),
                "horodatage": horodatage, "origine": "generateur"}

    def sceller(self, type_anomalie: str, message: dict | bytes, employe: str | None = None) -> Envoi:
        """Scelle comme le rejeu : clé de l'employé, ou clé technique INCONNU s'il n'est pas dans le coffre."""
        clair = message if isinstance(message, bytes) else contrat.encoder(message)
        identifiant = "" if isinstance(message, bytes) else str(message.get("id_evenement") or "")
        nom, cle = self.coffre.get(employe if employe is not None else message["id_employe"], self.coffre[INCONNU])
        code, destin = TYPES[type_anomalie]
        return Envoi(type_anomalie, code, destin, identifiant, nom, pseudo.sceller(clair, cle, nom))

    def construire(self, type_anomalie: str, rang: int) -> list[Envoi]:
        m = self.base(type_anomalie, rang)
        employe = m["id_employe"]
        code, destin = TYPES[type_anomalie]
        if type_anomalie == "json_illisible":
            return [replace(self.sceller(type_anomalie, contrat.encoder(m)[:60], employe), id_evenement=m["id_evenement"])]
        if type_anomalie == "champ_absent":
            identifiant = m.pop("id_evenement")
            return [replace(self.sceller(type_anomalie, m), id_evenement=f"(retiré : {identifiant})")]
        alterations = {
            "identifiant_invalide": {"id_evenement": "EVT-" + m["id_evenement"][4:12]},
            "employe_invalide": {"id_employe": "?12"},
            "employe_inconnu": {"id_employe": "ZZZ9999"},
            "poste_invalide": {"id_poste": "POSTE-12"},
            "horodatage_invalide": {"horodatage": "2011-02-30T25:61:00"},
            "horodatage_hors_periode": {"horodatage": "2099-01-01T00:00:00"},
            "type_inconnu": {"type_evenement": "teleportation"},
            "journal_incoherent": {"journal": "usb"},
            "fichier_incoherent": {"fichier": {"extension": "zip", "type_reel": "zip", "extension_coherente": True, "nb_mots": 60}},
        }
        if type_anomalie in alterations:
            return [self.sceller(type_anomalie, {**m, **alterations[type_anomalie]})]
        if type_anomalie == "doublon":
            return [replace(self.sceller(type_anomalie, m), code_attendu="", destin_attendu="insérée (premier envoi)"),
                    self.sceller(type_anomalie, m)]
        if type_anomalie == "conflit_identifiant":
            autre = self.instant + timedelta(seconds=1)
            if autre.month != self.instant.month:  # la référence est cherchée dans le même mois
                autre = self.instant - timedelta(seconds=1)
            return [replace(self.sceller(type_anomalie, m), code_attendu="", destin_attendu="insérée (premier envoi)"),
                    self.sceller(type_anomalie, {**m, "horodatage": outils.texte(autre)})]
        if type_anomalie == "cle_absente":
            nom = "E" + hashlib.sha256(f"anomalie|{self.instant}|{rang}".encode()).hexdigest()[:20]
            return [Envoi(type_anomalie, code, destin, m["id_evenement"], nom, pseudo.sceller(contrat.encoder(m), pseudo.nouvelle_cle(), nom))]
        if type_anomalie == "mauvaise_cle":
            autres = [e for e in self.coffre if e not in (employe, INCONNU)]
            autre_nom, autre_cle = self.coffre[min(autres, key=lambda e: contrat.tirage("mauvaise_cle", e, rang))]
            nom = self.coffre[employe][0]
            return [Envoi(type_anomalie, code, destin, m["id_evenement"], nom, pseudo.sceller(contrat.encoder(m), autre_cle, autre_nom))]
        if type_anomalie == "valeur_abimee":
            envoi = self.sceller(type_anomalie, m)
            return [replace(envoi, valeur=envoi.valeur[:-1] + bytes([envoi.valeur[-1] ^ 0x01]))]  # un bit du code d'authentification
        if type_anomalie == "retard":
            # Même employé, donc même partition : un message valide avance d'abord l'horloge de la partition.
            tardif = self.base(type_anomalie, rang, decalage=-int(RETARD.total_seconds()))
            return [replace(self.sceller(type_anomalie, m), code_attendu="", destin_attendu="insérée (avance l'horloge de la partition)"),
                    self.sceller(type_anomalie, tardif)]
        raise ValueError(type_anomalie)


def bases_possibles(dossier: Dossier, statuts: dict[str, str], coffre: dict, effaces: set[str]) -> list[dict]:
    """Connexions réelles d'employés encore actifs et présents dans le coffre, dans un ordre stable."""
    vues, bases = set(), []
    for m in dossier.modeles().messages():
        e = m["id_employe"]
        if m["type_evenement"] == "connexion" and e not in vues and statuts.get(e) == "actif" and e in coffre and e not in effaces:
            vues.add(e)
            bases.append(m)
    return bases


def analyseur() -> argparse.ArgumentParser:
    a = argparse.ArgumentParser(prog="python -m vigie.sources.anomalies", description="Envoie un lot étiqueté de messages défectueux")
    a.add_argument("--par-type", dest="par_type", type=int, default=1, help="messages par type d'anomalie (défaut : 1)")
    a.add_argument("--types", type=types_demandes, default=GROUPES["defaut"],
                   help="types ou groupes séparés par des virgules (groupes : defaut, chiffrement, tout)")
    a.add_argument("--a", dest="instant", type=outils.date_metier,
                   help="temps métier des messages (défaut : une minute après le dernier temps métier valide du topic)")
    a.add_argument("--dossier", type=Path, help="dossier préparé (défaut : <VIGIE_DONNEES>/<VIGIE_JEU>/prepare)")
    return a


def main(argv=None, *, topics: kafka.Topics | None = None) -> int:
    options = analyseur().parse_args(argv)
    if options.par_type < 1:
        print("ERREUR : --par-type doit valoir au moins 1", file=sys.stderr)
        return 2
    topics = topics or kafka.Topics()
    try:
        dossier = Dossier(options.dossier or config.dossier_prepare())
    except DossierRefuse as erreur:
        print(f"ERREUR : {erreur}", file=sys.stderr)
        return 2
    base = BaseRh()
    try:
        coffre, statuts = base.coffre(), base.statuts()
        if INCONNU not in coffre:
            print("ERREUR : coffre vide : lancer d'abord « python -m vigie.sources.amorcer »", file=sys.stderr)
            return 2
        effaces = outils.effaces(base, set(coffre))
        if options.instant:
            instant = datetime.fromisoformat(options.instant)
        else:
            atteint = outils.dernier_temps_metier(kafka.lire(topics.activites, derniers=50), coffre)
            if atteint is None:
                # Des messages valides datés au hasard avanceraient l'horloge des partitions : tout le rejeu deviendrait tardif.
                print("ERREUR : aucun message valide dans le topic : lancer le rejeu d'abord, ou donner --a", file=sys.stderr)
                return 2
            instant = atteint + timedelta(minutes=1)
        fabrique = Fabrique(bases_possibles(dossier, statuts, coffre, effaces), coffre, instant)
        envois = [e for t in options.types for rang in range(options.par_type) for e in fabrique.construire(t, rang)]
        emetteur, accuses = kafka.Emetteur(), {}
        for rang, envoi in enumerate(envois):
            emetteur.envoyer(topics.activites, envoi.cle.encode(), envoi.valeur,
                             rappel=lambda erreur, message, r=rang: accuses.__setitem__(r, (message.partition(), message.offset())))
        emetteur.vider()
    except kafka.EnvoiEchoue as erreur:
        print(f"ERREUR : {erreur}", file=sys.stderr)
        return 2
    except Exception as erreur:  # noqa: BLE001 - le programme rend 2 et dit pourquoi
        traceback.print_exc()
        print(f"ERREUR : {type(erreur).__name__} : {erreur}", file=sys.stderr)
        return 2
    finally:
        base.fermer()
    envoye_le = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    lignes = [(envoye_le, e.type_anomalie, e.code_attendu, e.destin_attendu, e.id_evenement, e.cle, *accuses.get(r, ("", "")))
              for r, e in enumerate(envois)]
    outils.ajouter_csv(dossier.journaux / "anomalies_injectees.csv", COLONNES, lignes)
    print(f"{len(envois)} messages envoyés dans {topics.activites} au temps métier {outils.texte(instant)} :")
    for _, type_anomalie, code, destin, identifiant, _, partition, position in lignes:
        print(f"  {type_anomalie:24s} {code or '-':26s} {partition}:{position:<8} {identifiant:28s} {destin}")
    en_quarantaine = sum(e.destin_attendu.startswith(QUARANTAINE) for e in envois)
    print(f"attendu : {en_quarantaine} en quarantaine ; journal : {dossier.journaux / 'anomalies_injectees.csv'}")
    outils.deposer_mesures("sources_anomalies", {"sources_anomalies_nb_messages": len(envois),
                                                 "sources_anomalies_nb_quarantaine_attendus": en_quarantaine})
    return 0


if __name__ == "__main__":
    sys.exit(main())
