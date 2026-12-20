"""Prépare les données une seule fois, hors ligne : journaux bruts -> fichiers mensuels triés, prêts pour Kafka.

    python -m vigie.sources.preparer --brut donnees/cert/brut --sortie donnees/cert/prepare --conf conf/cert.json

Le rejeu se contente ensuite d'envoyer ces fichiers : toutes les vérifications ont lieu avant le premier message. Un
contrôle sans donnée est un échec, jamais un succès.
"""
from __future__ import annotations

import argparse
import csv
import gzip
import hashlib
import json
import sys
import tempfile
from collections import Counter, defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path

from vigie.corrige import Enquete, EvenementMalveillant, lire_enquetes, lire_evenements
from vigie.profil import RANG
from vigie.sources import annuaire, contrat

COLONNES = {
    "logon": ["id", "date", "user", "pc", "activity"],
    "device": ["id", "date", "user", "pc", "activity"],
    "file": ["id", "date", "user", "pc", "filename", "content"],
}
TYPE_PAR_RANG = {str(rang): type_evenement for type_evenement, rang in RANG.items()}
TAILLE_MAX_MESSAGE = 400  # octets : au-delà, un contenu de fichier serait sans doute passé
JOURS_MODELES = 28        # journées réelles réutilisées par le générateur
JOURS_SANS_NUIT = 90      # une cible de démonstration n'a pas travaillé la nuit pendant cette durée


def lire_journal(brut: Path, table: str) -> Iterator[list[str]]:
    with open(brut / f"{table}.csv", encoding="utf-8", newline="") as flux:
        lecteur = csv.reader(flux)
        entete = next(lecteur, None)
        if entete != COLONNES[table]:
            raise ValueError(f"{table}.csv : colonnes inattendues {entete}")
        yield from lecteur


def ranger_par_mois(brut: Path, dossier: Path) -> dict[str, int]:
    """Convertit chaque ligne et la range dans le fichier de son mois. Rien ne suppose que les journaux sont triés.

    Chaque ligne commence par la clé de tri : trier le texte revient à trier les messages.
    """
    fichiers, nombres = {}, Counter()
    try:
        for table in COLONNES:
            for ligne in lire_journal(brut, table):
                m = contrat.vers_message(table, ligne)
                mois = m["horodatage"][:7]
                if mois not in fichiers:
                    fichiers[mois] = open(dossier / mois, "w", encoding="utf-8", newline="\n")
                cle = (m["horodatage"], m["id_employe"], str(RANG[m["type_evenement"]]), m["id_evenement"], m["id_poste"])
                fichiers[mois].write("\t".join((*cle, contrat.encoder(m).decode())) + "\n")
                nombres[table] += 1
    finally:
        for fichier in fichiers.values():
            fichier.close()
    return dict(nombres)


@contextmanager
def ouvrir_gzip(chemin: Path):
    """Sans date ni nom dans l'en-tête : la même préparation donne le même fichier, donc la même empreinte."""
    with open(chemin, "wb") as fichier, gzip.GzipFile(filename="", mode="wb", compresslevel=3, fileobj=fichier, mtime=0) as archive:
        yield archive


@dataclass
class Resume:
    """Tout ce qu'une seule lecture des messages triés permet d'apprendre."""
    par_mois: dict = field(default_factory=dict)
    usages_usb: dict = field(default_factory=lambda: defaultdict(set))
    connexions_observation: list = field(default_factory=list)
    derniere_activite: dict = field(default_factory=dict)
    derniere_nuit: dict = field(default_factory=dict)
    identifiants: set = field(default_factory=set)
    nombre: int = 0
    invalides: int = 0
    taille_max: int = 0
    premier: str = ""
    dernier: str = ""
    etiquettes_retrouvees: int = 0


def ecrire_activites(dossier: Path, sortie: Path, etiquettes: dict[str, tuple]) -> Resume:
    """Écrit un fichier trié par mois et résume son contenu. `etiquettes` : {id : (horodatage, compte, poste)}."""
    sortie.mkdir(parents=True, exist_ok=True)
    r, employes_usb = Resume(), None
    for chemin in sorted(dossier.iterdir()):
        mois, types = chemin.name, Counter()
        observation = not r.par_mois  # le premier mois sert à observer qui travaille où
        employes_usb = r.usages_usb[mois]
        with open(chemin, encoding="utf-8", newline="\n") as flux:
            lignes = sorted(flux)
        with ouvrir_gzip(sortie / f"activites_{mois}.jsonl.gz") as archive:
            for ligne in lignes:
                horodatage, employe, rang, identifiant, poste, message = ligne.split("\t", 5)
                octets, type_evenement = message.encode(), TYPE_PAR_RANG[rang]
                archive.write(octets)
                types[type_evenement] += 1
                r.identifiants.add(identifiant)
                r.taille_max = max(r.taille_max, len(octets) - 1)
                r.derniere_activite[employe] = horodatage
                if not (contrat.FORMAT_EMPLOYE.fullmatch(employe) and contrat.FORMAT_POSTE.fullmatch(poste)
                        and contrat.FORMAT_EVENEMENT.fullmatch(identifiant)):
                    r.invalides += 1
                if type_evenement == "branchement_usb":
                    employes_usb.add(employe)
                elif type_evenement == "connexion":
                    if not "07" <= horodatage[11:13] < "20":
                        r.derniere_nuit[employe] = horodatage
                    if observation:
                        r.connexions_observation.append((horodatage[:10], employe, poste))
                if identifiant in etiquettes:
                    r.etiquettes_retrouvees += etiquettes[identifiant] == (horodatage, employe, poste)
        r.par_mois[mois] = dict(types)
        r.nombre += len(lignes)
        r.premier = r.premier or lignes[0][:19]
        r.dernier = lignes[-1][:19]
    return r


def lire_activites(dossier: Path, debut: str = "", fin: str = "9") -> Iterator[dict]:
    """Messages préparés, dans l'ordre, dont l'horodatage est dans [debut ; fin[."""
    for chemin in sorted(dossier.glob("activites_*.jsonl.gz")):
        mois = chemin.name[len("activites_"):len("activites_") + 7]
        if mois < debut[:7] or mois > fin[:7]:
            continue
        with gzip.open(chemin, "rt", encoding="utf-8") as flux:
            for ligne in flux:
                message = json.loads(ligne)
                if debut <= message["horodatage"] < fin:
                    yield message


def ecrire_jsonl(chemin: Path, objets) -> int:
    nombre = 0
    with open(chemin, "w", encoding="utf-8", newline="\n") as flux:
        for objet in objets:
            flux.write(json.dumps(objet, ensure_ascii=False, separators=(",", ":")) + "\n")
            nombre += 1
    return nombre


def ecrire_csv(chemin: Path, colonnes: tuple[str, ...], lignes) -> None:
    with open(chemin, "w", encoding="utf-8", newline="") as flux:
        ecrivain = csv.writer(flux, lineterminator="\n")
        ecrivain.writerow(colonnes)
        ecrivain.writerows(lignes)


def ecrire_corrige(sortie: Path, enquetes: list[Enquete], evenements: list[EvenementMalveillant], delai_enquete: int) -> None:
    """Le corrigé devient deux tables séparées du flux. `date_connue` simule la fin de l'enquête."""
    numeros = {e.coupable: f"INC-{i:03d}" for i, e in enumerate(sorted(enquetes, key=lambda e: (e.debut, e.coupable)), 1)}
    connue = {e.coupable: datetime.combine(e.fin.date() + timedelta(days=delai_enquete), datetime.min.time()) for e in enquetes}
    nombres = Counter((e.coupable, e.source) for e in evenements)
    ecrire_csv(
        sortie / "incidents.csv",
        ("id_incident", "scenario", "id_employe_malveillant", "debut", "fin", "date_connue", "nb_connexions", "nb_usb", "nb_fichiers"),
        sorted((numeros[e.coupable], e.scenario, e.coupable, e.debut.isoformat(), e.fin.isoformat(), connue[e.coupable].isoformat(),
                *(nombres[e.coupable, source] for source in COLONNES)) for e in enquetes))
    ecrire_csv(
        sortie / "etiquettes.csv",
        ("id_evenement", "id_incident", "scenario", "horodatage", "id_employe_compte", "id_employe_malveillant", "date_connue"),
        sorted((contrat.id_evenement(e.source, e.id_source), numeros[e.coupable], e.scenario, e.instant.isoformat(), e.compte, e.coupable,
                connue[e.coupable].isoformat()) for e in evenements))


def ecrire_modeles(sortie: Path, dernier: str, presents: set, interdits: set) -> int:
    """Vraies journées que le générateur réutilise : employés encore présents, sans aucun événement du corrigé."""
    fin = date.fromisoformat(dernier[:10])  # la dernière journée est incomplète : elle est exclue
    debut = fin - timedelta(days=JOURS_MODELES)
    nombre = 0
    with ouvrir_gzip(sortie / "journees_modeles.jsonl.gz") as archive:
        for message in lire_activites(sortie / "activites", debut.isoformat(), fin.isoformat()):
            if message["id_employe"] in presents and message["id_evenement"] not in interdits:
                archive.write(contrat.encoder(message) + b"\n")
                nombre += 1
    return nombre


def choisir_cibles(postes: list[dict], presents: set, r: Resume) -> list[tuple[str, str]]:
    """Employés pour la démonstration : encore présents, jamais de clé USB, aucune connexion de nuit récente."""
    limite = (datetime.fromisoformat(r.dernier) - timedelta(days=JOURS_SANS_NUIT)).isoformat()
    ont_branche = set().union(*r.usages_usb.values())
    return [(p["id_employe_attribue"], p["id_poste"]) for p in postes
            if p["id_employe_attribue"] in presents - ont_branche and r.derniere_nuit.get(p["id_employe_attribue"], "") < limite]


def empreinte(chemin: Path) -> str:
    with open(chemin, "rb") as flux:
        return hashlib.file_digest(flux, "sha256").hexdigest()


def preparer(brut: Path, sortie: Path, conf: dict) -> dict:
    """Produit tous les fichiers de `sortie` et rend le manifeste, écrit en dernier."""
    attendu, controles = conf["attendu"], []

    def controler(code: str, nom: str, obtenu, voulu, reussi: bool | None = None, bloquant: bool = True, detail=None) -> None:
        controles.append({"code": code, "controle": nom, "attendu": voulu, "obtenu": obtenu,
                          "reussi": obtenu == voulu if reussi is None else reussi, "bloquant": bloquant, "detail": detail})

    sortie.mkdir(parents=True, exist_ok=True)
    (sortie / "manifeste.json").unlink(missing_ok=True)  # une préparation interrompue ne doit pas sembler valide
    enquetes = lire_enquetes(brut / "answers", conf["version_corrige"])
    evenements = list(lire_evenements(brut / "answers", enquetes, version=conf["version_corrige"]))
    etiquettes = {contrat.id_evenement(e.source, e.id_source): (e.instant.isoformat(), e.compte, e.poste) for e in evenements}
    with tempfile.TemporaryDirectory(dir=sortie, prefix="tri_") as temporaire:
        lignes = ranger_par_mois(brut, Path(temporaire))
        r = ecrire_activites(Path(temporaire), sortie / "activites", etiquettes)

    annuaires = annuaire.lire_annuaires(brut / "LDAP")
    changements, mouvements = annuaire.construire_changements(annuaires, r.usages_usb)
    initiaux, presents = set(next(iter(annuaires.values()))), set(list(annuaires.values())[-1])
    departs = {c["valeurs"]["id_employe"]: c["valeurs"] for c in changements if c["table"] == "employes" and c["valeurs"]["statut"] == "parti"}

    mois_observation = next(iter(r.par_mois))
    fin_observation = annuaire.premier_du_mois(contrat.mois_suivant(mois_observation))
    postes, conflits = contrat.construire_postes(r.connexions_observation)
    for poste in postes:
        poste.update(date_effet=fin_observation, observe_du=r.premier[:10], observe_au=r.connexions_observation[-1][0])

    ecrire_jsonl(sortie / "changements_rh.jsonl", changements)
    ecrire_jsonl(sortie / "postes.jsonl", postes)
    ecrire_corrige(sortie, enquetes, evenements, conf["delai_enquete_jours"])
    nb_modeles = ecrire_modeles(sortie, r.dernier, presents, set(etiquettes))
    cibles = choisir_cibles(postes, presents, r)
    ecrire_csv(sortie / "cibles_demo.csv", ("id_employe", "id_poste"), cibles)

    attribues = sum(p["type_poste"] == "attribue" for p in postes)
    actifs_apres = [e for e, v in departs.items() if r.derniere_activite.get(e, "") >= v["date_effet"]]
    bon_mois = sum(r.derniere_activite.get(e, "")[:7] == v["mois_depart"] for e, v in departs.items())
    controler("P2", "lignes lues par journal", lignes, attendu["lignes"])
    controler("P3", "identifiants uniques", len(r.identifiants), r.nombre, len(r.identifiants) == r.nombre > 0)
    controler("P4", "période", [r.premier, r.dernier], attendu["periode"], attendu["periode"][0] <= r.premier <= r.dernier <= attendu["periode"][1])
    controler("P5", "formats invalides", r.invalides, 0)
    controler("P6", "employés des journaux présents dans le premier annuaire", len(r.derniere_activite.keys() & initiaux), attendu["employes"],
              r.derniere_activite.keys() <= initiaux and len(initiaux) == attendu["employes"])
    controler("P7", "annuaires, départs, arrivées, modifications",
              [len(annuaires), mouvements["departs"], mouvements["arrivees"], mouvements["modifications"]], attendu["annuaire"])
    # Un compte utilisé après la date de départ n'empêche pas d'avancer : c'est ce que la règle « compte_parti » doit signaler.
    malveillants = {e.coupable for e in enquetes}
    retards = [(datetime.fromisoformat(r.derniere_activite[e]) - datetime.fromisoformat(departs[e]["date_effet"])).days
               for e in actifs_apres]
    controler("P8", "employés actifs après la date d'effet de leur départ", len(actifs_apres), 0, bloquant=False, detail={
        "retard_max_jours": max(retards, default=0), "parmi_les_malveillants": len(malveillants & set(actifs_apres)),
        "mois_de_depart": sorted(departs[e]["mois_depart"] for e in actifs_apres)})
    controler("P9", "départs dont la dernière activité tombe dans le mois du départ", bon_mois, len(departs), bloquant=False)
    controler("P10", "postes attribués, conflits, postes partagés", [attribues, conflits, len(postes) - attribues], attendu["postes"],
              conflits <= attendu["postes"][1], bloquant=True)
    controler("P11", "étiquettes retrouvées avec la même date, le même compte et le même poste ; incidents",
              [r.etiquettes_retrouvees, len(enquetes)], attendu["corrige"])
    controler("P13", "taille du plus grand message, en octets", r.taille_max, TAILLE_MAX_MESSAGE, 0 < r.taille_max <= TAILLE_MAX_MESSAGE)
    controler("P14", "journées modèles et cibles de démonstration disponibles", [nb_modeles, len(cibles)], "plus de 0",
              nb_modeles > 0 and len(cibles) > 0)

    dernier_jour = datetime.combine(date.fromisoformat(r.dernier[:10]), datetime.min.time())
    manifeste = {
        "valide": all(c["reussi"] for c in controles if c["bloquant"]),
        "graine": contrat.GRAINE, "delai_enquete_jours": conf["delai_enquete_jours"],
        "reperes": {
            "debut_donnees": annuaire.premier_du_mois(mois_observation), "fin_observation": fin_observation,
            "dernier_evenement": r.dernier, "debut_simulation": (dernier_jour + timedelta(days=1)).isoformat(),
        },
        "messages": r.nombre, "par_mois": r.par_mois, "mouvements_rh": mouvements, "changements_rh": len(changements),
        "controles": controles,
        "fichiers": {str(f.relative_to(sortie).as_posix()): empreinte(f) for f in sorted(sortie.rglob("*")) if f.is_file()},
    }
    (sortie / "manifeste.json").write_text(json.dumps(manifeste, ensure_ascii=False, indent=2), encoding="utf-8")
    return manifeste


def afficher(manifeste: dict) -> None:
    for c in manifeste["controles"]:
        etat = "OK   " if c["reussi"] else ("ÉCHEC" if c["bloquant"] else "À VOIR")
        print(f"{etat} {c['code']:4s} {c['controle']} : {c['obtenu']} (attendu : {c['attendu']})")
    print(f"{manifeste['messages']} messages, {manifeste['changements_rh']} changements RH, préparation "
          + ("valide" if manifeste["valide"] else "REFUSÉE"))


if __name__ == "__main__":
    analyseur = argparse.ArgumentParser(description="Prépare les journaux CERT pour le rejeu")
    analyseur.add_argument("--brut", type=Path, required=True)
    analyseur.add_argument("--sortie", type=Path, required=True)
    analyseur.add_argument("--conf", type=Path, required=True)
    options = analyseur.parse_args()
    resultat = preparer(options.brut, options.sortie, json.loads(options.conf.read_text(encoding="utf-8")))
    afficher(resultat)
    sys.exit(0 if resultat["valide"] else 1)
