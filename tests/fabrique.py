"""Jeu d'essai fictif et tables Silver de référence, calculées en Python pur, sans Spark, Kafka ni PostgreSQL.

Les tests de Gold, du modèle et du flux partent de ces tables : ils ne dépendent pas du code de Silver. Les tests de Silver
comparent leur résultat à cette référence, ligne par ligne (hors colonnes techniques kafka_*, id_lot, traite_le).
Tout est inventé : aucun chiffre du rapport ne vient d'ici.
"""
from __future__ import annotations

import csv
import hashlib
import json
import sys
import tempfile
import zlib
from collections import Counter, defaultdict
from datetime import datetime
from functools import lru_cache
from pathlib import Path

RACINE = Path(__file__).resolve().parents[1]
if str(RACINE / "src") not in sys.path:
    sys.path.insert(0, str(RACINE / "src"))

from vigie import pseudo  # noqa: E402
from vigie.profil import REGLAGES  # noqa: E402
from vigie.sources.contrat import TYPE_ATTENDU, encoder, relation_poste  # noqa: E402
from vigie.sources.jeu_essai import generer  # noqa: E402
from vigie.sources.preparer import lire_activites, preparer  # noqa: E402

CLE_POSTES = bytes(range(32))           # clés des tests seulement
CLE_REGISTRE = bytes(range(32, 64))
FIN_DES_TEMPS = datetime(2200, 1, 1)
TRAITE_LE = datetime(2026, 12, 20, 12, 0, 0)
TOPIC_ACTIVITES = "activites.brutes"
NB_PARTITIONS = 3


@lru_cache
def dossier_essai() -> Path:
    """Jeu fictif généré et préparé une seule fois par processus."""
    dossier = Path(tempfile.mkdtemp(prefix="vigie_essai_"))
    conf = generer(dossier, json.loads((RACINE / "conf" / "essai.json").read_text(encoding="utf-8")))
    if not preparer(dossier / "brut", dossier / "prepare", conf)["valide"]:
        raise AssertionError("jeu d'essai refusé par la préparation")
    return dossier


def prepare() -> Path:
    return dossier_essai() / "prepare"


@lru_cache
def changements() -> tuple[dict, ...]:
    return tuple(map(json.loads, (prepare() / "changements_rh.jsonl").read_text(encoding="utf-8").splitlines()))


@lru_cache
def messages() -> tuple[dict, ...]:
    """Messages préparés, dans l'ordre du rejeu."""
    return tuple(lire_activites(prepare() / "activites"))


@lru_cache
def postes() -> dict[str, dict]:
    return {p["id_poste"]: p for p in map(json.loads, (prepare() / "postes.jsonl").read_text(encoding="utf-8").splitlines())}


def cle_employe(id_employe: str) -> bytes:
    return hashlib.sha256(b"vigie-essai|" + id_employe.encode()).digest()


@lru_cache
def coffre() -> dict[str, tuple[str, bytes]]:
    """{id_employe : (employe_pseudo, clé)} pour tous les employés de l'annuaire."""
    ids = sorted({c["valeurs"]["id_employe"] for c in changements() if c["table"] == "employes"})
    return {i: (pseudo.pseudo_employe(cle_employe(i), i), cle_employe(i)) for i in ids}


def pseudo_de(id_employe: str) -> str:
    return coffre()[id_employe][0]


def partition(employe_pseudo: str) -> int:
    """Partition arbitraire mais stable. Kafka en choisit une autre : ne jamais comparer sur cette colonne."""
    return zlib.crc32(employe_pseudo.encode()) % NB_PARTITIONS


def messages_scelles() -> list[tuple[str, bytes]]:
    """(clé Kafka, valeur chiffrée) de chaque message, comme les envoie le rejeu."""
    sortie = []
    for m in messages():
        employe_pseudo, cle = coffre()[m["id_employe"]]
        sortie.append((employe_pseudo, pseudo.sceller(encoder(m), cle, employe_pseudo)))
    return sortie


def _versions(par_cle: dict) -> list[tuple]:
    """Versions successives : une par date d'effet (la dernière écrite gagne), sans répéter un contenu identique."""
    sortie = []
    for cle in sorted(par_cle):
        par_date = {}
        for date_effet, valeurs in par_cle[cle]:
            par_date[date_effet] = valeurs
        retenues = []
        for date_effet in sorted(par_date):
            if not retenues or retenues[-1][1] != par_date[date_effet]:
                retenues.append((date_effet, par_date[date_effet]))
        for rang, (debut, valeurs) in enumerate(retenues):
            fin = retenues[rang + 1][0] if rang + 1 < len(retenues) else FIN_DES_TEMPS
            sortie.append((cle, valeurs, debut, fin))
    return sortie


@lru_cache
def silver_employes() -> tuple[dict, ...]:
    par_employe = defaultdict(list)
    for c in changements():
        if c["table"] == "employes":
            v = c["valeurs"]
            par_employe[v["id_employe"]].append(
                (datetime.fromisoformat(c["date_effet"]), (v["fonction"], v["departement"], v["unite_fonctionnelle"], v["statut"])))
    return tuple({
        "employe_pseudo": pseudo_de(employe), "fonction": fonction, "departement": departement, "unite_fonctionnelle": unite,
        "statut": statut, "valide_du": debut, "valide_au": fin, "est_courant": fin == FIN_DES_TEMPS,
    } for employe, (fonction, departement, unite, statut), debut, fin in _versions(par_employe))


@lru_cache
def silver_habilitations() -> tuple[dict, ...]:
    par_droit = defaultdict(list)
    for c in changements():
        if c["table"] == "habilitations":
            v = c["valeurs"]
            par_droit[v["id_employe"], v["type_habilitation"]].append((datetime.fromisoformat(c["date_effet"]), (v["statut"], v["motif"])))
    return tuple({
        "employe_pseudo": pseudo_de(employe), "type_habilitation": type_habilitation, "statut": statut, "motif": motif,
        "valide_du": debut, "valide_au": fin, "est_courant": fin == FIN_DES_TEMPS,
    } for (employe, type_habilitation), (statut, motif), debut, fin in _versions(par_droit))


@lru_cache
def silver_postes() -> tuple[dict, ...]:
    return tuple({
        "poste": pseudo.pseudo_poste(CLE_POSTES, p["id_poste"]), "type_poste": p["type_poste"],
        "titulaire_pseudo": pseudo_de(p["id_employe_attribue"]) if p["id_employe_attribue"] else None,
        "date_effet": datetime.fromisoformat(p["date_effet"]), "kafka_offset": rang, "traite_le": TRAITE_LE,
    } for rang, p in enumerate(sorted(postes().values(), key=lambda p: p["id_poste"])))


def empreinte(journal, type_evenement, horodatage: datetime, employe_pseudo, poste, extension, type_reel, nb_mots) -> str:
    """Comme concat_ws('|', ...) de Spark : les valeurs nulles sont sautées."""
    parties = (journal, type_evenement, horodatage.strftime("%Y%m%d%H%M%S"), employe_pseudo, poste, extension, type_reel, nb_mots)
    return hashlib.sha256("|".join(str(p) for p in parties if p is not None).encode()).hexdigest()


@lru_cache
def silver_activites(reglage: str = "v1") -> tuple[dict, ...]:
    """Ce que Silver doit produire pour le jeu d'essai, qui ne contient aucun message défectueux."""
    heures = REGLAGES[reglage]
    versions = defaultdict(list)
    for v in silver_employes():
        versions[v["employe_pseudo"]].append((v["valide_du"], v["valide_au"]))
    debut_postes = min(datetime.fromisoformat(p["date_effet"]) for p in postes().values())
    rangs, lignes = Counter(), []
    for m in messages():
        employe_pseudo = pseudo_de(m["id_employe"])
        horodatage = datetime.fromisoformat(m["horodatage"])
        part = partition(employe_pseudo)
        relation = relation_poste(m["id_employe"], postes().get(m["id_poste"]), m["horodatage"])
        fichier = m["fichier"] or {}
        poste = pseudo.pseudo_poste(CLE_POSTES, m["id_poste"])
        avertissements = sorted(code for code, vrai in (
            ("employe_hors_historique", not any(du <= horodatage < au for du, au in versions[employe_pseudo])),
            ("extension_inconnue", m["type_evenement"] == "copie_fichier" and fichier.get("extension") not in TYPE_ATTENDU),
            ("poste_inconnu", relation == "inconnu" and horodatage >= debut_postes),
        ) if vrai)
        jour_semaine = horodatage.isoweekday()
        lignes.append({
            "id_evenement": m["id_evenement"], "journal": m["journal"], "type_evenement": m["type_evenement"],
            "horodatage": horodatage, "mois": m["horodatage"][:7], "jour": horodatage.date(), "heure": horodatage.hour,
            "jour_semaine": jour_semaine,
            "hors_horaires": jour_semaine > 5 or horodatage.hour < heures["debut"] or horodatage.hour >= heures["fin"],
            "employe_pseudo": employe_pseudo, "poste": poste, "relation_poste": relation,
            "extension": fichier.get("extension"), "type_reel": fichier.get("type_reel"),
            "extension_coherente": fichier.get("extension_coherente"), "nb_mots": fichier.get("nb_mots"),
            "origine": m["origine"], "avertissements": avertissements, "retard_s": 0,
            "empreinte": empreinte(m["journal"], m["type_evenement"], horodatage, employe_pseudo, poste, fichier.get("extension"),
                                   fichier.get("type_reel"), fichier.get("nb_mots")),
            "kafka_partition": part, "kafka_offset": rangs[part], "kafka_horodatage": TRAITE_LE, "id_lot": 0, "traite_le": TRAITE_LE,
        })
        rangs[part] += 1
    return tuple(lignes)


@lru_cache
def silver_etiquettes() -> tuple[dict, ...]:
    with open(prepare() / "etiquettes.csv", encoding="utf-8", newline="") as flux:
        return tuple({
            "id_evenement": e["id_evenement"], "id_incident": e["id_incident"], "scenario": int(e["scenario"]),
            "horodatage": datetime.fromisoformat(e["horodatage"]), "employe_pseudo": pseudo_de(e["id_employe_compte"]),
            "personne_pseudo": pseudo_de(e["id_employe_malveillant"]), "date_connue": datetime.fromisoformat(e["date_connue"]),
        } for e in csv.DictReader(flux))


SILVER = {
    "activites": silver_activites, "employes": silver_employes, "habilitations": silver_habilitations,
    "postes": silver_postes, "etiquettes": silver_etiquettes,
}
