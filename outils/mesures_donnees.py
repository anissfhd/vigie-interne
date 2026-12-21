"""Mesures du chapitre « Données » du rapport, relevées sur la préparation réelle (preuves/mesures/donnees.json).

    python outils/mesures_donnees.py --jeu cert [--brut donnees/cert/brut] [--prepare donnees/cert/prepare]

Lit le manifeste de la préparation (contrôles P2 à P11), le premier annuaire, le corrigé (insiders.csv et les fichiers de
détail des trois scénarios) et les activités préparées jusqu'à la fin de la validation. N'écrit que des totaux et des
parts : aucun identifiant, aucune valeur d'un événement.
"""
from __future__ import annotations

import argparse
import csv
import gzip
import json
import statistics
import sys
from collections import Counter, defaultdict
from datetime import date, datetime
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(RACINE / "src"))

from vigie import config  # noqa: E402
from vigie.sources import contrat  # noqa: E402

MOIS = ("janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août", "septembre", "octobre", "novembre",
        "décembre")
JOURNAUX_CORRIGE = {"logon": "connexions", "device": "usb", "file": "fichiers", "http": "http", "email": "email"}
JOURNAL_DU_PREFIXE = {prefixe: contrat.JOURNAL[table] for table, prefixe in contrat.PREFIXE.items()}


def en_francais(jour: date) -> str:
    return f"{jour.day} {MOIS[jour.month - 1]} {jour.year}"


def part(numerateur: float, denominateur: float, decimales: int) -> dict:
    return {"valeur": round(numerateur / denominateur, 8) if denominateur else 0.0, "pourcent": True, "decimales": decimales}


def controle(manifeste: dict, code: str) -> dict:
    return next(c for c in manifeste["controles"] if c["code"] == code)


def premier_annuaire(brut: Path) -> list[dict]:
    fichiers = sorted((brut / "LDAP").glob("*.csv"))
    with fichiers[0].open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def mesures_corrige(brut: Path, version: str) -> dict:
    """Lignes des fichiers de détail du corrigé, par journal, et personnes par scénario (insiders.csv)."""
    reponses = brut / "answers"
    lignes = Counter()
    for chemin in sorted(reponses.glob(f"r{version}-*/*.csv")):
        with chemin.open(encoding="utf-8", errors="replace") as f:
            for ligne in f:
                if ligne.strip():
                    lignes[ligne.split(",", 1)[0].strip()] += 1
    personnes, debuts = Counter(), {}
    with (reponses / "insiders.csv").open(encoding="utf-8", newline="") as f:
        for ligne in csv.DictReader(f):
            if str(ligne["dataset"]).strip() == version:
                personnes[int(ligne["scenario"])] += 1
                debuts[ligne["user"].strip()] = datetime.strptime(ligne["start"].strip(), "%m/%d/%Y %H:%M:%S")
    total = sum(lignes.values())
    ecartes = lignes["http"] + lignes["email"]
    m = {"donnees_corrige_total": total, "donnees_corrige_ecartes": ecartes,
         "donnees_corrige_part_ecartes": part(ecartes, total, 0)}
    for journal, nom in JOURNAUX_CORRIGE.items():
        m[f"donnees_corrige_{nom}"] = lignes[journal]
    for scenario in (1, 2, 3):
        m[f"donnees_s{scenario}_personnes"] = personnes[scenario]
    return m, debuts


def mesures_etiquettes(prepare: Path, debuts: dict[str, datetime]) -> dict:
    """Événements étiquetés par scénario et journal, usurpations du scénario 3, délais du scénario 2."""
    par_scenario, usurpations, victimes, comptes = Counter(), 0, set(), set()
    premiers: dict[tuple[int, str], datetime] = {}
    premier_positif = None
    with (prepare / "etiquettes.csv").open(encoding="utf-8", newline="") as f:
        for ligne in csv.DictReader(f):
            scenario = int(ligne["scenario"])
            journal = JOURNAL_DU_PREFIXE[ligne["id_evenement"].split("-", 1)[0]]
            par_scenario[scenario, journal] += 1
            instant = datetime.fromisoformat(ligne["horodatage"])
            premier_positif = min(premier_positif or instant, instant)
            comptes.add(ligne["id_employe_compte"])
            if ligne["id_employe_compte"] != ligne["id_employe_malveillant"]:
                usurpations += 1
                victimes.add(ligne["id_employe_compte"])
            cle = (scenario, ligne["id_employe_malveillant"])
            premiers[cle] = min(premiers.get(cle, instant), instant)
    m = {"donnees_comptes_positifs": len(comptes), "donnees_s3_usurpations": usurpations,
         "donnees_s3_comptes_victimes": len(victimes)}
    if premier_positif:
        m["donnees_premier_positif"] = en_francais(premier_positif.date())
    for scenario, journal in (("1", "connexions"), ("1", "usb"), ("2", "usb"), ("3", "connexions"), ("3", "usb"),
                              ("3", "fichiers")):
        m[f"donnees_s{scenario}_{journal}"] = par_scenario[int(scenario), journal]
    delais = sorted((premier - debuts[coupable]).days for (scenario, coupable), premier in premiers.items()
                    if scenario == 2 and coupable in debuts)
    if delais:
        m |= {"donnees_s2_delai_min_jours": delais[0], "donnees_s2_delai_max_jours": delais[-1],
              "donnees_s2_delai_median_jours": round(statistics.median(delais))}
    return m


def mesures_horaires(prepare: Path, conf: dict) -> dict:
    """Part des événements hors des heures ouvrées (v1 : 8 h-18 h, v2 : 7 h-20 h) ou le week-end, jusqu'à la fin de la
    validation : la période de test n'est pas ouverte."""
    fin = conf["periodes"]["validation"][1]
    heures = {"v1": (8, 18), "v2": (7, 20)}
    hors, total = Counter(), 0
    for chemin in sorted((prepare / "activites").glob("activites_*.jsonl.gz")):
        with gzip.open(chemin, "rt", encoding="utf-8") as f:
            for ligne in f:
                horodatage = json.loads(ligne)["horodatage"]
                if horodatage >= fin:
                    continue
                instant = datetime.fromisoformat(horodatage)
                total += 1
                for nom, (debut, fin_h) in heures.items():
                    hors[nom] += instant.weekday() >= 5 or not debut <= instant.hour < fin_h
    return {"donnees_part_hors_horaires_v1": part(hors["v1"], total, 1),
            "donnees_part_hors_horaires_v2": part(hors["v2"], total, 2)}


def main(argv=None) -> int:
    parametres = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parametres.add_argument("--jeu", required=True, choices=("cert", "essai"))
    parametres.add_argument("--brut", type=Path)
    parametres.add_argument("--prepare", type=Path)
    parametres.add_argument("--archive", type=Path, help="fichier JSON des tailles relevées dans l'archive (facultatif)")
    options = parametres.parse_args(argv)
    brut = options.brut or RACINE / "donnees" / options.jeu / "brut"
    prepare = options.prepare or RACINE / "donnees" / options.jeu / "prepare"
    conf = json.loads((RACINE / "conf" / f"{options.jeu}.json").read_text(encoding="utf-8"))
    manifeste = json.loads((prepare / "manifeste.json").read_text(encoding="utf-8"))

    p2, p4, p7, p10, p11 = (controle(manifeste, c)["obtenu"] for c in ("P2", "P4", "P7", "P10", "P11"))
    annuaire = premier_annuaire(brut)
    fonctions = Counter(ligne["role"] for ligne in annuaire)
    m = {
        "donnees_nb_messages": manifeste["messages"],
        "donnees_premier_jour": en_francais(date.fromisoformat(p4[0][:10])),
        "donnees_dernier_jour": en_francais(date.fromisoformat(p4[1][:10])),
        "donnees_nb_employes": len(annuaire),
        "donnees_nb_annuaires": p7[0], "donnees_nb_departs": p7[1], "donnees_nb_arrivees": p7[2],
        "donnees_nb_modifications": p7[3],
        "donnees_nb_comptes_apres_depart": controle(manifeste, "P8")["obtenu"],
        "donnees_nb_administrateurs": fonctions.get("ITAdmin", 0),
        "donnees_nb_fonctions": len(fonctions),
        "donnees_fonctions_un_titulaire": sum(1 for n in fonctions.values() if n == 1),
        "donnees_nb_postes_attribues": p10[0], "donnees_nb_conflits_postes": p10[1], "donnees_nb_postes_partages": p10[2],
        "donnees_nb_etiquettes": p11[0], "donnees_nb_incidents": p11[1],
    }
    lignes = p2 if isinstance(p2, dict) else {}
    for table, journal in (("logon", "connexions"), ("device", "usb"), ("file", "fichiers")):
        if table in lignes:
            m[f"donnees_nb_{journal}"] = lignes[table]
    m["donnees_part_positifs"] = part(m["donnees_nb_etiquettes"], m["donnees_nb_messages"], 3)
    m["donnees_part_malveillants_departs"] = part(m["donnees_nb_incidents"], m["donnees_nb_departs"], 0)
    corrige, debuts = mesures_corrige(brut, conf["version_corrige"])
    m |= corrige
    m |= mesures_etiquettes(prepare, debuts)
    m |= mesures_horaires(prepare, conf)
    if options.archive and options.archive.exists():
        m |= json.loads(options.archive.read_text(encoding="utf-8"))
    if options.jeu != "cert":  # le jeu fictif ne doit jamais remplir un chiffre du rapport
        m = {cle.replace("donnees_", "essai_donnees_", 1): valeur for cle, valeur in m.items()}
    nom = "donnees" if options.jeu == "cert" else "essai_donnees"
    config.ecrire_mesures(nom, m)
    print(f"{len(m)} mesures écrites dans preuves/mesures/{nom}.json")
    return 0


if __name__ == "__main__":
    sys.exit(main())
