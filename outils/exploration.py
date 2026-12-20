"""Premier regard sur les vraies données, sans Spark : hypothèses des variables, volume des règles et faisabilité.

    python outils/exploration.py --prepare donnees/cert/prepare --conf conf/cert.json --sortie exploration.json

La période de test n'est jamais ouverte : seuls les événements antérieurs à la fin de la validation sont lus.
Le résultat ne contient que des totaux.
"""
import argparse
import bisect
import csv
import json
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
from vigie import mesures  # noqa: E402
from vigie.profil import REGLAGES, VARIABLES, avancer  # noqa: E402
from vigie.regles import motifs  # noqa: E402
from vigie.sources.contrat import relation_poste  # noqa: E402
from vigie.sources.preparer import lire_activites  # noqa: E402


def lire_jsonl(chemin):
    return [json.loads(ligne) for ligne in chemin.read_text(encoding="utf-8").splitlines()]


class Historique:
    """Valeur en vigueur à une date : la dernière dont la date d'effet est passée."""

    def __init__(self):
        self.dates, self.valeurs = defaultdict(list), defaultdict(list)

    def ajouter(self, cle, date, valeur):
        self.dates[cle].append(date)
        self.valeurs[cle].append(valeur)

    def a_la_date(self, cle, date, defaut=None):
        rang = bisect.bisect_right(self.dates[cle], date)
        return self.valeurs[cle][rang - 1] if rang else defaut


def charger(prepare: Path, fin: str):
    postes = {p["id_poste"]: p for p in lire_jsonl(prepare / "postes.jsonl")}
    employes, droits = Historique(), Historique()
    for c in lire_jsonl(prepare / "changements_rh.jsonl"):
        v = c["valeurs"]
        if c["table"] == "employes":
            employes.ajouter(v["id_employe"], c["date_effet"], (v["statut"], v["fonction"] == "ITAdmin"))
        elif v["type_habilitation"] == "usb":
            droits.ajouter(v["id_employe"], c["date_effet"], v["statut"] == "active")
    with open(prepare / "etiquettes.csv", encoding="utf-8", newline="") as flux:
        corrige = {e["id_evenement"]: e for e in csv.DictReader(flux)}
    n = sum(1 for _ in lire_activites(prepare / "activites", fin=fin))
    x = np.zeros((n, len(VARIABLES)), dtype=np.float32)
    ts, jours_historique = np.zeros(n, dtype=np.int64), np.zeros(n, dtype=np.int16)
    comptes, personnes, scenarios, regles = [], np.full(n, "", dtype=object), np.zeros(n, dtype=np.int8), []
    profils, hors_horaires = {}, {"v1": Counter(), "v2": Counter()}
    debut, contexte_par_defaut = time.perf_counter(), ("actif", False)
    for i, m in enumerate(lire_activites(prepare / "activites", fin=fin)):
        employe, date = m["id_employe"], m["horodatage"]
        statut, admin = employes.a_la_date(employe, date, contexte_par_defaut)
        poste = postes.get(m["id_poste"])
        ts[i] = int(datetime.fromisoformat(date).replace(tzinfo=timezone.utc).timestamp())
        evenement = {"id_evenement": m["id_evenement"], "ts": int(ts[i]), "type_evenement": m["type_evenement"], "poste": m["id_poste"],
                     "relation_poste": relation_poste(employe, poste, date), "extension": (m["fichier"] or {}).get("extension"), "est_admin": admin}
        profils[employe], v = avancer(profils.get(employe), evenement)
        x[i] = [v[nom] for nom in VARIABLES]
        jours_historique[i] = v["jours_historique"]
        autorise = date < "2010-03-01" or droits.a_la_date(employe, date, False)
        regles.append(tuple(motifs(evenement, v, {"statut_employe": statut, "usb_autorise": autorise}, 0.0, 1.0)))
        heure, weekend = int(date[11:13]), (ts[i] // 86400 + 3) % 7 >= 5
        for nom, r in REGLAGES.items():
            hors_horaires[nom][bool(weekend or not r["debut"] <= heure < r["fin"])] += 1
        comptes.append(employe)
        if m["id_evenement"] in corrige:
            personnes[i], scenarios[i] = corrige[m["id_evenement"]]["id_employe_malveillant"], int(corrige[m["id_evenement"]]["scenario"])
    duree = time.perf_counter() - debut
    tailles = [len(json.dumps(p, separators=(",", ":"))) for p in profils.values()]
    infos = {
        "evenements": n, "microsecondes_par_evenement": duree / n * 1e6,
        "profil_octets_moyen": float(np.mean(tailles)), "profil_octets_max": max(tailles),
        "part_hors_horaires": {nom: c[True] / n for nom, c in hors_horaires.items()},
    }
    return x, ts.astype("datetime64[s]"), np.array(comptes), personnes, scenarios, jours_historique, regles, infos


def explorer(prepare: Path, conf: dict) -> dict:
    periodes = {nom: tuple(np.datetime64(d, "s") for d in bornes) for nom, bornes in conf["periodes"].items()}
    x, instants, comptes, personnes, scenarios, jours_historique, regles, infos = charger(prepare, conf["periodes"]["validation"][1])
    positif = scenarios > 0
    dans = {nom: (instants >= a) & (instants < b) for nom, (a, b) in periodes.items() if nom in ("chauffe", "apprentissage", "validation")}
    infos["periodes"] = {nom: {"evenements": int(m.sum()), "positifs": int((m & positif).sum()),
                               "personnes": len(set(personnes[m & positif])), "comptes": len(set(comptes[m]))} for nom, m in dans.items()}

    ouvres = mesures.jours_ouvres(periodes["validation"][0], periodes["validation"][1] - np.timedelta64(1, "D"))
    infos["regles_validation"], regles = {}, np.array(regles, dtype=object)
    for motif in ("compte_parti", "usb_sans_habilitation", "poste_autrui_hors_horaires"):
        porte = np.array([motif in r for r in regles])
        ici = porte & dans["validation"]
        journees = len(set(zip(comptes[ici], instants[ici].astype("datetime64[D]").astype(int))))
        infos["regles_validation"][motif] = {
            "evenements": int(ici.sum()), "journees_par_jour_ouvre": journees / ouvres, "positifs": int((ici & positif).sum()),
            "personnes": len(set(personnes[ici & positif]))}

    # Zone grise : les autres événements d'un malveillant pendant son épisode ont une étiquette douteuse.
    gris = np.zeros(len(positif), dtype=bool)
    for personne in set(personnes[positif]):
        siens = instants[positif & (personnes == personne)]
        gris |= (comptes == personne) & (instants >= siens.min()) & (instants <= siens.max()) & ~positif
    apprentissage, validation = dans["apprentissage"] & ~gris, dans["validation"]
    infos["zone_grise_apprentissage"] = int((gris & dans["apprentissage"]).sum())

    colonnes = {nom: i for i, nom in enumerate(VARIABLES)}
    regle = x[:, colonnes["est_usb"]] * np.maximum(
        x[:, colonnes["usb_inhabituel_hors_horaires"]], np.minimum(1, np.maximum(0, x[:, colonnes["exces_usb"]]) / 5))
    candidats = {"regle_simple": (regle[validation], 0.0), **modeles(x[apprentissage], positif[apprentissage], x[validation])}
    infos["modeles_validation"] = {}
    for nom, (scores, secondes) in candidats.items():
        journees = mesures.par_journee(comptes[validation], instants[validation], scores, positif[validation])
        seuil = mesures.seuil_budget(journees.scores, ouvres, 5)
        b = mesures.bilan(comptes[validation], instants[validation], scores, positif[validation], personnes[validation], scenarios[validation], seuil, ouvres)
        b["rappel_top5_par_jour"], b["secondes"] = mesures.rappel_par_classement(journees, 5), round(secondes, 1)
        infos["modeles_validation"][nom] = b
        print(f"{nom:22s} AUC-PR événement {b['aucpr_evenement']:.3f}, journée {b['aucpr_journee']:.3f}, "
              f"personnes {b['personnes_detectees']}/{b['personnes']}, précision {b['precision_journee']}, {secondes:.0f} s", flush=True)
    return infos


def modeles(x, y, xv) -> dict:
    """Trois familles proches de celles de Spark ML. Aucun réglage fin : on cherche un ordre de grandeur."""
    from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    sorties = {}
    for nom, modele in (
        ("regression_logistique", make_pipeline(StandardScaler(), LogisticRegression(class_weight="balanced", max_iter=300))),
        ("foret_aleatoire", RandomForestClassifier(120, max_depth=12, min_samples_leaf=20, class_weight="balanced_subsample", n_jobs=-1, random_state=42)),
        ("gradient_boosting", HistGradientBoostingClassifier(max_iter=150, max_leaf_nodes=31, class_weight="balanced", random_state=42)),
        ("gradient_boosting_brut", HistGradientBoostingClassifier(max_iter=150, max_leaf_nodes=31, random_state=42)),
    ):
        debut = time.perf_counter()
        modele.fit(x, y)
        sorties[nom] = (modele.predict_proba(xv)[:, 1], time.perf_counter() - debut)
    return sorties


if __name__ == "__main__":
    analyseur = argparse.ArgumentParser(description="Explore les données préparées sans ouvrir le test")
    for option in ("--prepare", "--conf", "--sortie"):
        analyseur.add_argument(option, type=Path, required=True)
    options = analyseur.parse_args()
    resultat = explorer(options.prepare, json.loads(options.conf.read_text(encoding="utf-8")))
    options.sortie.write_text(json.dumps(resultat, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(resultat, ensure_ascii=False, indent=1))
