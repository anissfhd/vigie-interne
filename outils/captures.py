"""Captures d'écran réelles des interfaces, pour le rapport et la présentation.

    python outils/captures.py --sortie preuves/captures [--seulement superset,grafana] [--jeu cert|essai]
    python outils/captures.py --sortie preuves/captures --renommer prometheus-alertes prometheus-alertes-panne

À lancer sur la machine où tournent les conteneurs (ports ouverts sur 127.0.0.1). Les mots de passe sont lus dans .env.
Chaque capture est indépendante : une interface absente est notée dans index.json, sans arrêter les autres. La chaîne
appelle ce programme plusieurs fois : index.json garde les captures de tous les appels.
Superset : avec le jeu cert (VIGIE_JEU, par défaut), les captures passent par le compte pilotage, qui ne voit aucun
pseudonyme ; avec le jeu d'essai, fictif, par l'administrateur, qui voit tout le tableau de bord.
Demande Playwright : pip install playwright==1.49.1 && python -m playwright install --with-deps chromium
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from pathlib import Path

import requests

RACINE = Path(__file__).resolve().parent.parent
if str(RACINE / "infra" / "superset") not in sys.path:
    sys.path.insert(0, str(RACINE / "infra" / "superset"))

import comptes  # noqa: E402 - infra/superset/comptes.py, partagé avec le conteneur Superset

TAILLE = {"width": 1600, "height": 1000}


def lire_env(chemin: Path) -> dict[str, str]:
    valeurs = {}
    for ligne in chemin.read_text(encoding="utf-8").splitlines():
        if "=" in ligne and not ligne.lstrip().startswith("#"):
            cle, valeur = ligne.split("=", 1)
            valeurs[cle.strip()] = valeur.strip()
    return valeurs


def attendre(page, secondes: float = 6) -> None:
    """Les graphiques se dessinent après le chargement : on laisse au réseau et au rendu le temps de finir."""
    try:
        page.wait_for_load_state("networkidle", timeout=60_000)
    except Exception:
        pass
    time.sleep(secondes)


def connexion_formulaire(page, url: str, utilisateur: str, mdp: str) -> None:
    """Formulaires de Superset et d'Airflow (Flask-AppBuilder) : champs username et password."""
    page.goto(url, wait_until="domcontentloaded")
    page.fill("input[name=username]", utilisateur)
    page.fill("input[name=password]", mdp)
    page.press("input[name=password]", "Enter")
    attendre(page, 3)


def compte_superset(env: dict, jeu: str) -> tuple[str, str]:
    """(utilisateur, mot de passe) des captures de Superset. Une capture pleine page de l'administrateur montrerait la
    partie « Examen des alertes » (jour, score, pseudonyme, département, fonction, explication), réservée à l'analyste,
    dans un artefact public : sauf pour le jeu d'essai, fictif, on prend le compte pilotage (rôle vigie_pilotage seul),
    pour qui les graphiques de la table alertes restent vides."""
    if jeu == "essai":
        return env["ADMIN_WEB"], env["MDP_SUPERSET_WEB"]
    return comptes.COMPTE_PILOTAGE, comptes.mot_de_passe_pilotage(env.get("MDP_SUPERSET_WEB", ""))


def superset(page, env, sortie: Path, jeu: str = "cert") -> list[str]:
    base, faites = "http://127.0.0.1:8088", []
    utilisateur, mdp = compte_superset(env, jeu)
    connexion_formulaire(page, base + "/login/", utilisateur, mdp)
    reponse = page.request.get(base + "/api/v1/dashboard/?q=(page_size:20)")
    if not reponse.ok:  # connexion refusée : aucune capture, jamais un repli sur l'administrateur
        raise RuntimeError(f"Superset refuse le compte {utilisateur} (HTTP {reponse.status})")
    tableaux = reponse.json().get("result", [])
    if not tableaux:
        raise RuntimeError(f"aucun tableau de bord visible pour le compte {utilisateur}")
    for tableau in tableaux:
        page.goto(base + tableau["url"] + "?standalone=1", wait_until="domcontentloaded")
        attendre(page, 15)
        nom = "superset-" + re.sub(r"[^a-z0-9]+", "-", tableau["dashboard_title"].lower()).strip("-")
        page.screenshot(path=str(sortie / f"{nom}.png"), full_page=True)
        faites.append(nom)
    return faites


def grafana(page, env, sortie: Path) -> list[str]:
    base, faites = "http://127.0.0.1:3000", []
    auth = (env["ADMIN_WEB"], env["MDP_GRAFANA_WEB"])
    for tableau in requests.get(base + "/api/search?type=dash-db", auth=auth, timeout=30).json():
        page.goto(f"{base}{tableau['url']}?orgId=1&kiosk&from=now-6h&to=now", wait_until="domcontentloaded")
        attendre(page, 12)
        nom = "grafana-" + tableau["uid"]
        page.screenshot(path=str(sortie / f"{nom}.png"), full_page=True)
        faites.append(nom)
    return faites


def airflow(page, env, sortie: Path) -> list[str]:
    base, faites = "http://127.0.0.1:8081", []
    connexion_formulaire(page, base + "/login/", env["ADMIN_WEB"], env["MDP_AIRFLOW_WEB"])
    for dag in ("vigie_quotidien", "vigie_entrainement"):
        for vue in ("grid", "graph"):
            page.goto(f"{base}/dags/{dag}/{vue}", wait_until="domcontentloaded")
            attendre(page, 5)
            page.screenshot(path=str(sortie / f"airflow-{dag}-{vue}.png"), full_page=True)
            faites.append(f"airflow-{dag}-{vue}")
    return faites


def pages_simples(page, sortie: Path) -> list[str]:
    """Interfaces sans connexion : MLflow, Prometheus, Spark."""
    adresses = {
        "mlflow-experiences": "http://127.0.0.1:5000/#/experiments",
        "mlflow-modele": "http://127.0.0.1:5000/#/models/vigie-detecteur",
        "prometheus-alertes": "http://127.0.0.1:9090/alerts",
        "prometheus-cibles": "http://127.0.0.1:9090/targets",
        "spark-flux": "http://127.0.0.1:4040/StreamingQuery/",
        "spark-lots": "http://127.0.0.1:4041/jobs/",
    }
    faites = []
    for nom, url in adresses.items():
        try:
            page.goto(url, wait_until="domcontentloaded", timeout=20_000)
        except Exception:
            continue
        attendre(page, 4)
        page.screenshot(path=str(sortie / f"{nom}.png"), full_page=True)
        faites.append(nom)
    return faites


def noms_des_captures(entree) -> list[str]:
    """Liste « captures » d'une entrée de l'index ; vide si l'entrée est abîmée."""
    captures = entree.get("captures") if isinstance(entree, dict) else None
    return [c for c in captures if isinstance(c, str)] if isinstance(captures, list) else []


def fusionner(ancien: dict, bilan: dict) -> dict:
    """Index du dossier : celui des appels précédents, complété par le bilan de cet appel. Les images d'un appel
    précédent restent dans le dossier, donc dans l'index ; pour chaque interface reprise, l'erreur notée est celle de
    cet appel, ou aucune s'il a réussi."""
    index = {nom: dict(entree) for nom, entree in ancien.items() if isinstance(entree, dict)}
    for nom, resultat in bilan.items():
        captures = noms_des_captures(index.get(nom))
        captures += [c for c in noms_des_captures(resultat) if c not in captures]
        index[nom] = {"captures": captures}
        if "erreur" in resultat:
            index[nom]["erreur"] = resultat["erreur"]
    return index


def lire_index(sortie: Path) -> dict:
    """index.json du dossier ; vide s'il est absent ou illisible."""
    try:
        index = json.loads((sortie / "index.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return index if isinstance(index, dict) else {}


def remplacer_index(sortie: Path, index: dict) -> dict:
    """Écriture atomique de index.json : index.tmp, puis os.replace."""
    chemin = sortie / "index.json"
    temporaire = chemin.with_suffix(".tmp")
    temporaire.write_text(json.dumps(index, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(temporaire, chemin)
    return index


def ecrire_index(sortie: Path, bilan: dict) -> dict:
    """Ajoute le bilan de cet appel à index.json (écriture atomique). Un index illisible repart de zéro."""
    return remplacer_index(sortie, fusionner(lire_index(sortie), bilan))


def renommer(sortie: Path, ancien: str, nouveau: str, interface: str = "simples") -> dict:
    """Renomme une capture déjà prise (noms sans .png), dans le dossier et dans index.json. La chaîne garde ainsi à part
    la page des alertes de Prometheus prise pendant la panne provoquée : un appel suivant peut refaire prometheus-alertes.
    Une capture absente de l'index y est ajoutée sous `interface`. Rend l'index écrit."""
    os.replace(sortie / f"{ancien}.png", sortie / f"{nouveau}.png")
    index = {nom: dict(entree) for nom, entree in lire_index(sortie).items() if isinstance(entree, dict)}
    trouvee = False
    for entree in index.values():
        noms = noms_des_captures(entree)
        if ancien in noms or nouveau in noms:
            trouvee = True
            entree["captures"] = list(dict.fromkeys(nouveau if nom == ancien else nom for nom in noms))
    if not trouvee:
        index.setdefault(interface, {})["captures"] = noms_des_captures(index.get(interface)) + [nouveau]
    return remplacer_index(sortie, index)


def main(argv=None) -> int:
    parametres = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parametres.add_argument("--sortie", type=Path, default=RACINE / "preuves" / "captures")
    parametres.add_argument("--env", type=Path, default=RACINE / ".env")
    parametres.add_argument("--seulement", default="superset,grafana,airflow,simples")
    parametres.add_argument("--jeu", choices=("cert", "essai"), default=os.environ.get("VIGIE_JEU", "cert"),
                            help="jeu affiché par les interfaces (défaut : VIGIE_JEU, sinon cert)")
    parametres.add_argument("--renommer", nargs=2, metavar=("ANCIEN", "NOUVEAU"),
                            help="renomme une capture déjà prise (noms sans .png), dans le dossier et dans index.json ; "
                                 "aucune capture n'est prise")
    options = parametres.parse_args(argv)
    options.sortie.mkdir(parents=True, exist_ok=True)
    if options.renommer:
        print(json.dumps(renommer(options.sortie, *options.renommer), ensure_ascii=False, indent=1))
        return 0
    from playwright.sync_api import sync_playwright

    env, bilan = lire_env(options.env), {}
    interfaces = {"superset": lambda p, e, s: superset(p, e, s, options.jeu), "grafana": grafana, "airflow": airflow,
                  "simples": lambda p, e, s: pages_simples(p, s)}
    with sync_playwright() as p:
        navigateur = p.chromium.launch()
        for nom in options.seulement.split(","):
            contexte = navigateur.new_context(viewport=TAILLE, locale="fr-FR", device_scale_factor=1)
            page = contexte.new_page()
            try:
                bilan[nom] = {"captures": interfaces[nom](page, env, options.sortie)}
            except Exception as erreur:  # une interface arrêtée ne doit pas empêcher les autres captures
                bilan[nom] = {"erreur": f"{type(erreur).__name__}: {erreur}"[:300]}
            contexte.close()
        navigateur.close()
    ecrire_index(options.sortie, bilan)
    print(json.dumps(bilan, ensure_ascii=False, indent=1))
    return 0 if any("captures" in v and v["captures"] for v in bilan.values()) else 2


if __name__ == "__main__":
    sys.exit(main())
