"""Captures d'écran réelles des interfaces, pour le rapport et la présentation.

    python outils/captures.py --sortie preuves/captures [--seulement superset,grafana]

À lancer sur la machine où tournent les conteneurs (ports ouverts sur 127.0.0.1). Les mots de passe sont lus dans .env.
Chaque capture est indépendante : une interface absente est notée dans index.json, sans arrêter les autres.
Demande Playwright : pip install playwright==1.49.1 && python -m playwright install --with-deps chromium
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path

import requests

RACINE = Path(__file__).resolve().parent.parent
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


def superset(page, env, sortie: Path) -> list[str]:
    base, faites = "http://127.0.0.1:8088", []
    connexion_formulaire(page, base + "/login/", env["ADMIN_WEB"], env["MDP_SUPERSET_WEB"])
    reponse = page.request.get(base + "/api/v1/dashboard/?q=(page_size:20)")
    for tableau in reponse.json().get("result", []):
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


def main(argv=None) -> int:
    from playwright.sync_api import sync_playwright

    parametres = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parametres.add_argument("--sortie", type=Path, default=RACINE / "preuves" / "captures")
    parametres.add_argument("--env", type=Path, default=RACINE / ".env")
    parametres.add_argument("--seulement", default="superset,grafana,airflow,simples")
    options = parametres.parse_args(argv)
    options.sortie.mkdir(parents=True, exist_ok=True)
    env, bilan = lire_env(options.env), {}
    interfaces = {"superset": superset, "grafana": grafana, "airflow": airflow, "simples": lambda p, e, s: pages_simples(p, s)}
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
    (options.sortie / "index.json").write_text(json.dumps(bilan, ensure_ascii=False, indent=1), encoding="utf-8")
    print(json.dumps(bilan, ensure_ascii=False, indent=1))
    return 0 if any("captures" in v and v["captures"] for v in bilan.values()) else 2


if __name__ == "__main__":
    sys.exit(main())
