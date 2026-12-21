"""Captures d'écran réelles des interfaces, pour le rapport et la présentation.

    python outils/captures.py --sortie preuves/captures [--seulement superset,grafana] [--jeu cert|essai]
    python outils/captures.py --sortie preuves/captures --seulement panne   (alerte de la panne provoquée, chaîne)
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
HAUTEUR_MAX = 4000  # px : au-delà, une capture de Grafana serait illisible dans le rapport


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


ECRAN_CONNEXION_GRAFANA = "input[name=user] >> visible=true"


def hauteur_tableau(definition: dict) -> int:
    """Hauteur de fenêtre qui montre tout un tableau de Grafana sans défiler : une ligne de sa grille fait 30 px, plus
    8 px de marge, et le haut de la page en mode kiosque environ 70 px. Bornée pour rester une image raisonnable."""
    bas = max((p["gridPos"]["y"] + p["gridPos"]["h"] for p in definition.get("panels", []) if "gridPos" in p), default=0)
    return min(max(bas * 38 + 120, TAILLE["height"]), HAUTEUR_MAX)


def panneaux_absents(page, titres: list[str], delai_s: float = 90, pas_s: float = 2) -> list[str]:
    """Titres de panneaux encore invisibles au bout du délai : un panneau dessiné montre au moins son titre."""
    fin = time.monotonic() + delai_s
    while True:
        # ensure_ascii=False : Playwright ne décode pas \u00e8 dans un texte entre guillemets ; un titre accentué doit
        # rester tel quel (« Dernière porte qualité »), sinon il n'est jamais trouvé.
        absents = [t for t in titres
                   if not page.locator(f"text={json.dumps(t, ensure_ascii=False)} >> visible=true").count()]
        if not absents or time.monotonic() >= fin:
            return absents
        time.sleep(pas_s)


def grafana(page, env, sortie: Path) -> list[str]:
    """Tableaux de bord de Grafana. La liste et les titres des panneaux viennent de l'API (identifiants de
    l'administrateur) ; le navigateur se connecte d'abord par le formulaire de Grafana (champs user et password), sinon
    chaque page montrerait l'écran de connexion. Une page qui le montre encore n'est jamais enregistrée.
    Grafana ne dessine un panneau que lorsqu'il entre dans la fenêtre, et le redessine quand elle change de taille : une
    capture « pleine page » agrandit la fenêtre au dernier moment et prend des panneaux vides. La fenêtre a donc dès le
    départ la hauteur de tout le tableau, la capture se fait sans agrandissement, et seulement quand le titre de chaque
    panneau est visible ; sinon un second essai sans le mode kiosque, puis une erreur, jamais une image vide."""
    base, faites = "http://127.0.0.1:3000", []
    auth = (env["ADMIN_WEB"], env["MDP_GRAFANA_WEB"])
    page.goto(base + "/login", wait_until="domcontentloaded")
    page.fill("input[name=user]", auth[0])
    page.fill("input[name=password]", auth[1])
    page.press("input[name=password]", "Enter")
    attendre(page, 3)
    for tableau in requests.get(base + "/api/search?type=dash-db", auth=auth, timeout=30).json():
        definition = requests.get(f"{base}/api/dashboards/uid/{tableau['uid']}", auth=auth, timeout=30).json()["dashboard"]
        titres = [p["title"] for p in definition.get("panels", []) if p.get("title")]
        hauteur = hauteur_tableau(definition)
        page.set_viewport_size({"width": TAILLE["width"], "height": hauteur})
        absents = titres
        for mode in ("&kiosk", ""):
            page.goto(f"{base}{tableau['url']}?orgId=1{mode}&from=now-6h&to=now", wait_until="domcontentloaded")
            attendre(page, 3)
            if page.locator(ECRAN_CONNEXION_GRAFANA).count():
                raise RuntimeError("Grafana montre son écran de connexion : connexion refusée, aucune capture")
            absents = panneaux_absents(page, titres)
            if not absents:
                break
        if absents:
            raise RuntimeError(f"{len(absents)} panneau(x) de {tableau['uid']} jamais dessiné(s), dont « {absents[0]} » : "
                               "aucune capture")
        page_haute = int(page.evaluate("document.documentElement.scrollHeight") or 0)
        if hauteur < page_haute <= HAUTEUR_MAX:  # page plus haute que prévu : on agrandit avant, jamais pendant la capture
            page.set_viewport_size({"width": TAILLE["width"], "height": page_haute})
            panneaux_absents(page, titres, delai_s=30)
        attendre(page, 8)  # données des panneaux
        nom = "grafana-" + tableau["uid"]
        page.screenshot(path=str(sortie / f"{nom}.png"), full_page=False)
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


MLFLOW = "http://127.0.0.1:5000"
EXPERIENCE_MLFLOW = "vigie-menaces"  # vigie.modele.service.EXPERIENCE
ADRESSES_SIMPLES = {
    "mlflow-experiences": MLFLOW + "/#/",  # remplacée par la page de l'expérience du projet quand MLflow la trouve
    "mlflow-modele": "http://127.0.0.1:5000/#/models/vigie-detecteur",
    "prometheus-alertes": "http://127.0.0.1:9090/alerts",
    "prometheus-cibles": "http://127.0.0.1:9090/targets",
    "spark-flux": "http://127.0.0.1:4040/StreamingQuery/",
    "spark-lots": "http://127.0.0.1:4041/jobs/",
}
ALERTE_PANNE = "VigieFluxMuet"


def page_experience(base: str = MLFLOW) -> str:
    """Page des exécutions de l'expérience du projet. MLflow 3.1 n'a plus de page /#/experiments (elle répond « Page Not
    Found ») ; sa racine ouvre la première expérience venue. Repli sur la racine si l'API ne répond pas."""
    try:
        reponse = requests.get(base + "/api/2.0/mlflow/experiments/get-by-name",
                               params={"experiment_name": EXPERIENCE_MLFLOW}, timeout=10)
        return f"{base}/#/experiments/{reponse.json()['experiment']['experiment_id']}"
    except (requests.RequestException, ValueError, KeyError, TypeError):
        return base + "/#/"


def fermer_fenetres(onglet) -> None:
    """Ferme une fenêtre d'annonce posée sur la page : MLflow 3.1 présente ainsi sa nouvelle page des modèles, au milieu
    de la capture. Sans fenêtre, rien ne se passe."""
    try:
        croix = onglet.locator('[role="dialog"] [aria-label="Close"] >> visible=true').first
        if croix.count():
            croix.click(timeout=3_000)
        else:
            onglet.keyboard.press("Escape")
        time.sleep(1)
    except Exception:
        pass


def pages_simples(page, sortie: Path) -> list[str]:
    """Interfaces sans connexion : MLflow, Prometheus, Spark. Un service absent du groupe démarré est sauté.
    Un onglet neuf par page : après un chargement refusé (service arrêté), Chromium affiche sa page d'erreur un peu plus
    tard, et cette page interromprait le chargement suivant fait dans le même onglet."""
    faites = []
    adresses = dict(ADRESSES_SIMPLES, **{"mlflow-experiences": page_experience()})
    for nom, url in adresses.items():
        onglet = page.context.new_page()
        try:
            onglet.goto(url, wait_until="domcontentloaded", timeout=20_000)
            attendre(onglet, 4)
            if nom.startswith("mlflow-"):
                fermer_fenetres(onglet)
            onglet.screenshot(path=str(sortie / f"{nom}.png"), full_page=True)
            faites.append(nom)
        except Exception:
            pass
        finally:
            onglet.close()
    return faites


def alerte_panne(page, sortie: Path, essais: int = 3) -> list[str]:
    """Page des alertes de Prometheus pendant la panne provoquée (chapitre 11), sous un nom à elle :
    prometheus-alertes-panne. L'étape 9 refait prometheus-alertes, sans alerte active. La page n'est prise que si la
    règle VigieFluxMuet y est affichée ; jusqu'à `essais` essais, chacun dans un onglet neuf. L'erreur levée après le
    dernier essai ne cite que la page de Prometheus."""
    derniere = "aucun essai"
    for numero in range(essais):
        if numero:
            time.sleep(5)
        onglet = page.context.new_page()
        try:
            onglet.goto(ADRESSES_SIMPLES["prometheus-alertes"], wait_until="domcontentloaded", timeout=30_000)
            regle = onglet.locator(f"text={ALERTE_PANNE} >> visible=true").first
            regle.wait_for(timeout=30_000)
            try:  # la règle dépliée montre l'alerte active, ses étiquettes et depuis quand
                regle.click(timeout=5_000)
            except Exception:
                pass
            attendre(onglet, 3)
            onglet.screenshot(path=str(sortie / "prometheus-alertes-panne.png"), full_page=True)
            return ["prometheus-alertes-panne"]
        except Exception as erreur:
            derniere = f"{type(erreur).__name__}: {str(erreur).splitlines()[0] if str(erreur) else ''}"[:200]
        finally:
            onglet.close()
    raise RuntimeError(f"alerte {ALERTE_PANNE} non capturée après {essais} essai(s) : {derniere}")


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
                  "simples": lambda p, e, s: pages_simples(p, s), "panne": lambda p, e, s: alerte_panne(p, s)}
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
