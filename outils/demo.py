"""Pilote de la démonstration de 10 minutes (restitution.md, partie 9). Lancé sur la machine hôte, depuis la racine du dépôt.

    python outils/demo.py verifier                 dix minutes avant : services, flux, modèle, lots ouverts, cibles
    python outils/demo.py menace [--cible EMP…]    menace « fuite_usb » en direct ; attend l'alerte et affiche son délai
    python outils/demo.py salete [--part 0.03]     lignes défectueuses : de quoi dépasser à coup sûr le seuil de 1 %
    python outils/demo.py porte [--reglage v1]     porte qualité tout de suite, sans Airflow (1 Go de moins en mode léger)
    python outils/demo.py nettoyer                 referme les lots de la démonstration par une dérogation écrite
    python outils/demo.py secours                  niveau C : profil, motifs et gravité en Python pur, sur des données fictives

Seule la bibliothèque standard est utilisée : les commandes passent par ./vigie.sh (conteneurs du projet) et par l'API de
Prometheus (127.0.0.1:9090). Les programmes du module sources font le travail : vigie.sources.generateur (activité simulée
et menace) et vigie.sources.anomalies (lignes défectueuses). Aucune donnée CERT n'est lue par « secours ».
"""
from __future__ import annotations

import argparse
import json
import math
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

RACINE = Path(__file__).resolve().parents[1]
PROMETHEUS = "http://127.0.0.1:9090"
SERVICES_DEMO = ("kafka", "postgres", "connect", "minio", "spark-flux", "outils", "prometheus", "grafana")
SERVICES_SPARK = ("spark-flux", "spark-lots")      # conteneurs où tourne la porte qualité (rôle vigie_traitements)
DEROGATION = "Démonstration : lignes défectueuses envoyées exprès par outils/demo.py salete, sans effet sur les données réelles."


# --- Accès à la plateforme ---------------------------------------------------------------------------------------------

def vigie(*arguments: str, entree: str | None = None, verifier: bool = True) -> str:
    """./vigie.sh <arguments> ; rend la sortie standard. Git Bash sous Windows, bash ailleurs."""
    commande = ["bash", str(RACINE / "vigie.sh"), *arguments]
    resultat = subprocess.run(commande, cwd=RACINE, input=entree, capture_output=True, text=True, encoding="utf-8")
    if verifier and resultat.returncode != 0:
        raise RuntimeError(f"./vigie.sh {' '.join(arguments)} : code {resultat.returncode}\n{resultat.stderr.strip()}")
    return resultat.stdout


def sql(requete: str) -> list[list[str]]:
    """Requête en lecture sur analytics, par psql dans le conteneur postgres (connexion locale, sans mot de passe)."""
    sortie = vigie("compose", "exec", "-T", "postgres", "psql", "-X", "-q", "-At", "-F", "\t", "-U", "vigie_admin",
                   "-d", "analytics", "-v", "ON_ERROR_STOP=1", "-c", requete)
    return [ligne.split("\t") for ligne in sortie.splitlines() if ligne]


def services_en_marche() -> dict[str, str]:
    """{service: état} d'après docker compose ps (healthy, running, starting...)."""
    etats = {}
    for ligne in vigie("compose", "ps", "--format", "json").splitlines():
        ligne = ligne.strip()
        if not ligne:
            continue
        for c in (json.loads(ligne) if ligne.startswith("[") else [json.loads(ligne)]):
            etats[c["Service"]] = c.get("Health") or c.get("State", "")
    return etats


def promql(requete: str) -> list[dict]:
    url = f"{PROMETHEUS}/api/v1/query?" + urllib.parse.urlencode({"query": requete})
    with urllib.request.urlopen(url, timeout=10) as reponse:
        return json.load(reponse)["data"]["result"]


def somme(requete: str) -> float:
    resultat = promql(requete)
    return sum(float(r["value"][1]) for r in resultat)


def dire(ok: bool, texte: str) -> bool:
    print(f"  [{'ok' if ok else 'NON'}] {texte}")
    return ok


# --- Commandes ---------------------------------------------------------------------------------------------------------

def verifier(_args) -> int:
    """Tout doit être vert dix minutes avant ; sinon, descendre d'un niveau (B : captures pour Superset, C : secours)."""
    print("Services :")
    etats = services_en_marche()
    bons = [dire(etats.get(s) in ("healthy", "running"), f"{s} : {etats.get(s, 'absent')}") for s in SERVICES_DEMO]
    print("Supervision :")
    try:
        cibles = {c["labels"]["job"]: c["health"] for c in json.load(urllib.request.urlopen(
            f"{PROMETHEUS}/api/v1/targets", timeout=10))["data"]["activeTargets"]}
        bons.append(dire(cibles.get("outils") == "up", f"exportateur lu par Prometheus : {cibles.get('outils', 'absent')}"))
        muettes = promql('ALERTS{alertstate="firing"}')
        bons.append(dire(not muettes, f"alertes techniques actives : {[a['metric']['alertname'] for a in muettes]}"))
    except OSError as erreur:
        bons.append(dire(False, f"Prometheus injoignable ({erreur})"))
    print("Base analytics :")
    try:
        flux = sql("SELECT flux, etat, round(extract(epoch FROM now() - battement_le)) FROM supervision.flux_etat ORDER BY flux")
        actifs = [f for f, etat, age in flux if etat == "actif" and float(age) < 120]
        bons.append(dire(len(actifs) >= 1, f"flux actifs avec un battement récent : {actifs or 'aucun'}"))
        modele = sql("SELECT version FROM supervision.versions_actives WHERE domaine = 'modele' "
                     "ORDER BY active_depuis DESC LIMIT 1")
        bons.append(dire(bool(modele), f"modèle en service : {modele[0][0] if modele else 'aucun'}"))
        ouverts = sql("SELECT count(*), coalesce(sum(nb_lus), 0) FROM supervision.bilans_lots "
                      "WHERE id_verdict IS NULL AND id_lot >= 0")[0]
        bons.append(dire(ouverts[0] == "0", f"lots pas encore jugés : {ouverts[0]} ({ouverts[1]} lignes)"))
    except RuntimeError as erreur:
        bons.append(dire(False, f"lecture impossible ({erreur})"))
    print("Données de démonstration :")
    cibles_demo = vigie("compose", "exec", "-T", "outils", "python", "-c",
                        "from vigie import config; p = config.dossier_prepare() / 'cibles_demo.csv'; "
                        "print(sum(1 for _ in open(p)) - 1 if p.exists() else 0)", verifier=False).strip()
    bons.append(dire(cibles_demo.isdigit() and int(cibles_demo) > 0, f"cibles de démonstration disponibles : {cibles_demo or '?'}"))
    print("Prêt pour le niveau A ou B." if all(bons) else "Pas prêt : corriger, ou descendre d'un niveau (secours).")
    return 0 if all(bons) else 2


def latence_generateur() -> tuple[float, float]:
    return (somme('sum(vigie_latence_alerte_seconds_count{origine="generateur"})'),
            somme('sum(vigie_latence_alerte_seconds_sum{origine="generateur"})'))


def menace(args) -> int:
    """Lance le générateur avec la menace « fuite_usb », puis attend que l'exportateur voie l'alerte correspondante.

    Le délai affiché est mesuré par l'exportateur avec les deux dates Kafka (alerte moins événement déclencheur) : il ne
    dépend ni de l'horloge de ce PC, ni du rythme de lecture de Prometheus."""
    nombre, total = latence_generateur()
    vigie("outil", "vigie.sources.generateur", "--arreter", verifier=False)  # un seul générateur à la fois
    time.sleep(3)
    options = ["--menace", "fuite_usb", "--copies", str(args.copies), "--facteur", str(args.facteur)]
    options += ["--cible", args.cible] if args.cible else []
    vigie("compose", "exec", "-d", "outils", "python", "-m", "vigie.sources.generateur", *options)
    print(f"générateur lancé ({' '.join(options)}) ; attente de l'alerte, {args.attente} s au plus")
    fin = time.monotonic() + args.attente
    while time.monotonic() < fin:
        time.sleep(5)
        apres, total_apres = latence_generateur()
        if apres > nombre:
            nouvelles = apres - nombre
            print(f"{nouvelles:.0f} message(s) d'alerte ; délai moyen mesuré : {(total_apres - total) / nouvelles:.1f} s")
            for r in promql('sum by (gravite, action) (vigie_alertes_total{origine="generateur"})'):
                print(f"  {r['metric']['gravite']} / {r['metric']['action']} : {float(r['value'][1]):.0f} depuis le début")
            return 0
    print("aucune alerte dans le délai : passer à la vidéo (ne pas chercher la panne devant le jury)")
    return 2


def salete(args) -> int:
    """3 % des lignes pas encore jugées, 200 au moins : la quarantaine dépasse le seuil de 1 % de la porte."""
    ouvertes = int(sql("SELECT coalesce(sum(nb_lus), 0) FROM supervision.bilans_lots "
                       "WHERE id_verdict IS NULL AND source = 'activites'")[0][0])
    voulues = max(args.minimum, math.ceil(args.part * ouvertes))
    types = int(vigie("compose", "exec", "-T", "outils", "python", "-c",
                      "from vigie.sources.anomalies import GROUPES; print(len(GROUPES['defaut']))").strip())
    par_type = math.ceil(voulues / types)
    print(f"{ouvertes} lignes pas encore jugées : envoi de {par_type * types} lignes défectueuses ({types} types)")
    print(vigie("outil", "vigie.sources.anomalies", "--par-type", str(par_type)), end="")
    return 0


def conteneur_spark() -> str:
    etats = services_en_marche()
    for service in SERVICES_SPARK:
        if etats.get(service) in ("healthy", "running"):
            return service
    raise RuntimeError("aucun conteneur Spark en marche (spark-flux ou spark-lots)")


def porte(args, derogation: str | None = None) -> int:
    """La porte qualité est du Python pur : elle tourne dans un conteneur Spark déjà lancé, sans démarrer Airflow."""
    commande = ["compose", "exec", "-T", conteneur_spark(), "python", "-m", "vigie.traitements.porte", "--reglage", args.reglage]
    commande += ["--derogation", derogation] if derogation else []
    resultat = subprocess.run(["bash", str(RACINE / "vigie.sh"), *commande], cwd=RACINE, text=True, encoding="utf-8")
    sens = {0: "publication autorisée", 2: "publication refusée : le tableau garde la version précédente",
            99: "rien de nouveau à juger"}
    print(f"porte qualité : {sens.get(resultat.returncode, f'code {resultat.returncode}')}")
    return 0 if resultat.returncode in sens else resultat.returncode


def nettoyer(args) -> int:
    return porte(args, DEROGATION)


# --- Secours (niveau C) : même enchaînement en Python pur ---------------------------------------------------------------

LIBELLES = {"compte_parti": "Compte utilisé après le départ", "score_modele": "Activité inhabituelle pour cette personne",
            "usb_sans_habilitation": "Clé USB branchée sans habilitation",
            "poste_autrui_hors_horaires": "Poste d'un collègue, hors horaires"}


def journee(jour: int, poste: str = "PC-0001") -> list[dict]:
    """Une journée ordinaire d'un employé fictif : connexion à 9 h, deux copies, déconnexion à 17 h 30."""
    debut = jour * 86400
    return [{"id_evenement": f"FIC-{jour}-{i}", "ts": debut + h * 3600, "type_evenement": t, "poste": poste,
             "relation_poste": "personnel", "extension": "pdf" if t == "copie_fichier" else None, "est_admin": False}
            for i, (h, t) in enumerate(((9, "connexion"), (11, "copie_fichier"), (15, "copie_fichier"), (17.5, "deconnexion")))]


def secours(_args) -> int:
    sys.path.insert(0, str(RACINE / "src"))
    from vigie import profil, regles

    jour_menace = 14_000 + 40       # jours depuis 1970 : une date de 2008, aucune donnée réelle
    p, signaux = None, []
    for jour in range(jour_menace - 40, jour_menace):
        if (jour + 3) % 7 < 5:      # jours ouvrés seulement (le jour 0 était un jeudi)
            for evenement in journee(jour):
                p, _ = profil.avancer(p, evenement)
    nuit = jour_menace * 86400 + 23 * 3600
    menace = [("connexion", 0), ("branchement_usb", 6)] + [("copie_fichier", 8 + 2 * i) for i in range(18)]
    menace += [("retrait_usb", 45), ("deconnexion", 52)]
    print("Employé fictif FIC0001 : 40 jours d'habitudes, puis la nuit du jour 41 :")
    for i, (type_evenement, minute) in enumerate(menace):
        evenement = {"id_evenement": f"FIC-menace-{i}", "ts": nuit + 60 * minute, "type_evenement": type_evenement,
                     "poste": "PC-0001", "relation_poste": "personnel", "est_admin": False,
                     "extension": "zip" if type_evenement == "copie_fichier" else None}
        p, variables = profil.avancer(p, evenement)
        raisons = regles.motifs(evenement, variables, {"statut_employe": "actif", "usb_autorise": False}, 0.0, 1.0)
        if raisons:
            signaux.append({**evenement, "employe_pseudo": "pseudo-fictif-1", "motifs": raisons, "score": 0.0,
                            "explications": regles.expliquer(variables)})
    parti = {"id_evenement": "FIC-parti-1", "ts": nuit + 3600 // 2, "type_evenement": "connexion", "poste": "PC-0002",
             "relation_poste": "personnel", "est_admin": False, "extension": None}
    _, variables = profil.avancer(None, parti)
    depart = [{**parti, "employe_pseudo": "pseudo-fictif-2", "score": 0.0, "explications": [],
               "motifs": regles.motifs(parti, variables, {"statut_employe": "parti", "usb_autorise": None}, 0.0, 1.0)}]
    for titre, groupe in (("Clé USB sans habilitation, la nuit", signaux), ("Compte d'une personne partie", depart)):
        alerte = regles.construire_alerte(groupe, seuil_critique=1.0, version_variables="v1")
        print(f"\n{titre} : alerte {alerte['gravite']}, {alerte['nb_signaux']} signal(s)")
        for motif in alerte["motifs"]:
            print(f"  - {LIBELLES[motif]}")
        for explication in groupe[-1]["explications"]:
            print(f"  · {explication['texte']}")
    print("\nUne alerte demande un examen humain : elle ne prouve rien et ne sanctionne personne.")
    return 0


def main(argv=None) -> int:
    parseur = argparse.ArgumentParser(prog="python outils/demo.py", description="Démonstration de VigieInterne en 10 minutes.")
    commandes = parseur.add_subparsers(dest="commande", required=True)
    commandes.add_parser("verifier", help="tout est-il prêt ?").set_defaults(action=verifier)
    m = commandes.add_parser("menace", help="menace fuite_usb en direct, puis délai de l'alerte")
    m.add_argument("--cible", help="employé de cibles_demo.csv (défaut : tirage par le générateur)")
    m.add_argument("--copies", type=int, default=18)
    m.add_argument("--facteur", type=float, default=60.0, help="secondes métier par seconde réelle (défaut : 60)")
    m.add_argument("--attente", type=int, default=600, help="secondes d'attente de l'alerte (défaut : 600)")
    m.set_defaults(action=menace)
    s = commandes.add_parser("salete", help="lignes défectueuses pour la porte qualité")
    s.add_argument("--part", type=float, default=0.03)
    s.add_argument("--minimum", type=int, default=200)
    s.set_defaults(action=salete)
    for nom, action in (("porte", porte), ("nettoyer", nettoyer)):
        c = commandes.add_parser(nom, help="porte qualité" if nom == "porte" else "dérogation écrite pour la démonstration")
        c.add_argument("--reglage", default="v1", choices=("v1", "v2"))
        c.set_defaults(action=action)
    commandes.add_parser("secours", help="niveau C, Python pur, données fictives").set_defaults(action=secours)
    for flux in (sys.stdout, sys.stderr):
        if hasattr(flux, "reconfigure"):
            flux.reconfigure(encoding="utf-8")  # console Windows : accents lisibles
    args = parseur.parse_args(argv)
    try:
        return args.action(args)
    except (RuntimeError, OSError) as erreur:
        print(f"ERREUR : {erreur}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
