"""Vérifications de tests/integration/restitution.sh, lancées dans un conteneur outils sur le réseau de compose.

Prometheus : cibles outils et prometheus en marche, quatre règles chargées, métriques de l'exportateur conformes aux lignes
fictives de restitution_donnees.sql. Grafana : source de données et tableau de bord provisionnés (administrateur de .env).
Superset : tableau de bord et ses dix graphiques, chaque graphique rejoué par l'API et comparé au SQL (controler.py) ;
compte pilotage des captures du jeu cert : il voit le tableau de bord et ses graphiques agrégés, mais aucune donnée de la
table alertes (pseudonymes).
"""
from __future__ import annotations

import sys
import time

import requests

sys.path.insert(0, "/opt/vigie/infra/superset")
import comptes  # noqa: E402
import controler  # noqa: E402
import paquet  # noqa: E402

PROMETHEUS, GRAFANA, SUPERSET = "http://prometheus:9090", "http://grafana:3000", "http://superset:8088"
REGLES = {"VigieFluxMuet", "VigieRetardCroissant", "VigieLatenceElevee", "VigieQuarantaineAnormale"}
# requête PromQL -> valeur attendue d'après restitution_donnees.sql (None : la série doit seulement exister)
ATTENDUES = {
    'vigie_collecte_ok{source="postgres"}': 1,
    'vigie_collecte_ok{source="cdc"}': 1,
    'vigie_flux_attendu{flux="score"}': 1,
    'vigie_flux_attendu{flux="bronze_activites"}': 0,
    'vigie_flux_lignes_total{flux="score"}': 120,
    'vigie_flux_duree_lot_seconds{flux="score"}': 1.5,
    'vigie_qualite_lignes_total{source="activites",issue="quarantaine",reglage="v1"}': 15,
    'vigie_qualite_rejets_total{source="activites",regle="employe_connu"}': 12,
    'vigie_porte_qualite_verdict{reglage="v1",verdict="conforme"}': 1,
    'vigie_porte_qualite_verdict{reglage="v1",verdict="non_conforme"}': 0,
    'vigie_table_ecriture_timestamp_seconds{couche="gold",table="fait_alertes"}': None,
    'vigie_publication_timestamp_seconds{table="alertes"}': None,
}
ABSENTES = ['vigie_collecte_ok{source="kafka"}']   # Kafka ne fait pas partie de cet essai : ni lu, ni signalé en panne


def attendre(description: str, essai, limite: float = 180.0, pause: float = 5.0):
    """Répète `essai` jusqu'à ce qu'il rende une valeur vraie : Prometheus lit l'exportateur toutes les 15 s."""
    fin, dernier = time.monotonic() + limite, None
    while time.monotonic() < fin:
        try:
            resultat = essai()
            if resultat:
                return resultat
        except (requests.RequestException, KeyError, ValueError) as erreur:
            dernier = erreur
        time.sleep(pause)
    raise AssertionError(f"{description} : délai dépassé ({dernier})")


def prometheus(chemin: str, **parametres) -> dict:
    reponse = requests.get(f"{PROMETHEUS}{chemin}", params=parametres, timeout=20)
    reponse.raise_for_status()
    return reponse.json()["data"]


def cibles_en_marche() -> bool:
    etats = {c["labels"]["job"]: c["health"] for c in prometheus("/api/v1/targets")["activeTargets"]}
    print(f"  cibles : {etats}")
    return etats.get("outils") == "up" and etats.get("prometheus") == "up"


def valeurs(requete: str) -> list[float]:
    return [float(r["value"][1]) for r in prometheus("/api/v1/query", query=requete)["result"]]


def verifier_prometheus() -> None:
    attendre("cibles outils et prometheus en marche", cibles_en_marche)
    regles = {r["name"] for g in prometheus("/api/v1/rules")["groups"] for r in g["rules"]}
    assert REGLES <= regles, f"règles manquantes : {REGLES - regles}"
    print(f"Prometheus : cibles en marche, règles chargées {sorted(regles)}")
    for requete, attendue in ATTENDUES.items():
        def conforme(requete=requete, attendue=attendue):
            # la dernière collecte peut dater d'avant l'écriture des lignes : attendre la suivante
            trouvees = valeurs(requete)
            if len(trouvees) == 1 and (attendue is None or abs(trouvees[0] - attendue) < 1e-9):
                return trouvees
            print(f"  {requete} : {trouvees}, attendu {attendue}")
            return None

        trouvees = attendre(requete, conforme, limite=120)
        print(f"  {requete} = {trouvees[0]}")
    for requete in ABSENTES:
        assert not valeurs(requete), f"{requete} ne devrait pas exister"


def verifier_grafana(utilisateur: str, mot_de_passe: str) -> None:
    session = requests.Session()
    session.auth = (utilisateur, mot_de_passe)
    source = session.get(f"{GRAFANA}/api/datasources/uid/prometheus", timeout=20)
    source.raise_for_status()
    assert source.json()["type"] == "prometheus", source.text
    sante = session.get(f"{GRAFANA}/api/datasources/uid/prometheus/health", timeout=30)
    assert sante.status_code == 200 and sante.json().get("status") == "OK", sante.text
    tableau = attendre("tableau de bord vigie-sante", lambda: session.get(
        f"{GRAFANA}/api/dashboards/uid/vigie-sante", timeout=20).json().get("dashboard"), limite=90)
    assert len(tableau["panels"]) == 15, f"{len(tableau['panels'])} panneaux au lieu de 15"
    print(f"Grafana : source Prometheus joignable, tableau « {tableau['title']} » de {len(tableau['panels'])} panneaux")


def verifier_superset(utilisateur: str, mot_de_passe: str) -> controler.Superset:
    api = controler.Superset(SUPERSET, utilisateur, mot_de_passe)
    defauts = controler.controler(api, paquet.charger())
    assert not defauts, "\n".join(defauts)
    print("Superset : tableau de bord complet, chaque graphique rend les mêmes nombres que le SQL")
    return api


def verifier_compte_pilotage(admin: controler.Superset, mot_de_passe_admin: str) -> None:
    """Le compte des captures du jeu cert voit le tableau de bord ; chaque graphique d'une table de son rôle rend des
    lignes, chaque graphique de la table alertes lui est refusé."""
    definition = paquet.charger()
    permises = set(definition["roles"][comptes.ROLE_PILOTAGE])
    graphiques = {g["titre"]: g for g in definition["graphiques"]}
    pilotage = controler.Superset(SUPERSET, comptes.COMPTE_PILOTAGE, comptes.mot_de_passe_pilotage(mot_de_passe_admin))
    titres = {t["dashboard_title"] for t in pilotage.lire("/api/v1/dashboard/?q=(page_size:20)")["result"]}
    attendus = {tb["titre"] for tb in definition["tableaux"]}
    assert attendus <= titres, f"tableaux invisibles pour le compte {comptes.COMPTE_PILOTAGE} : {attendus - titres}"
    refuses, lus = [], []
    for tb in definition["tableaux"]:
        for c in admin.lire(f"/api/v1/dashboard/{tb['cle']}/charts")["result"]:
            g = graphiques[c["slice_name"]]
            id_jeu = int(str(c["form_data"]["datasource"]).split("__")[0])
            contexte = controler.requete_superset(id_jeu, {"adhoc_filters": [], **g["params"]})
            reponse = pilotage.session.post(f"{pilotage.url}/api/v1/chart/data", json=contexte, timeout=120)
            if g["table"] in permises:
                assert reponse.status_code == 200, f"{g['cle']} refusé au pilotage : {reponse.status_code} {reponse.text[:300]}"
                assert reponse.json()["result"][0]["data"], f"{g['cle']} : aucune ligne pour le pilotage"
                lus.append(g["cle"])
            else:
                assert reponse.status_code >= 400, f"{g['cle']} (table {g['table']}) lisible par le pilotage"
                refuses.append(f"{g['cle']} (HTTP {reponse.status_code})")
    assert refuses, "aucun graphique de la table alertes dans le tableau de bord : contrôle sans objet"
    print(f"Superset : compte {comptes.COMPTE_PILOTAGE} : {len(lus)} graphiques lus, refusés : {', '.join(refuses)}")


def main() -> int:
    import os

    utilisateur = os.environ["ADMIN_WEB"]
    verifier_prometheus()
    verifier_grafana(utilisateur, os.environ["MDP_GRAFANA_WEB"])
    admin = verifier_superset(utilisateur, os.environ["MDP_SUPERSET_WEB"])
    verifier_compte_pilotage(admin, os.environ["MDP_SUPERSET_WEB"])
    print("restitution : toutes les vérifications sont passées")
    return 0


if __name__ == "__main__":
    sys.exit(main())
