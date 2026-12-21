"""Contrôle de Superset par son API REST, comme un utilisateur le verrait.

Un import réussi ne prouve pas qu'un graphique affiche quelque chose. Ce programme vérifie que le tableau de bord existe et
porte ses graphiques, puis rejoue chaque graphique par POST /api/v1/chart/data, avec ses colonnes, ses mesures et ses
filtres, et compare le nombre de lignes et la somme de chaque mesure à la même requête SQL lancée directement sur
analytics (rôle vigie_lecture). Il échoue en cas d'écart, ou si un graphique ne rend aucune ligne.

    python controler.py [--url http://superset:8088] [--sans-sql]

Administrateur : ADMIN_WEB et MDP_SUPERSET_WEB ; base : VIGIE_PG_HOTE, VIGIE_PG_PORT et VIGIE_PG_LECTURE_MDP.
Il tourne dans le conteneur outils (requests, psycopg2 et PyYAML y sont installés).
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import paquet  # noqa: E402 - même dossier

OPERATEURS_SQL = {"==": "=", "!=": "<>", ">": ">", "<": "<", ">=": ">=", "<=": "<="}


def colonnes(params: dict) -> list[str]:
    if params.get("query_mode") == "raw":
        return list(params["all_columns"])
    groupes = params.get("groupby") or []
    return ([params["x_axis"]] if "x_axis" in params else []) + (groupes if isinstance(groupes, list) else [groupes])


def filtres(params: dict) -> list[dict]:
    return [{"col": f["subject"], "op": f["operator"], "val": f["comparator"]} for f in params.get("adhoc_filters", [])]


def requete_superset(id_jeu: int, params: dict) -> dict:
    """Contexte de requête de /api/v1/chart/data. Sans mesure, Superset lit les lignes brutes (graphique « table »)."""
    requete = {"columns": colonnes(params), "filters": filtres(params), "row_limit": params.get("row_limit", 10000),
               "time_range": "No filter", "orderby": [], "extras": {}}
    if params.get("query_mode") != "raw":
        requete["metrics"] = paquet.mesures_citees(params)
    return {"datasource": {"id": id_jeu, "type": "table"}, "force": True, "queries": [requete],
            "result_format": "json", "result_type": "full"}


def requete_sql(jeu: dict, params: dict) -> tuple[str, list]:
    """Même question en SQL direct : (texte, paramètres). Les noms viennent de graphiques.yml, vérifié par les tests."""
    conditions, valeurs = [], []
    for f in filtres(params):
        if f["op"] == "IN":
            conditions.append(f"{f['col']} = ANY(%s)")
        else:
            conditions.append(f"{f['col']} {OPERATEURS_SQL[f['op']]} %s")
        valeurs.append(f["val"])
    ou = f" WHERE {' AND '.join(conditions)}" if conditions else ""
    if params.get("query_mode") == "raw":
        return f"SELECT count(*) FROM public.{jeu['table']}{ou}", valeurs
    expressions = {m["nom"]: m["expression"] for m in jeu.get("mesures", [])}
    cols = colonnes(params)
    choix = cols + [f"{expressions[m]} AS {m}" for m in paquet.mesures_citees(params)]
    groupe = f" GROUP BY {', '.join(cols)}" if cols else ""
    return f"SELECT {', '.join(choix)} FROM public.{jeu['table']}{ou}{groupe}", valeurs


def comparer(nom: str, params: dict, lignes_api: list[dict], resultat_sql: list[tuple]) -> list[str]:
    """Écarts entre l'API et le SQL : nombre de lignes, puis somme de chaque mesure."""
    if params.get("query_mode") == "raw":
        attendu = min(int(resultat_sql[0][0]), int(params.get("row_limit", 10000)))
        return [] if len(lignes_api) == attendu else [f"{nom} : {len(lignes_api)} lignes au lieu de {attendu}"]
    ecarts = [] if len(lignes_api) == len(resultat_sql) else [
        f"{nom} : {len(lignes_api)} lignes au lieu de {len(resultat_sql)}"]
    debut = len(colonnes(params))
    for i, mesure in enumerate(paquet.mesures_citees(params)):
        api = sum(float(l[mesure]) for l in lignes_api if l.get(mesure) is not None)
        sql = sum(float(l[debut + i]) for l in resultat_sql if l[debut + i] is not None)
        if abs(api - sql) > 1e-6 * max(1.0, abs(sql)):
            ecarts.append(f"{nom} : somme de {mesure} {api} au lieu de {sql}")
    return ecarts


class Superset:
    def __init__(self, url: str, utilisateur: str, mot_de_passe: str):
        import requests

        self.url, self.session = url.rstrip("/"), requests.Session()
        reponse = self.session.post(f"{self.url}/api/v1/security/login", timeout=30, json={
            "username": utilisateur, "password": mot_de_passe, "provider": "db", "refresh": False})
        reponse.raise_for_status()
        self.session.headers["Authorization"] = f"Bearer {reponse.json()['access_token']}"

    def lire(self, chemin: str) -> dict:
        reponse = self.session.get(f"{self.url}{chemin}", timeout=60)
        reponse.raise_for_status()
        return reponse.json()

    def donnees(self, contexte: dict) -> list[dict]:
        reponse = self.session.post(f"{self.url}/api/v1/chart/data", json=contexte, timeout=120)
        if reponse.status_code != 200:
            raise RuntimeError(f"/api/v1/chart/data : {reponse.status_code} {reponse.text[:300]}")
        return reponse.json()["result"][0]["data"]


def executer_sql(texte: str, valeurs: list) -> list[tuple]:
    import psycopg2

    with psycopg2.connect(host=os.environ.get("VIGIE_PG_HOTE", "postgres"), port=int(os.environ.get("VIGIE_PG_PORT", "5432")),
                          dbname="analytics", user="vigie_lecture", password=os.environ["VIGIE_PG_LECTURE_MDP"],
                          connect_timeout=10) as connexion, connexion.cursor() as curseur:
        curseur.execute(texte, valeurs)
        return curseur.fetchall()


def controler(api: Superset, definition: dict, avec_sql: bool = True) -> list[str]:
    defauts = []
    jeux = {j["table"]: j for j in definition["jeux"]}
    graphiques = {g["titre"]: g for g in definition["graphiques"]}
    for tb in definition["tableaux"]:
        attendus = {c for partie in tb["parties"] for ligne in partie["lignes"] for c in ligne}
        trouves = api.lire(f"/api/v1/dashboard/{tb['cle']}/charts")["result"]
        noms = {g["cle"] for g in definition["graphiques"] if g["cle"] in attendus}
        presents = {graphiques[c["slice_name"]]["cle"] for c in trouves if c["slice_name"] in graphiques}
        print(f"tableau {tb['cle']} : {len(trouves)} graphiques ({len(attendus)} attendus)")
        if len(trouves) != len(attendus) or presents != noms:
            defauts.append(f"tableau {tb['cle']} : graphiques manquants {sorted(noms - presents)}")
        for c in trouves:
            g = graphiques.get(c["slice_name"])
            if g is None:
                defauts.append(f"tableau {tb['cle']} : graphique inattendu {c['slice_name']}")
                continue
            id_jeu = int(str(c["form_data"]["datasource"]).split("__")[0])
            params = {"adhoc_filters": [], **g["params"]}
            lignes = api.donnees(requete_superset(id_jeu, params))
            print(f"  {g['cle']} : {len(lignes)} lignes")
            if not lignes:
                defauts.append(f"{g['cle']} : aucune ligne")
            if avec_sql:
                defauts += comparer(g["cle"], params, lignes, executer_sql(*requete_sql(jeux[g["table"]], params)))
    return defauts


def main(argv=None) -> int:
    parseur = argparse.ArgumentParser(description="Contrôle des tableaux de bord de Superset par son API.")
    parseur.add_argument("--url", default="http://superset:8088")
    parseur.add_argument("--sans-sql", action="store_true", help="ne pas comparer aux requêtes SQL directes")
    args = parseur.parse_args(argv)
    api = Superset(args.url, os.environ["ADMIN_WEB"], os.environ["MDP_SUPERSET_WEB"])
    defauts = controler(api, paquet.charger(), avec_sql=not args.sans_sql)
    for d in defauts:
        print(f"ÉCART : {d}", file=sys.stderr)
    print("Superset : contrôle " + ("réussi" if not defauts else f"échoué ({len(defauts)} écarts)"))
    return 0 if not defauts else 1


if __name__ == "__main__":
    sys.exit(main())
