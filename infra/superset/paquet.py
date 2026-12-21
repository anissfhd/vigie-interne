"""Paquet d'import de Superset 4.1.2 (base, jeux de données, graphiques, tableau de bord) tiré de graphiques.yml.

Python pur (PyYAML), utilisé de deux façons :
- dans le conteneur Superset par initialiser.py, qui importe le paquet sans passer par le réseau ;
- par les tests, qui le vérifient sans Superset : `verifier` refuse une colonne, une mesure ou un graphique inconnu.

    python infra/superset/paquet.py <sortie.zip>   écrit le paquet pour POST /api/v1/assets/import/ (usage manuel)

Pièges relevés dans le code de Superset et traités ici :
- `meta.chartId` est obligatoire pour chaque graphique d'un tableau de bord, même provisoire ;
- un graphique inconnu dans un tableau de bord arrête en silence le traitement des graphiques suivants ;
- le fichier de la base doit contenir `allow_csv_upload` et `extra`, que l'import lit sans valeur par défaut ;
- le mot de passe n'est jamais dans le paquet : le masque XXXXXXXXXX, remplacé à l'import par le vrai mot de passe.
"""
from __future__ import annotations

import io
import json
import sys
import uuid
import zipfile
from pathlib import Path

import yaml

DOSSIER = Path(__file__).resolve().parent
RACINE = "vigie_actifs"                                  # dossier racine du ZIP, retiré à l'import
ESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "vigie-interne/superset")
MASQUE = "X" * 10                                        # superset.constants.PASSWORD_MASK
FICHIER_BASE = "databases/analytics.yaml"
DATE_ZIP = (2026, 1, 1, 0, 0, 0)                         # date fixe : le même paquet octet pour octet
TYPES_DATE = {"DATE", "TIMESTAMP", "TIMESTAMPTZ"}


def ident(genre: str, nom: str) -> str:
    """UUID calculé à partir du nom : relancer l'import met à jour au lieu de dupliquer."""
    return str(uuid.uuid5(ESPACE, f"{genre}:{nom}"))


def charger(chemin: Path = DOSSIER / "graphiques.yml") -> dict:
    return yaml.safe_load(Path(chemin).read_text(encoding="utf-8"))


def base(definition: dict, hote: str = "postgres", port: int = 5432) -> dict:
    b = definition["base"]
    return {"database_name": b["nom"], "sqlalchemy_uri": f"postgresql+psycopg2://{b['role']}:{MASQUE}@{hote}:{port}/{b['nom']}",
            "cache_timeout": None, "expose_in_sqllab": False, "allow_run_async": False, "allow_ctas": False,
            "allow_cvas": False, "allow_dml": False, "allow_csv_upload": False,
            "extra": {"allows_virtual_table_explore": False, "disable_data_preview": True},
            "uuid": ident("database", b["nom"]), "version": "1.0.0"}


def jeu_de_donnees(definition: dict, j: dict) -> dict:
    return {
        "table_name": j["table"], "schema": "public", "main_dttm_col": j.get("date_principale"),
        "description": j["description"], "filter_select_enabled": True, "sql": None,
        "uuid": ident("dataset", j["table"]), "database_uuid": ident("database", definition["base"]["nom"]),
        "version": "1.0.0",
        "columns": [{"column_name": c["nom"], "verbose_name": None, "description": c.get("description"),
                     "type": c["type"], "groupby": True, "filterable": True, "is_active": True,
                     "is_dttm": c["type"] in TYPES_DATE, "expression": None} for c in j["colonnes"]],
        "metrics": [{"metric_name": m["nom"], "verbose_name": m["libelle"], "metric_type": None,
                     "expression": m["expression"]} for m in j.get("mesures", [])]}


def graphique(g: dict) -> dict:
    params = {"viz_type": g["viz"], "time_range": "No filter", "adhoc_filters": [], **g["params"]}
    return {"slice_name": g["titre"], "description": g["question"], "viz_type": g["viz"], "params": params,
            "query_context": None, "cache_timeout": None, "uuid": ident("chart", g["cle"]), "version": "1.0.0",
            "dataset_uuid": ident("dataset", g["table"])}


def tableau(tb: dict, numeros: dict[str, int], graphiques: dict[str, dict]) -> dict:
    """Disposition sur 12 colonnes : pour chaque partie, un texte d'avertissement puis ses lignes de graphiques."""
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
           "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": tb["titre"]}}}

    def rangee(cle: str, enfants: list[str]) -> list[str]:
        pos["GRID_ID"]["children"].append(cle)
        pos[cle] = {"type": "ROW", "id": cle, "children": enfants, "parents": ["ROOT_ID", "GRID_ID"],
                    "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        return ["ROOT_ID", "GRID_ID", cle]

    for n, partie in enumerate(tb["parties"], 1):
        parents = rangee(f"ROW-partie-{n}", [f"MARKDOWN-partie-{n}"])
        pos[f"MARKDOWN-partie-{n}"] = {"type": "MARKDOWN", "id": f"MARKDOWN-partie-{n}", "children": [], "parents": parents,
                                       "meta": {"width": 12, "height": 14,
                                                "code": f"## {partie['titre']}\n\n{partie['avertissement']}"}}
        for i, ligne in enumerate(partie["lignes"], 1):
            parents = rangee(f"ROW-{n}-{i}", [f"CHART-{c}" for c in ligne])
            for c in ligne:
                pos[f"CHART-{c}"] = {"type": "CHART", "id": f"CHART-{c}", "children": [], "parents": parents,
                                     "meta": {"uuid": ident("chart", c), "chartId": numeros[c],
                                              "sliceName": graphiques[c]["titre"], "width": 12 // len(ligne),
                                              "height": 50}}
    return {"dashboard_title": tb["titre"], "slug": tb["cle"], "uuid": ident("dashboard", tb["cle"]),
            "position": pos, "metadata": {"refresh_frequency": 0, "native_filter_configuration": [],
                                          "color_scheme": "", "expanded_slices": {}, "label_colors": {},
                                          "timed_refresh_immune_slices": []},
            "css": "", "version": "1.0.0", "published": True}


def fichiers(definition: dict) -> dict[str, dict]:
    """Contenu du paquet : chemin (sans le dossier racine) -> document YAML."""
    graphiques = {g["cle"]: g for g in definition["graphiques"]}
    numeros = {c: i for i, c in enumerate(graphiques, 1)}
    f = {"metadata.yaml": {"version": "1.0.0", "type": "assets", "timestamp": "2026-01-01T00:00:00+00:00"},
         FICHIER_BASE: base(definition)}
    for j in definition["jeux"]:
        f[f"datasets/{definition['base']['nom']}/{j['table']}.yaml"] = jeu_de_donnees(definition, j)
    for cle, g in graphiques.items():
        f[f"charts/{cle}.yaml"] = graphique(g)
    for tb in definition["tableaux"]:
        f[f"dashboards/{tb['cle']}.yaml"] = tableau(tb, numeros, graphiques)
    return f


def colonnes_citees(params: dict) -> list[str]:
    groupes = params.get("groupby") or []
    return (([params["x_axis"]] if "x_axis" in params else []) + list(params.get("all_columns", []))
            + (groupes if isinstance(groupes, list) else [groupes])
            + [filtre["subject"] for filtre in params.get("adhoc_filters", [])]
            + [json.loads(tri)[0] for tri in params.get("order_by_cols", [])])


def mesures_citees(params: dict) -> list[str]:
    return list(params.get("metrics", [])) + ([params["metric"]] if "metric" in params else [])


def verifier(f: dict[str, dict]) -> list[str]:
    """Liste des défauts du paquet ; vide s'il est cohérent. Contrôlé avant tout envoi à Superset."""
    d = []
    ids = [v["uuid"] for v in f.values() if "uuid" in v]
    if len(ids) != len(set(ids)):
        d.append("uuid en double")
    if f.get("metadata.yaml", {}).get("type") != "assets":
        d.append("metadata.yaml : type « assets » attendu")
    b = f[FICHIER_BASE]
    if f":{MASQUE}@" not in b["sqlalchemy_uri"]:
        d.append("le mot de passe de la base doit être masqué dans le paquet")
    if "allow_csv_upload" not in b or "extra" not in b:
        d.append(f"{FICHIER_BASE} : allow_csv_upload et extra sont obligatoires à l'import")
    jeux = {v["uuid"]: v for k, v in f.items() if k.startswith("datasets/")}
    graphs = {v["uuid"] for k, v in f.items() if k.startswith("charts/")}
    for chemin, v in f.items():
        if chemin.startswith("datasets/") and v["database_uuid"] != b["uuid"]:
            d.append(f"{chemin} : base inconnue")
        if chemin.startswith("charts/"):
            jeu = jeux.get(v["dataset_uuid"])
            if jeu is None:
                d.append(f"{chemin} : jeu de données inconnu")
                continue
            colonnes = {c["column_name"] for c in jeu["columns"]}
            mesures = {m["metric_name"] for m in jeu["metrics"]}
            p = v["params"]
            d += [f"{chemin} : colonne inconnue {c}" for c in colonnes_citees(p) if c not in colonnes]
            d += [f"{chemin} : mesure inconnue {m}" for m in mesures_citees(p) if m not in mesures]
            tri = p.get("x_axis_sort")
            if tri and tri not in mesures_citees(p) + [p.get("x_axis")]:
                d.append(f"{chemin} : tri inconnu {tri}")
        if chemin.startswith("dashboards/"):
            for e in v["position"].values():
                if isinstance(e, dict) and e.get("type") == "CHART":
                    if e["meta"].get("uuid") not in graphs:
                        d.append(f"{chemin} : graphique inconnu {e['id']}")
                    if "chartId" not in e["meta"]:
                        d.append(f"{chemin} : chartId absent pour {e['id']}")
    return d


def textes(f: dict[str, dict]) -> dict[str, str]:
    """Documents YAML tels que Superset les lit (ImportAssetsCommand prend des textes, pas des dictionnaires)."""
    return {chemin: yaml.safe_dump(contenu, sort_keys=False, allow_unicode=True) for chemin, contenu in f.items()}


def zip_paquet(f: dict[str, dict]) -> bytes:
    tampon = io.BytesIO()
    with zipfile.ZipFile(tampon, "w", zipfile.ZIP_DEFLATED) as z:
        for chemin, texte in sorted(textes(f).items()):
            z.writestr(zipfile.ZipInfo(f"{RACINE}/{chemin}", DATE_ZIP), texte)
    return tampon.getvalue()


def main(argv=None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if len(argv) != 1:
        print("usage : python infra/superset/paquet.py <sortie.zip>", file=sys.stderr)
        return 2
    contenu = fichiers(charger())
    defauts = verifier(contenu)
    if defauts:
        print("\n".join(defauts), file=sys.stderr)
        return 2
    Path(argv[0]).write_bytes(zip_paquet(contenu))
    return 0


if __name__ == "__main__":
    sys.exit(main())
