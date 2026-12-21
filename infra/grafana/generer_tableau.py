"""Construit tableaux/vigie-sante.json (tableau de bord Grafana) à partir de panneaux.yml.

    python infra/grafana/generer_tableau.py            réécrit le fichier JSON
    python infra/grafana/generer_tableau.py --verifier  échoue si le fichier JSON n'est plus à jour

Le JSON est versionné, car Grafana le lit tel quel au démarrage (provisionnement par fichier). Un test vérifie qu'il
correspond toujours à panneaux.yml : on ne modifie que le YAML, plus court et plus lisible.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import yaml

DOSSIER = Path(__file__).resolve().parent
SOURCE = {"type": "prometheus", "uid": "prometheus"}   # même uid que provisioning/datasources/prometheus.yml
LARGEUR = 24                                            # colonnes de la grille de Grafana


def requete(numero: int, r: dict) -> dict:
    instantanee = bool(r.get("instantanee"))
    cible = {"refId": chr(ord("A") + numero), "datasource": SOURCE, "expr": r["expr"], "instant": instantanee,
             "range": not instantanee, "format": r.get("format", "time_series")}
    if r.get("legende"):
        cible["legendFormat"] = r["legende"]
    return cible


def options(p: dict) -> dict:
    """Réglages d'affichage propres à chaque type de panneau."""
    reduction = {"calcs": ["lastNotNull"], "fields": "", "values": False}
    if p["type"] == "stat":
        return {"reduceOptions": reduction, "colorMode": "value", "graphMode": "area", "justifyMode": "auto",
                "orientation": "auto", "textMode": p.get("texte", "auto"), "wideLayout": True}
    if p["type"] == "bargauge":
        return {"reduceOptions": reduction, "orientation": "horizontal", "displayMode": "basic", "showUnfilled": True,
                "valueMode": "color", "namePlacement": "left"}
    if p["type"] == "table":
        return {"showHeader": True, "cellHeight": "sm"}
    return {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
            "tooltip": {"mode": "multi", "sort": "desc"}}


def champs(p: dict) -> dict:
    defauts = {"unit": p["unite"]}
    if p.get("correspondances"):
        defauts["mappings"] = [{"type": "value", "options": {
            valeur: {"text": texte, "index": i} for i, (valeur, texte) in enumerate(p["correspondances"].items())}}]
        defauts["thresholds"] = {"mode": "absolute", "steps": [{"color": "red", "value": None}, {"color": "green", "value": 1}]}
    return {"defaults": defauts, "overrides": []}


def disposer(panneaux: list[dict]) -> list[dict]:
    """Une ligne de six indicateurs (4 colonnes chacun), puis des graphiques deux par ligne, le tableau en dernier."""
    positions, x, y = [], 0, 0
    for p in panneaux:
        largeur, hauteur = (4, 4) if p["type"] == "stat" and len(positions) < 6 else (12, 8)
        if p["type"] == "table":
            largeur = LARGEUR
        if x + largeur > LARGEUR:
            x, y = 0, y + hauteur_ligne
        positions.append({"h": hauteur, "w": largeur, "x": x, "y": y})
        hauteur_ligne = hauteur
        x += largeur
    return positions


def tableau(definition: dict) -> dict:
    panneaux = definition["panneaux"]
    sortie = []
    for numero, (p, position) in enumerate(zip(panneaux, disposer(panneaux)), 1):
        sortie.append({"id": numero, "type": p["type"], "title": p["titre"], "description": p["description"],
                       "datasource": SOURCE, "gridPos": position, "fieldConfig": champs(p), "options": options(p),
                       "targets": [requete(i, r) for i, r in enumerate(p["requetes"])]})
    return {"uid": definition["uid"], "title": definition["titre"], "tags": ["vigie"], "timezone": "browser",
            "editable": False, "graphTooltip": 1, "refresh": "30s", "schemaVersion": 39, "version": 1,
            "time": {"from": "now-6h", "to": "now"}, "templating": {"list": []}, "annotations": {"list": []},
            "panels": sortie}


def texte(definition: dict) -> str:
    return json.dumps(tableau(definition), ensure_ascii=False, indent=2) + "\n"


def main(argv=None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    definition = yaml.safe_load((DOSSIER / "panneaux.yml").read_text(encoding="utf-8"))
    cible = DOSSIER / "tableaux" / f"{definition['uid']}.json"
    attendu = texte(definition)
    if "--verifier" in argv:
        if not cible.exists() or cible.read_text(encoding="utf-8") != attendu:
            print(f"{cible} n'est plus à jour : lancer python infra/grafana/generer_tableau.py", file=sys.stderr)
            return 2
        return 0
    cible.write_text(attendu, encoding="utf-8", newline="\n")
    print(f"{cible} écrit : {len(definition['panneaux'])} panneaux")
    return 0


if __name__ == "__main__":
    sys.exit(main())
