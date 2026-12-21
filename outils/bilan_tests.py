"""Bilan chiffré des tests lancés par .github/workflows/tests.yml, pour le rapport (clés tests_*).

    python outils/bilan_tests.py lire <sortie unittest>...   un JSON d'une ligne : total, réussis, ignorés, en échec
    python outils/bilan_tests.py fusionner                    tests.json à partir des variables PYTHON, SPARK et SCRIPTS

« lire » additionne les blocs « Ran N tests » de la sortie de unittest (un bloc par fichier pour les tests Spark).
« fusionner » réunit les bilans des trois tâches du workflow, passés par leurs sorties (outputs), en un fichier de
mesures que outils/mesures_latex.py sait lire. Aucune donnée : seulement des nombres de tests.
"""
from __future__ import annotations

import json
import os
import re
import sys
from pathlib import Path

LANCES = re.compile(r"^Ran (\d+) tests? in ", re.M)
RESULTAT = re.compile(r"^(OK|FAILED)(?: \((.*)\))?\s*$", re.M)


def lire(textes: list[str]) -> dict[str, int]:
    """Additionne les blocs de résultat de unittest. Un fichier qui plante avant son bilan compte un échec."""
    bilan = {"total": 0, "reussis": 0, "ignores": 0, "echecs": 0, "fichiers_sans_bilan": 0}
    for texte in textes:
        lances = [int(n) for n in LANCES.findall(texte)]
        resultats = RESULTAT.findall(texte)
        if len(resultats) < len(lances) or not lances:
            bilan["fichiers_sans_bilan"] += 1
        for nombre, (_, details) in zip(lances, resultats):
            compte = {cle: int(valeur) for cle, valeur in re.findall(r"(\w+)=(\d+)", details or "")}
            echecs = compte.get("failures", 0) + compte.get("errors", 0) + compte.get("unexpected_successes", 0)
            ignores = compte.get("skipped", 0) + compte.get("expected_failures", 0)
            bilan["total"] += nombre
            bilan["echecs"] += echecs
            bilan["ignores"] += ignores
            bilan["reussis"] += nombre - echecs - ignores
    return bilan


def decouper(texte: str) -> list[str]:
    """Une sortie qui contient plusieurs fichiers de tests Spark : un morceau par « Ran N tests »."""
    morceaux, debut = [], 0
    for trouve in RESULTAT.finditer(texte):
        morceaux.append(texte[debut:trouve.end()])
        debut = trouve.end()
    reste = texte[debut:]
    if reste.strip() and "Traceback" in reste:
        morceaux.append(reste)  # un fichier arrêté avant son bilan
    return morceaux or [texte]


def fusionner(environ=os.environ) -> dict:
    groupes = {nom: json.loads(environ.get(nom.upper()) or "{}") for nom in ("python", "spark")}
    scripts = json.loads(environ.get("SCRIPTS") or "{}")
    mesures = {
        "tests_nb_total": sum(g.get("total", 0) for g in groupes.values()),
        "tests_nb_reussis": sum(g.get("reussis", 0) for g in groupes.values()),
        "tests_nb_ignores": sum(g.get("ignores", 0) for g in groupes.values()),
        "tests_nb_echecs": sum(g.get("echecs", 0) + g.get("fichiers_sans_bilan", 0) for g in groupes.values()),
        "tests_python_nb": groupes["python"].get("total", 0),
        "tests_spark_nb": groupes["spark"].get("total", 0),
        "tests_scripts_nb": scripts.get("total", 0),
        "tests_scripts_reussis": scripts.get("reussis", 0),
    }
    if environ.get("GITHUB_RUN_ID"):
        mesures["tests_execution"] = environ["GITHUB_RUN_ID"]
    if environ.get("GITHUB_SHA"):
        mesures["tests_commit"] = environ["GITHUB_SHA"][:7]
    return mesures


def main(argv: list[str]) -> int:
    if len(argv) >= 2 and argv[0] == "lire":
        textes = [Path(f).read_text(encoding="utf-8", errors="replace") for f in argv[1:] if Path(f).exists()]
        print(json.dumps(lire([m for t in textes for m in decouper(t)]), separators=(",", ":")))
        return 0
    if argv == ["fusionner"]:
        print(json.dumps(fusionner(), ensure_ascii=False, indent=1, sort_keys=True))
        return 0
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
