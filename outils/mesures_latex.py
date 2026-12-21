"""Produit latex/commun/mesures.tex à partir des mesures relevées pendant les exécutions réelles.

Chaque étape de la plateforme dépose un fichier preuves/mesures/<etape>.json, par exemple :
    {"lignes_silver": 1705820,
     "auc_pr_test": {"valeur": 0.41237, "decimales": 3},
     "taux_positifs": {"valeur": 0.00175, "pourcent": true, "decimales": 3},
     "latence": {"valeur": 4.2, "decimales": 1, "unite": "s"}}
Le rapport et la présentation affichent ces valeurs avec \\mesure{cle} : aucune n'est recopiée à la main.
Les fichiers et les clés du jeu d'essai (essai_<etape>.json, chaine_essai.json, clés essai_...) sont écartés, avec un
avertissement : un chiffre du jeu fictif n'entre jamais dans le rapport.
"""
from __future__ import annotations

import json
import math
import sys
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
SPECIAUX = {
    "\\": r"\textbackslash{}", "&": r"\&", "%": r"\%", "$": r"\$", "#": r"\#", "_": r"\_",
    "{": r"\{", "}": r"\}", "~": r"\textasciitilde{}", "^": r"\textasciicircum{}",
}


def echapper(texte: str) -> str:
    return "".join(SPECIAUX.get(c, c) for c in texte)


def formater(mesure) -> str:
    """Rend le code LaTeX d'une mesure : texte, nombre seul, ou dictionnaire valeur/decimales/unite/pourcent."""
    if isinstance(mesure, str):
        return echapper(mesure)
    details = mesure if isinstance(mesure, dict) else {"valeur": mesure}
    valeur = details["valeur"]
    if isinstance(valeur, bool) or not isinstance(valeur, (int, float)) or not math.isfinite(valeur):
        raise ValueError(f"nombre attendu, reçu {valeur!r}")
    if details.get("pourcent"):
        valeur *= 100
    decimales = details.get("decimales", 0 if isinstance(valeur, int) else 2)
    nombre = rf"\num{{{valeur:.{decimales}f}}}"
    if details.get("pourcent"):
        return nombre + r"~\%"
    return nombre + (f"~{echapper(details['unite'])}" if details.get("unite") else "")


def du_jeu_essai(nom: str) -> bool:
    """Nom de fichier ou clé du jeu d'essai : « essai » est l'un des mots séparés par « _ » (essai_bronze,
    chaine_essai_duree_totale_s). config.ecrire_mesures et la chaîne nomment ainsi tout ce que produit ce jeu."""
    return "essai" in nom.split("_")


def charger(dossier: Path, ecartes: list[str] | None = None) -> dict[str, object]:
    """Réunit les mesures. Une clé présente dans deux fichiers est une erreur : on ne saurait pas laquelle croire.

    Les fichiers et les clés du jeu d'essai sont écartés ; leurs noms sont ajoutés à `ecartes`."""
    mesures: dict[str, object] = {}
    origine: dict[str, str] = {}
    ecartes = [] if ecartes is None else ecartes
    for fichier in sorted(dossier.glob("*.json")):
        if du_jeu_essai(fichier.stem):
            ecartes.append(fichier.name)
            continue
        for cle, mesure in json.loads(fichier.read_text(encoding="utf-8")).items():
            if du_jeu_essai(cle):
                ecartes.append(f"{fichier.name} : {cle}")
                continue
            if cle in mesures:
                raise ValueError(f"mesure « {cle} » présente dans {origine[cle]} et dans {fichier.name}")
            mesures[cle], origine[cle] = mesure, fichier.name
    return mesures


def avec_unite(cle: str, mesure):
    """Une durée en secondes notée en nombre seul (clé en _duree_s) s'affiche comme les autres durées : une décimale
    et l'unité « s ». Les nombres seuls des autres clés gardent leur format."""
    if cle.endswith("_duree_s") and isinstance(mesure, float):
        return {"valeur": mesure, "decimales": 1, "unite": "s"}
    return mesure


def produire(mesures: dict[str, object]) -> str:
    lignes = ["% Fichier généré par outils/mesures_latex.py : ne pas modifier à la main."]
    lignes += [rf"\definirmesure{{{cle}}}{{{formater(avec_unite(cle, mesures[cle]))}}}" for cle in sorted(mesures)]
    return "\n".join(lignes) + "\n"


if __name__ == "__main__":
    ecartes: list[str] = []
    toutes = charger(RACINE / "preuves" / "mesures", ecartes)
    if ecartes:
        print(f"ATTENTION : {len(ecartes)} fichiers ou clés du jeu d'essai écartés, jamais dans le rapport : "
              + ", ".join(ecartes[:20]) + (" ..." if len(ecartes) > 20 else ""), file=sys.stderr)
    if not toutes:
        sys.exit("Aucune mesure dans preuves/mesures : exécuter d'abord la plateforme.")
    sortie = RACINE / "latex" / "commun" / "mesures.tex"
    sortie.write_text(produire(toutes), encoding="utf-8", newline="\n")
    print(f"{len(toutes)} mesures écrites dans {sortie.relative_to(RACINE)}")
