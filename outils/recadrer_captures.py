"""Recadre les captures d'écran pour le rapport et la présentation : seule la partie utile est gardée, pour qu'elle
s'affiche assez grand pour être lue. Les captures d'origine restent dans preuves/captures, intactes.

    python outils/recadrer_captures.py      (demande Pillow : pip install pillow)

Écrit preuves/captures/recadrees/<nom>.png. Un cadre se donne en pixels de la capture d'origine : gauche, haut,
droite, bas ; « bas » vaut None pour couper juste sous le dernier contenu (les lignes blanches du bas sont retirées).
Les cadres suivent la mise en page des interfaces prises par outils/captures.py (fenêtre de 1600 px de large) :
après une nouvelle exécution, regarder les images recadrées avant de compiler.
"""
from __future__ import annotations

import sys
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
CAPTURES = RACINE / "preuves" / "captures"
SORTIE = CAPTURES / "recadrees"
MARGE_BAS = 12  # px gardés sous le dernier contenu quand le bas est automatique
BLANC = 245  # au-dessus de ce niveau de gris, un pixel compte comme blanc

# capture d'origine -> [(nom de l'image recadrée, (gauche, haut, droite, bas))]
CADRES: dict[str, list[tuple[str, tuple[int, int, int, int | None]]]] = {
    # Spark : le tableau des requêtes continues ; le bas de la page est vide.
    "spark-flux.png": [("spark-flux.png", (0, 0, 1600, None))],
    # Prometheus pendant la panne : le groupe vigie_technique, l'alerte VigieFluxMuet, son expression et les deux premiers
    # flux (dans l'exécution finale, le premier attend encore sa minute de confirmation, le second est déclenché).
    "prometheus-alertes-panne.png": [("prometheus-alertes-panne.png", (0, 0, 1600, 850))],
    # MLflow : le modèle et ses versions 6 à 3, avec les alias candidat et champion ; sans la colonne vide de droite.
    "mlflow-modele.png": [("mlflow-modele.png", (0, 0, 1080, 1768))],
    # Airflow : l'exécution du DAG, la liste des tâches et le graphe ; sans le bas vide de la page.
    "airflow-vigie_quotidien-graph.png": [("airflow-vigie_quotidien-graph.png", (0, 0, 1600, 770))],
    # Grafana : tout le tableau sauf la dernière rangée (alertes techniques actives, vide à la fin de l'exécution) ; pour
    # la présentation, la rangée des indicateurs et la première rangée de courbes.
    "grafana-vigie-sante.png": [("grafana-sante.png", (0, 0, 1600, 1428)),
                                ("grafana-haut.png", (0, 0, 1600, 516))],
    # Superset (jeu fictif) : les deux premières rangées de « Pilotage », puis la partie « Examen des alertes ».
    "superset-vigieinterne.png": [("superset-pilotage.png", (0, 0, 1600, 1040)),
                                  ("superset-examen.png", (0, 1872, 1600, 2832))],
}


def bas_du_contenu(image) -> int:
    """Première ligne sous le dernier pixel non blanc, plus une petite marge."""
    gris = image.convert("L")
    largeur, hauteur = gris.size
    pixels = gris.load()
    for y in range(hauteur - 1, -1, -1):
        if any(pixels[x, y] < BLANC for x in range(0, largeur, 2)):
            return min(hauteur, y + 1 + MARGE_BAS)
    return hauteur


def recadrer(source: Path, cadre: tuple[int, int, int, int | None]):
    from PIL import Image

    image = Image.open(source)
    gauche, haut, droite, bas = cadre
    largeur, hauteur = image.size
    if bas is None:
        bas = bas_du_contenu(image)
    if not (0 <= gauche < droite <= largeur and 0 <= haut < bas <= hauteur):
        raise ValueError(f"cadre {cadre} hors de l'image {source.name} ({largeur} x {hauteur})")
    return image.crop((gauche, haut, droite, bas))


def main() -> int:
    SORTIE.mkdir(parents=True, exist_ok=True)
    manquantes = 0
    for nom, cibles in CADRES.items():
        source = CAPTURES / nom
        if not source.is_file():
            print(f"absente : {nom} (rien à recadrer)")
            manquantes += 1
            continue
        for cible, cadre in cibles:
            image = recadrer(source, cadre)
            image.save(SORTIE / cible, optimize=True)
            print(f"{nom} -> recadrees/{cible} ({image.size[0]} x {image.size[1]})")
    return 1 if manquantes == len(CADRES) else 0


if __name__ == "__main__":
    sys.exit(main())
