"""Faux travail Spark pour les essais du lanceur : écrit quelques lignes, attend si on le demande, rend le code voulu.

    python -m orchestration_faux_travail --code 2 --texte "bonjour" --attendre signal --dormir 0.5

`--attendre nom` attend que le fichier FAUX_DOSSIER/nom existe (30 s au plus) : l'essai décide quand le travail finit.
"""
import argparse
import os
import sys
import time
from pathlib import Path


def main(argv=None) -> int:
    lecteur = argparse.ArgumentParser()
    lecteur.add_argument("--code", type=int, default=0)
    lecteur.add_argument("--texte", default="")
    lecteur.add_argument("--attendre", default="")
    lecteur.add_argument("--dormir", type=float, default=0.0)
    lecteur.add_argument("--derogation", default="")
    lecteur.add_argument("--reglage", default="")
    args = lecteur.parse_args(argv)
    print("faux travail : début, réglage", args.reglage or "en service", flush=True)
    print("texte reçu :", args.texte, flush=True)
    print("dérogation reçue :", args.derogation or "aucune", flush=True)
    print("jeton visible :", "oui" if "JETON_LANCEUR" in os.environ else "non", flush=True)
    if args.attendre:
        signal = Path(os.environ["FAUX_DOSSIER"], args.attendre)
        fin = time.monotonic() + 30
        while not signal.exists() and time.monotonic() < fin:
            time.sleep(0.02)
    time.sleep(args.dormir)
    print("faux travail : fin, code", args.code, flush=True)
    return args.code


if __name__ == "__main__":
    sys.exit(main())
