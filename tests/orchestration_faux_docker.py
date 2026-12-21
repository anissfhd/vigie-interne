"""Faux « docker » pour essayer vigie.ps1 sans Docker : note chaque appel et rend ce que l'essai a prévu.

Variables lues : FAUX_ETAT (fichier JSON des appels), FAUX_MEM (mémoire de « docker info »), FAUX_SERVICES (services du
groupe, séparés par des virgules), FAUX_ACTIFS (services en marche), FAUX_CODE (code rendu par « compose exec »).
"""
import json
import os
import sys
from pathlib import Path


def main() -> int:
    etat_fichier = Path(os.environ["FAUX_ETAT"])
    etat = json.loads(etat_fichier.read_text(encoding="utf-8")) if etat_fichier.exists() else {"appels": []}
    arguments = sys.argv[1:]
    etat["appels"].append({"args": arguments, "dossier": os.getcwd()})
    etat_fichier.write_text(json.dumps(etat, ensure_ascii=False), encoding="utf-8")
    if arguments[:1] == ["info"]:
        print(os.environ.get("FAUX_MEM", "8000000000"))
        return 0
    if arguments[:1] != ["compose"]:
        return 0
    reste = arguments[1:]
    while reste and reste[0] in ("--env-file", "--profile"):
        if reste[0] == "--env-file" and Path(reste[1]).read_bytes().startswith(b"\xef\xbb\xbf"):
            print(f"BOM dans {reste[1]}", file=sys.stderr)
            return 15
        reste = reste[2:]
    if reste[:2] == ["config", "--services"]:
        print("\n".join(filter(None, os.environ.get("FAUX_SERVICES", "").split(","))))
    elif reste[:2] == ["ps", "--services"]:
        print("\n".join(filter(None, os.environ.get("FAUX_ACTIFS", "").split(","))))
    elif reste[:1] == ["exec"]:
        print("[exec] " + " ".join(reste))
        return int(os.environ.get("FAUX_CODE", "0"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
