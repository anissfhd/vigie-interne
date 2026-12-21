#!/usr/bin/env bash
# Commandes du projet, pour Linux, Codespaces et Git Bash. Sous PowerShell : .\vigie.cmd
set -euo pipefail
cd "$(dirname "$0")"
export MSYS_NO_PATHCONV=1 # Git Bash ne doit pas transformer les chemins des conteneurs
groupes="collecte lots orchestration demo restitution complet"

refuser() { echo "ERREUR : $*" >&2; exit 1; }
mode_actif() { if [ -f .vigie_mode ]; then head -n 1 .vigie_mode | tr -d '\r\n'; else printf leger; fi; }
composer() {
  [ -f .env ] || refuser ".env absent : lancer d'abord « ./vigie.sh initialiser »"
  docker compose --env-file .env --env-file "modes/$(mode_actif).env" "$@"
}
dans_outils() { composer --profile '*' exec -T outils python -m "$@"; }

initialiser() { # crée .env avec des secrets au hasard ; ne remplace jamais un .env existant
  mkdir -p donnees preuves/mesures
  if [ -f .env ]; then echo ".env existe déjà : rien de changé."; return; fi
  local ligne
  # .env.nouveau porte déjà tous les secrets : effacé si son écriture ou son renommage échoue, comme dans vigie.ps1.
  (
    umask 077
    trap 'rm -f .env.nouveau' EXIT # écriture interrompue (set -e) : pas de fichier de secrets à moitié écrit
    while IFS= read -r ligne || [ -n "$ligne" ]; do
      ligne=${ligne%$'\r'}
      case $ligne in
        CLE_FERNET_AIRFLOW=) echo "$ligne$(head -c 32 /dev/urandom | base64 | tr -d '\r\n' | tr '+/' '-_')" ;;
        CLE_POSTES= | CLE_REGISTRE=) echo "$ligne$(od -An -N32 -tx1 /dev/urandom | tr -d ' \r\n')" ;;
        [A-Z]*=) echo "$ligne$(od -An -N24 -tx1 /dev/urandom | tr -d ' \r\n')" ;;
        *) echo "$ligne" ;;
      esac
    done < .env.exemple > .env.nouveau
    trap - EXIT
  )
  mv .env.nouveau .env || { rm -f .env.nouveau; refuser ".env non créé : .env.nouveau n'a pas pu être renommé"; }
  echo ".env créé. Ne jamais le mettre dans Git."
}

demarrer() { # <mode> <groupe> : arrête les services hors du groupe, démarre les autres et attend qu'ils soient prêts
  local mode=${1:-} groupe=${2:-} minimum memoire voulus s en_trop=()
  [ -f "modes/$mode.env" ] || refuser "mode attendu : leger ou complet"
  case " $groupes " in *" ${groupe:-?} "*) ;; *) refuser "groupe attendu : $groupes" ;; esac
  [ "$mode/$groupe" != leger/complet ] || refuser "le groupe complet demande le mode complet"
  minimum=$(sed -n 's/^MEMOIRE_MIN_MO=//p' "modes/$mode.env" | tr -d '\r')
  memoire=$(($(docker info --format '{{.MemTotal}}' | tr -d '\r') / 1000000))
  [ "$memoire" -ge "$minimum" ] || refuser "Docker a $memoire Mo de mémoire ; le mode $mode en demande $minimum"
  echo "$mode" > .vigie_mode
  voulus=$(composer --profile "$groupe" config --services | tr -d '\r')
  for s in $(composer --profile '*' ps --services | tr -d '\r'); do grep -qxF "$s" <<< "$voulus" || en_trop+=("$s"); done
  [ ${#en_trop[@]} -eq 0 ] || composer --profile '*' stop "${en_trop[@]}"
  composer --profile "$groupe" up -d --wait
  dans_outils vigie.sources.amorcer
}

commande=${1:-aide}
[ $# -eq 0 ] || shift
case $commande in
  initialiser) initialiser ;;
  construire) composer --profile '*' build ;;
  demarrer) demarrer "$@" ;;
  arreter) composer --profile '*' stop ;;
  etat) composer --profile '*' ps -a; docker stats --no-stream ;;
  outil) dans_outils "$@" ;;
  travail) dans_outils vigie.travail "$@" ;;
  journal) composer --profile '*' logs --tail 200 "$@" ;;
  compose) composer --profile '*' "$@" ;;
  *) sed -n 's/^  //; /^$/d; p' <<'AIDE'
  initialiser                 créer .env (secrets au hasard) et les dossiers
  construire                  construire les images du projet
  demarrer <mode> <groupe>    mode : leger ou complet ; groupe : collecte, lots, orchestration, demo, restitution, complet
  travail <nom> [param=val]   lancer un travail Spark, comme le fait Airflow
  outil <module> [options]    lancer un programme des sources, par exemple : outil vigie.sources.rejeu
  etat | journal <service> | arreter
AIDE
  ;;
esac
