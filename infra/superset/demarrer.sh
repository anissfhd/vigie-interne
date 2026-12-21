#!/bin/bash
# Démarrage du conteneur Superset : schéma de sa base, droits de base, administrateur, tableaux, puis serveur web.
# Chaque étape se relance sans dommage ; une erreur arrête le conteneur (le contrôle de santé ne passe jamais au vert).
set -euo pipefail
superset db upgrade
superset init
python /app/vigie/initialiser.py
exec /usr/bin/run-server.sh
