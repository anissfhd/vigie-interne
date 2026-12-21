#!/usr/bin/env bash
# Sources avec les vrais conteneurs (PostgreSQL, Kafka, Kafka Connect et Debezium) et le jeu fictif :
# amorçage deux fois, copie initiale et modification portées par Debezium sans les colonnes exclues, rejeu jusqu'à une
# date avec la vraie barrière CDC (garantie G1), puis effacement d'un employé.
# Lancé depuis la racine du dépôt après « ./vigie.sh initialiser » ; le workflow arrête et supprime tout ensuite.
# Attention : donnees/essai est recréé (jeu fictif seulement).
set -euo pipefail
cd "$(dirname "$0")/../.."

etape() { echo "== $(date +%H:%M:%S) $*"; }
outils() { ./vigie.sh compose run --rm -T -e VIGIE_JEU=essai -v "$PWD/tests:/opt/vigie/tests:ro" outils "$@"; }

etape "image outils et services"
./vigie.sh compose build outils
./vigie.sh compose up -d --wait postgres kafka connect

etape "jeu fictif préparé dans donnees/essai (bibliothèque standard seule)"
rm -rf donnees/essai
PYTHONPATH=src python3 -m vigie.sources.jeu_essai --sortie donnees/essai --conf conf/essai.json
PYTHONPATH=src python3 -m vigie.sources.preparer --brut donnees/essai/brut --sortie donnees/essai/prepare --conf donnees/essai/conf.json
mkdir -p preuves/mesures
chmod -R a+rwX donnees preuves 2>/dev/null || true  # le conteneur outils tourne sous un autre utilisateur ; ses fichiers restent les siens

etape "amorçage, puis relance qui ne change rien"
outils python -m vigie.sources.amorcer
second=$(outils python -m vigie.sources.amorcer)
echo "$second"
grep -q "coffre : 0 clé(s) créée(s)" <<< "$second"
grep -q "état RH initial : 0 ligne(s) écrite(s)" <<< "$second"
grep -q "déjà installé avec la même configuration" <<< "$second"

etape "Debezium : copie initiale et modification, sans les colonnes exclues"
outils python /opt/vigie/tests/integration/sources_verifier.py cdc

etape "rejeu jusqu'au 2010-02-15, avec la barrière CDC"
outils python -m vigie.sources.rejeu --jusqu-au 2010-02-15
outils python /opt/vigie/tests/integration/sources_verifier.py rejeu 2010-02-15T00:00:00

etape "effacement d'un employé"
outils python -m vigie.sources.effacer --employe EMP0005 --demande DEM-INTEGRATION-1
outils python /opt/vigie/tests/integration/sources_verifier.py effacement EMP0005
relance=$(outils python -m vigie.sources.effacer --employe EMP0005 --demande DEM-INTEGRATION-1)
echo "$relance"
grep -q "déjà enregistrée" <<< "$relance"

etape "terminé"
