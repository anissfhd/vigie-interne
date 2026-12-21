#!/usr/bin/env bash
# Essai d'intégration de la restitution : promtool, exportateur, Prometheus, Grafana et Superset, avec quelques lignes
# fictives dans analytics. Lancé depuis la racine du dépôt après « ./vigie.sh initialiser » ; le workflow fait down -v.
set -euo pipefail
cd "$(dirname "$0")/../.."
debut=$(date +%s)
etape() { echo "== $(($(date +%s) - debut)) s : $*"; }

etape "configuration et règles de Prometheus (promtool, image de compose.yaml)"
image=$(sed -n 's/^ *image: *\(prom\/prometheus:[^ ]*\).*/\1/p' compose.yaml | head -n 1)
[ -n "$image" ] || { echo "image de Prometheus introuvable dans compose.yaml" >&2; exit 1; }
promtool() { docker run --rm -v "$PWD/infra/prometheus:/etc/prometheus:ro" --entrypoint promtool "$image" "$@"; }
promtool check config /etc/prometheus/prometheus.yml
promtool check rules /etc/prometheus/regles.yml
promtool test rules /etc/prometheus/regles_test.yml

etape "construction des images outils et superset"
./vigie.sh compose build outils superset

etape "démarrage de postgres, prometheus, grafana, superset et outils"
./vigie.sh compose up -d --wait postgres prometheus grafana superset outils

etape "lignes fictives dans analytics, écrites par vigie_traitements"
./vigie.sh compose exec -T postgres psql -v ON_ERROR_STOP=1 -q -U vigie_traitements -d analytics \
  < tests/integration/restitution_donnees.sql

etape "vérifications par les API de Prometheus, Grafana et Superset"
set -a
# shellcheck disable=SC1091
. ./.env
set +a
./vigie.sh compose run --rm --no-deps -e ADMIN_WEB -e MDP_GRAFANA_WEB -e MDP_SUPERSET_WEB \
  -v "$PWD/tests:/opt/vigie/tests:ro" -v "$PWD/infra/superset:/opt/vigie/infra/superset:ro" \
  outils python /opt/vigie/tests/integration/restitution_verifier.py

etape "journal de démarrage de Superset"
./vigie.sh compose logs superset | grep 'superset :' || true
etape "fin"
