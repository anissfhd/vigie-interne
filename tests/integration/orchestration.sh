#!/usr/bin/env bash
# Orchestration avec les vrais conteneurs : lanceur dans spark-lots, Airflow, PostgreSQL et MinIO.
# Vérifie que les DAG s'importent sans erreur, que le lanceur refuse une demande sans jeton, qu'un travail lancé par le
# client vigie.travail revient avec son code de sortie et un journal lisible, que l'historique survit au redémarrage
# de spark-lots, et qu'une exécution déclenchée dans Airflow passe par le lanceur.
# Les modules des travaux s'écrivent en parallèle : leur code (0, 2, 99, ou 1 si le module manque encore) n'est pas
# imposé ; seul compte qu'il revienne intact jusqu'à Airflow et à la ligne de commande.
# Lancé depuis la racine du dépôt après « ./vigie.sh initialiser » ; le workflow arrête et supprime tout ensuite.
set -euo pipefail
cd "$(dirname "$0")/../.."

etape() { echo "== $(date +%H:%M:%S) $*"; }
echouer() { echo "ECHEC : $*" >&2; exit 1; }
airflow() { ./vigie.sh compose exec -T airflow airflow "$@"; }
jeton=$(sed -n 's/^JETON_LANCEUR=//p' .env)  # jamais affiché
[ ${#jeton} -ge 32 ] || echouer "JETON_LANCEUR absent de .env"
reponse=$(mktemp)
sortie=$(mktemp)
appeler() { # <méthode> <chemin> [jeton] [corps JSON] : affiche le code HTTP ; le corps reçu est dans $reponse
  local options=(-s -o "$reponse" -w '%{http_code}' -X "$1")
  [ -z "${3-}" ] || options+=(-H "Authorization: Bearer $3")
  [ -z "${4-}" ] || options+=(-H 'Content-Type: application/json' --data-binary "$4")
  curl "${options[@]}" "http://127.0.0.1:8070$2" || true
}
attendu() { # <code attendu> <code reçu> <ce qui est vérifié>
  [ "$1" = "$2" ] || { cat "$reponse" >&2; echouer "$3 : HTTP $2 au lieu de $1"; }
  echo "ok : $3 (HTTP $2)"
}
champ() { python3 -c 'import json, sys; d = json.load(sys.stdin); print(eval(sys.argv[1], {}, {"d": d}))' "$1" < "$reponse"; }
etat_execution() { # <dag> <run_id> : état de l'exécution, vide si elle n'existe pas encore
  airflow dags list-runs -d "$1" -o json 2>/dev/null | python3 -c '
import json, sys
texte = sys.stdin.read()
try:
    lignes = json.loads(texte[texte.index("["):])
except ValueError:
    lignes = []
print(next((l["state"] for l in lignes if l.get("run_id") == sys.argv[1]), ""))' "$2"
}

etape "images vigie-spark et vigie-outils"
./vigie.sh compose build spark-lots outils
mkdir -p donnees preuves/mesures
chmod -R a+rwX donnees preuves 2>/dev/null || true  # les conteneurs tournent sous un autre utilisateur ; leurs fichiers restent les leurs

etape "PostgreSQL, MinIO, spark-lots (lanceur) et Airflow"
./vigie.sh compose up -d --wait postgres spark-lots airflow

etape "lanceur : santé sans jeton, refus sans jeton ou avec un faux"
attendu 200 "$(appeler GET /sante)" "santé"
[ "$(champ 'd["etat"]')" = ok ] || echouer "lanceur pas prêt"
attendu 401 "$(appeler POST /travaux '' '{"travail": "porte"}')" "demande sans jeton refusée"
attendu 401 "$(appeler POST /travaux "faux-$jeton" '{"travail": "porte"}')" "demande avec un faux jeton refusée"
attendu 401 "$(appeler GET /travaux)" "historique sans jeton refusé"
attendu 404 "$(appeler POST /travaux "$jeton" '{"travail": "inconnu"}')" "travail hors du catalogue refusé"
attendu 400 "$(appeler POST /travaux "$jeton" '{"travail": "porte", "parametres": {"reglage": "v1; id"}}')" \
  "valeur hors de l'expression du catalogue refusée"
attendu 400 "$(appeler POST /travaux "$jeton" '{"travail": "bronze", "parametres": {"pirate": "1"}}')" \
  "paramètre hors du catalogue refusé"
attendu 200 "$(appeler GET /catalogue "$jeton")" "catalogue"
[ "$(champ 'len(d["travaux"])')" = "$(python3 -c 'import json; print(len(json.load(open("conf/travaux.json"))["travaux"]))')" ] \
  || echouer "le lanceur ne lit pas conf/travaux.json"
attendu 200 "$(appeler GET '/travaux?derniers=5' "$jeton")" "historique avec le jeton"
[ "$(champ 'len(d["travaux"])')" = 0 ] || echouer "un travail a été lancé malgré les refus"

etape "travail porte par le client vigie.travail (image outils), comme ./vigie.sh travail"
set +e
./vigie.sh compose run --rm -T outils python -m vigie.travail porte --reglage v1 > "$sortie" 2>&1
code=$?
set -e
cat "$sortie"
attendu 200 "$(appeler GET '/travaux?derniers=1' "$jeton")" "dernier travail"
ident=$(champ 'd["travaux"][0]["id"]')
[ "$(champ 'd["travaux"][0]["cle"].startswith("manuel|porte|")')" = True ] || echouer "clé d'un lancement à la main attendue"
[ "$(champ 'd["travaux"][0]["etat"] != "en_cours"')" = True ] || echouer "le client a rendu la main avant la fin"
code_lanceur=$(champ 'd["travaux"][0]["code_retour"]')
[ "$code" = "$code_lanceur" ] || echouer "code rendu par le client ($code) différent de celui du lanceur ($code_lanceur)"
echo "ok : code du travail rendu intact : $code"
grep -q "\[lanceur\] .* début du travail porte (id $ident) : python -m vigie.traitements.porte --reglage=v1" "$sortie" \
  || echouer "début du journal absent de la sortie du client"
grep -q "\[lanceur\] .* fin du travail porte : code $code" "$sortie" || echouer "fin du journal absente"
grep -q "== travail porte ($ident) : .*code $code" "$sortie" || echouer "résumé absent"
attendu 200 "$(appeler GET "/travaux/$ident/journal?derniers=50" "$jeton")" "journal du travail"
grep -q "fin du travail porte : code $code" "$reponse" || echouer "journal illisible par HTTP"

etape "redémarrage de spark-lots : l'historique reste"
./vigie.sh compose restart spark-lots
for _ in $(seq 90); do [ "$(appeler GET /sante)" = 200 ] && break; sleep 2; done
attendu 200 "$(appeler GET /sante)" "lanceur relancé"
attendu 200 "$(appeler GET "/travaux/$ident" "$jeton")" "travail retrouvé après redémarrage"
[ "$(champ 'd["code_retour"]')" = "$code" ] || echouer "historique changé par le redémarrage"
attendu 200 "$(appeler GET "/travaux/$ident/journal?derniers=5" "$jeton")" "journal retrouvé après redémarrage"

etape "Airflow : réserve spark, aucune erreur d'import, DAG présents"
airflow pools get spark
erreurs=$(airflow dags list-import-errors 2>&1) || { echo "$erreurs"; echouer "erreurs d'import dans les DAG"; }
echo "$erreurs"
if grep -q 'dags/.*\.py' <<< "$erreurs"; then echouer "erreurs d'import dans les DAG"; fi
./vigie.sh compose exec -T airflow python -c '
from airflow.models.dagbag import DagBag
sac = DagBag(include_examples=False)
print("DAG lus :", ", ".join(sorted(sac.dag_ids)))
for fichier, erreur in sac.import_errors.items():
    print("erreur dans", fichier, ":", erreur)
raise SystemExit(1 if sac.import_errors else 0)' || echouer "erreurs d'import vues par DagBag"
liste=$(airflow dags list 2>&1)
echo "$liste"
for dag in vigie_quotidien vigie_entrainement vigie_evaluation vigie_rejeu vigie_bascule; do
  grep -qw "$dag" <<< "$liste" || echouer "DAG absent : $dag"
done
prealables=$(airflow tasks test vigie_quotidien verifier_prealables 2026-12-21 2>&1) \
  || { echo "$prealables"; echouer "verifier_prealables en échec depuis Airflow"; }
grep -q "lanceur prêt" <<< "$prealables" || { echo "$prealables"; echouer "réponse du lanceur absente"; }
echo "ok : Airflow joint le lanceur avec le jeton"

etape "Airflow : exécution réelle de vigie_bascule (vers v1), par le planificateur et le lanceur"
for _ in $(seq 60); do
  airflow dags trigger vigie_bascule -r essai_integration -c '{"vers": "v1"}' > /dev/null 2>&1 && break
  sleep 3  # le DAG doit d'abord être lu par le planificateur
done
# On attend la fin de la tâche bascule seulement : si le travail réussit (modules écrits), la publication qui suit
# peut prendre ses reprises, sans rien apprendre de plus sur l'orchestration.
etat_tache=""
for _ in $(seq 100); do
  etat_tache=$(airflow tasks state vigie_bascule bascule essai_integration 2>/dev/null | tail -n 1 || true)
  case $etat_tache in success | failed | skipped | upstream_failed) break ;; esac
  sleep 3
done
echo "tâche bascule : ${etat_tache:-introuvable}"
case $etat_tache in success | failed | skipped) ;; *) echouer "tâche bascule non terminée ($etat_tache)" ;; esac
[ "$(airflow tasks state vigie_bascule verifier_prealables essai_integration 2>/dev/null | tail -n 1)" = success ] \
  || echouer "verifier_prealables n'a pas réussi dans le planificateur"
if [ "$etat_tache" = failed ]; then  # le gardien doit mettre l'exécution en échec
  etat_dag=""
  for _ in $(seq 60); do
    etat_dag=$(etat_execution vigie_bascule essai_integration || true)
    case $etat_dag in success | failed) break ;; esac
    sleep 3
  done
  echo "exécution essai_integration : ${etat_dag:-introuvable}"
  [ "$etat_dag" = failed ] || echouer "un échec n'a pas mis l'exécution en échec"
fi
attendu 200 "$(appeler GET '/travaux?derniers=20' "$jeton")" "historique après l'exécution"
etat_lanceur=$(champ '[t["etat"] for t in d["travaux"] if t["cle"] == "vigie_bascule|bascule|essai_integration"][0]')
echo "tâche bascule : $etat_tache ; travail dans le lanceur : $etat_lanceur"
case $etat_lanceur/$etat_tache in
  reussi/success | rien_de_nouveau/skipped | echoue/failed | expire/failed) ;;
  *) echouer "issue Airflow ($etat_tache) incohérente avec le lanceur ($etat_lanceur)" ;;
esac
journal_tache=$(./vigie.sh compose exec -T airflow bash -c \
  'cat /opt/airflow/logs/dag_id=vigie_bascule/run_id=essai_integration/task_id=bascule/attempt=1.log')
grep -q "accepté par le lanceur" <<< "$journal_tache" || { echo "$journal_tache"; echouer "demande absente du journal"; }
grep -q "\[lanceur\] .* fin du travail bascule" <<< "$journal_tache" \
  || { echo "$journal_tache"; echouer "journal du travail non recopié dans Airflow"; }
echo "ok : journal du travail recopié dans celui de la tâche"

etape "terminé"
