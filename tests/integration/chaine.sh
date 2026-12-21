#!/usr/bin/env bash
# Chaîne complète de VigieInterne sur une seule machine, dans l'ordre du jour de la démonstration (numéros de --jusqu-a) :
#   1. données : jeu fictif fabriqué, ou CERT r4.2 déjà téléchargé, préparé sur l'hôte ;
#   2. images : construction des images du projet ;
#   3. collecte : amorçage (topics, coffre, état RH, Debezium), rejeu de l'historique jusqu'au début du test ;
#   4. Airflow : vigie_quotidien (Bronze jusqu'à la publication), puis vigie_entrainement (modèle mis en service) ;
#   5. temps réel : le flux Spark lit la période de test rejouée, une menace simulée, un lot de messages défectueux,
#      puis une panne provoquée du flux ;
#   6. bilans de la panne et du lot défectueux, puis Airflow : vigie_quotidien sur toute la période, parité,
#      vigie_evaluation (seule lecture du test) et temps de réponse du cube ;
#   7. rejeu Kappa : vigie_rejeu avec le réglage v2, vigie_bascule, puis l'évaluation du réglage v2 ;
#   8. effacement d'un employé : destruction de sa clé, suppression portée par Debezium, travail effacement ;
#   9. restitution : Superset, Grafana, MLflow, captures d'écran, et tous les services ensemble si la machine le permet.
#
#     tests/integration/chaine.sh essai|cert [--jusqu-a <étape>]
#
# Lancé depuis la racine du dépôt après « ./vigie.sh initialiser ». Pour cert, les données brutes doivent être dans
# donnees/cert/brut (scripts/extraire_donnees.sh). Mode léger, un groupe de services à la fois (8 Go suffisent) ; sur une
# machine d'au moins 15 Go, Spark reçoit plus de coeurs et de mémoire, et l'étape 9 démarre tous les services ensemble.
# Le journal ne cite aucune valeur du jeu : des étapes, des durées et des totaux. Chaque étape écrit sa durée dans
# preuves/mesures/chaine_<jeu>.json.
set -euo pipefail
cd "$(dirname "$0")/../.."

JEU=${1:-}
case $JEU in essai | cert) ;; *) echo "usage : $0 essai|cert [--jusqu-a <étape>]" >&2; exit 2 ;; esac
JUSQU_A=${3:-fin}
[ "${2-}" != --jusqu-a ] || [ -n "${3-}" ] || { echo "--jusqu-a demande un numéro d'étape" >&2; exit 2; }
case $JUSQU_A in fin | [1-9]) ;; *) echo "--jusqu-a : un numéro d'étape de 1 à 9, ou fin" >&2; exit 2 ;; esac
export VIGIE_JEU=$JEU

MESURES=preuves/mesures/chaine_$JEU.json
DEBUT_CHAINE=$SECONDS
ETAPE_EN_COURS=""
DEBUT_ETAPE=$SECONDS

noter() { # <clé> <valeur numérique ou texte> : ajoute une mesure à preuves/mesures/chaine_<jeu>.json
  python3 - "$MESURES" "chaine_${JEU}_$1" "$2" <<'PY'
import json, os, sys
chemin, cle, valeur = sys.argv[1:]
mesures = json.load(open(chemin, encoding="utf-8")) if os.path.exists(chemin) else {}
try:
    valeur = int(valeur)
except ValueError:
    try:
        valeur = round(float(valeur), 3)
    except ValueError:
        pass
mesures[cle] = valeur
tmp = chemin + ".tmp"
with open(tmp, "w", encoding="utf-8") as f:
    json.dump(mesures, f, ensure_ascii=False, indent=1, sort_keys=True)
os.replace(tmp, chemin)
PY
}
fin_etape() {
  [ -z "$ETAPE_EN_COURS" ] || noter "duree_${ETAPE_EN_COURS}_s" $((SECONDS - DEBUT_ETAPE))
  ETAPE_EN_COURS=""
}
etape() { # <numéro> <nom court> <description>
  fin_etape
  if [ "$JUSQU_A" != fin ] && [ "$1" -gt "$JUSQU_A" ]; then
    noter duree_totale_s $((SECONDS - DEBUT_CHAINE))
    echo "== arrêt demandé après l'étape $JUSQU_A"
    exit 0
  fi
  ETAPE_EN_COURS=$2
  DEBUT_ETAPE=$SECONDS
  echo
  echo "== $(date +%H:%M:%S) étape $1 : $3"
}
info() { echo "-- $(date +%H:%M:%S) $*"; }
echouer() { echo "ECHEC (étape ${ETAPE_EN_COURS:-?}) : $*" >&2; exit 1; }

# --- Machine et mode --------------------------------------------------------------------------------------------------
memoire_mo=$(($(docker info --format '{{.MemTotal}}' | tr -d '\r') / 1000000))
coeurs=$(nproc)
GRANDE=non
if [ "$memoire_mo" -ge 15000 ] && [ "$coeurs" -ge 4 ]; then
  GRANDE=oui
  # Mode léger (un groupe à la fois), mais Spark profite de la machine : mêmes tas Java, plus de coeurs et de marge.
  export SPARK_COEURS=$coeurs LOTS_MEM=6g FLUX_MEM=4g
fi
mkdir -p preuves/mesures preuves/captures
rm -f "$MESURES"
noter machine_memoire_mo "$memoire_mo"
noter machine_coeurs "$coeurs"
noter spark_coeurs "${SPARK_COEURS:-2}"
info "machine : $coeurs coeurs, $memoire_mo Mo pour Docker ; grande machine : $GRANDE ; jeu : $JEU"

groupe() { # <groupe> : démarre ce groupe de services en mode léger (les autres services s'arrêtent)
  info "groupe de services : $1"
  ./vigie.sh demarrer leger "$1" > /tmp/vigie_demarrer.log 2>&1 || { tail -n 40 /tmp/vigie_demarrer.log; echouer "démarrage du groupe $1"; }
  tail -n 5 /tmp/vigie_demarrer.log
}
outil() { ./vigie.sh outil "$@"; }
travail() { # <nom> [param=valeur...] : lance un travail Spark par le lanceur, comme Airflow (journal recopié en direct)
  local debut=$SECONDS code=0 cle=$1 p
  for p in "${@:2}"; do cle="${cle}_${p#*=}"; done
  ./vigie.sh travail "$@" < /dev/null || code=$?
  info "travail $* : code $code en $((SECONDS - debut)) s"
  noter "travail_${cle}_${ETAPE_EN_COURS}_s" $((SECONDS - debut))
  return $code
}
dernier_code() { # <travail> : code du dernier travail de ce nom dans l'historique du lanceur, vide s'il n'y en a pas
  ./vigie.sh travail --liste 2> /dev/null < /dev/null | awk -v nom="$1" '$3 == nom && $5 == "code" { print $6; exit }'
}
airflow() { ./vigie.sh compose exec -T airflow airflow "$@"; }
etat_execution() { # <dag> <run_id> : état de l'exécution Airflow, vide si elle n'existe pas encore
  airflow dags list-runs -d "$1" -o json 2>/dev/null | python3 -c '
import json, sys
texte = sys.stdin.read()
try:
    lignes = json.loads(texte[texte.index("["):])
except ValueError:
    lignes = []
print(next((l["state"] for l in lignes if l.get("run_id") == sys.argv[1]), ""))' "$2"
}
etats_taches() { # <dag> <run_id> : une ligne par tâche, avec son état
  airflow tasks states-for-dag-run "$1" "$2" -o json 2>/dev/null | python3 -c '
import json, sys
texte = sys.stdin.read()
try:
    lignes = json.loads(texte[texte.index("["):])
except ValueError:
    lignes = []
for l in lignes:
    print("   %s : %s" % (l.get("task_id"), l.get("state")))'
}
dag() { # <dag> <conf JSON> <minutes au plus> : déclenche le DAG à la main et attend sa fin ; 0 s'il a réussi
  local nom=$1 conf=$2 limite=$(($3 * 60)) id="chaine_${1}_$(date +%Y%m%dT%H%M%S)" debut=$SECONDS etat=""
  airflow dags trigger "$nom" -r "$id" -c "$conf" > /dev/null || echouer "déclenchement de $nom"
  info "DAG $nom déclenché ($id)"
  while :; do
    sleep 20
    etat=$(etat_execution "$nom" "$id")
    case $etat in success | failed) break ;; esac
    [ $((SECONDS - debut)) -lt "$limite" ] || { etat=delai; break; }
  done
  etats_taches "$nom" "$id"
  noter "dag_${nom}_${ETAPE_EN_COURS}_s" $((SECONDS - debut))
  info "DAG $nom : $etat en $((SECONDS - debut)) s"
  [ "$etat" = success ] || { journaux_travaux; return 1; }
}
journaux_travaux() { # derniers travaux du lanceur, puis la fin du journal du dernier travail en échec de chaque nom
  local liste vus="" id nom
  liste=$(./vigie.sh travail --liste 2>/dev/null < /dev/null || true)
  echo "$liste" | head -n 15
  while read -r id _ nom etat _; do
    [ "$etat" = echoue ] || continue
    case " $vus " in *" $nom "*) continue ;; esac
    vus="$vus $nom"
    echo "----- journal du travail $nom ($id), fin"
    ./vigie.sh travail --suivre "$id" < /dev/null 2>&1 | tail -n 60 || true # sans < /dev/null, exec lirait la liste
  done <<< "$liste"
}
derniers_journaux() { # en cas d'échec : fin des journaux des services (le workflow masque les identifiants CERT)
  ./vigie.sh compose ps -a || true
  for s in spark-lots spark-flux airflow connect outils; do
    echo "----- $s"
    ./vigie.sh compose logs --no-color --tail 60 "$s" 2>/dev/null || true
  done
}
en_sortant() {
  local code=$?
  [ "$code" -eq 0 ] || { echo "ECHEC pendant l'étape ${ETAPE_EN_COURS:-?} (code $code)"; derniers_journaux; }
}
trap en_sortant EXIT

latences_prometheus() { # délai des alertes (date Kafka de l'alerte - date Kafka de l'événement), relevé par l'exportateur
  python3 - "$MESURES" "$JEU" <<'PY'
import json, os, sys, urllib.parse, urllib.request
chemin, jeu = sys.argv[1:]
def valeur(requete):
    url = "http://127.0.0.1:9090/api/v1/query?" + urllib.parse.urlencode({"query": requete})
    resultat = json.load(urllib.request.urlopen(url, timeout=30))["data"]["result"]
    return float(resultat[0]["value"][1]) if resultat else None
mesures = json.load(open(chemin, encoding="utf-8")) if os.path.exists(chemin) else {}
for origine in ("generateur", "rejeu"):
    selection = f'origine="{origine}"'
    nombre = valeur(f"sum(vigie_latence_alerte_seconds_count{{{selection}}})") or 0
    if not nombre:
        continue
    p = f"chaine_{jeu}_latence_{origine}_"
    mesures[p + "nb"] = int(nombre)
    mesures[p + "moyenne_s"] = {"valeur": valeur(f"sum(vigie_latence_alerte_seconds_sum{{{selection}}})") / nombre,
                                "decimales": 1, "unite": "s"}
    # Dernier seau fini de l'histogramme : un quantile au-delà vaudrait sa borne, sans avertissement. Il n'est pas écrit.
    finis = valeur(f'sum(vigie_latence_alerte_seconds_bucket{{{selection},le="7200.0"}})') or 0
    for q in (0.5, 0.95):
        if finis < q * nombre:
            print(f"délai des alertes ({origine}) : quantile {q} au-delà du dernier seau (7200 s), non noté")
            continue
        v = valeur(f"histogram_quantile({q}, sum by (le) (vigie_latence_alerte_seconds_bucket{{{selection}}}))")
        if v is not None and v == v:
            mesures[p + f"p{int(q * 100)}_s"] = {"valeur": v, "decimales": 1, "unite": "s"}
    print(f"délai des alertes ({origine}) : {int(nombre)} messages, moyenne {mesures[p + 'moyenne_s']['valeur']:.1f} s")
json.dump(mesures, open(chemin, "w", encoding="utf-8"), ensure_ascii=False, indent=1, sort_keys=True)
PY
}
somme_activites() { python3 -c 'import json, sys; print(sum(int(v) for v in json.load(sys.stdin)["activites.brutes"].values()))'; }
generateur_arrete() { # attend qu'aucun générateur ne tourne plus dans le conteneur outils (60 s au plus)
  local i
  for i in $(seq 1 30); do
    ./vigie.sh compose exec -T outils python -c '
import pathlib, sys
motif = b"vigie.sources." + b"generateur"  # en deux morceaux : ce programme-ci ne se reconnaît pas lui-même
def lire(chemin):
    try:
        return chemin.read_bytes()
    except OSError:
        return b""
sys.exit(1 if any(motif in lire(c) for c in pathlib.Path("/proc").glob("[0-9]*/cmdline")) else 0)' < /dev/null && return 0
    sleep 2
  done
  return 1
}
panne_provoquee() { # spark-flux tué en plein micro-lot pendant que le générateur envoie ; délai de l'alerte VigieFluxMuet
  mkdir -p preuves/panne
  # Le générateur de la menace part à 22 h 30 (temps métier, 60 fois plus vite) : il est déjà en pleine nuit, sans
  # activité. Un générateur neuf repart au prochain 9 h métier, pour que des messages arrivent pendant toute la panne.
  outil vigie.sources.generateur --arreter > /dev/null 2>&1 || true
  generateur_arrete || echouer "le générateur de la menace ne s'arrête pas"
  # Total du topic avant le générateur neuf : tout ce qu'il envoie ensuite, échauffement compris, est compté à la fin de
  # l'étape (chaine_<jeu>_panne_generateur_nb_messages), pour que le tableau des comptes se recalcule exactement.
  PANNE_DEPART=$(outil vigie.chaine positions-kafka | somme_activites)
  ./vigie.sh compose exec -d outils python -m vigie.sources.generateur --debut prochain:09:00 --facteur 60 \
    || echouer "lancement du générateur pour la panne provoquée"
  local envoyes=0 essai=0
  while [ "$essai" -lt 24 ] && [ "$envoyes" -lt 200 ]; do
    sleep 5; essai=$((essai + 1))
    envoyes=$(( $(outil vigie.chaine positions-kafka | somme_activites) - PANNE_DEPART ))
  done
  [ "$envoyes" -gt 0 ] || echouer "le générateur n'envoie rien : pas de panne provoquée sans activité"
  info "générateur en marche : $envoyes messages d'activité en $((essai * 5)) s ; le flux les traite"
  outil vigie.chaine positions-kafka > preuves/panne/avant.json
  # Le flux lit d'abord des messages de la fenêtre : les micro-lots que l'arrêt va couper, et leurs reprises après la
  # relance, portent alors sur des positions comptées par « travail panne ».
  sleep 90
  local debut delai
  debut=$(date +%s.%N)
  ./vigie.sh compose kill spark-flux > /dev/null 2>&1
  info "panne provoquée : spark-flux tué (SIGKILL) pendant que le générateur envoie"
  delai=$(python3 - "$debut" <<'PY'
import json, sys, time, urllib.parse, urllib.request
debut = float(sys.argv[1])
requete = 'ALERTS{alertname="VigieFluxMuet",alertstate="firing"}'
url = "http://127.0.0.1:9090/api/v1/query?" + urllib.parse.urlencode({"query": requete})
while time.time() - debut < 900:
    try:
        if json.load(urllib.request.urlopen(url, timeout=10))["data"]["result"]:
            print(round(time.time() - debut, 1))
            break
    except (OSError, ValueError, KeyError):
        pass
    time.sleep(5)
PY
)
  [ -n "$delai" ] || echouer "aucune alerte VigieFluxMuet 15 minutes après l'arrêt de spark-flux"
  info "alerte VigieFluxMuet active $delai s après l'arrêt ; relance de spark-flux"
  if python3 -c 'import playwright' 2> /dev/null; then # l'alerte active (chapitre 11), sous un nom à elle
    python3 outils/captures.py --sortie preuves/captures --seulement panne > /tmp/vigie_capture_panne.txt 2>&1 \
      || { info "capture de l'alerte incomplète"  # la raison, qui ne cite que la page de Prometheus
           grep -oE '"erreur": "[^"]{0,240}' /tmp/vigie_capture_panne.txt || tail -n 1 /tmp/vigie_capture_panne.txt || true; }
  fi
  ./vigie.sh compose start spark-flux > /dev/null 2>&1 || echouer "relance de spark-flux"
  PANNE_DELAI=$delai PANNE_DUREE=$(python3 -c "import sys, time; print(round(time.time() - float(sys.argv[1])))" "$debut")
  noter panne_delai_alerte_s "$PANNE_DELAI"
  noter panne_duree_s "$PANNE_DUREE"
}
fin_de_panne() { # après l'arrêt du générateur et le rattrapage du flux : second relevé, puis le fichier lu par « travail panne »
  outil vigie.chaine positions-kafka > preuves/panne/apres.json
  python3 - "$PANNE_DELAI" "$PANNE_DUREE" <<'PY'
import json, sys
essai = {"avant": json.load(open("preuves/panne/avant.json", encoding="utf-8")),
         "apres": json.load(open("preuves/panne/apres.json", encoding="utf-8")),
         "delai_alerte_s": float(sys.argv[1]), "duree_panne_s": int(sys.argv[2])}
json.dump(essai, open("preuves/panne/essai.json", "w", encoding="utf-8"), indent=1, sort_keys=True)
envoyes = sum(int(f) - int(essai["avant"]["activites.brutes"].get(p, 0)) for p, f in essai["apres"]["activites.brutes"].items())
print(f"panne provoquée : {envoyes} messages d'activité écrits dans Kafka pendant l'essai")
PY
  chmod -R a+rwX preuves/panne 2>/dev/null || true
}
periode() { python3 -c 'import json, sys; print(json.load(open(sys.argv[1], encoding="utf-8"))["periodes"][sys.argv[2]][sys.argv[3] == "fin" and 1 or 0])' "conf/$JEU.json" "$1" "$2"; }
DEBUT_TEST=$(periode test debut)

# --- 1. Données -------------------------------------------------------------------------------------------------------
etape 1 donnees "préparation des données ($JEU)"
if [ "$JEU" = essai ]; then
  rm -rf donnees/essai
  PYTHONPATH=src python3 -m vigie.sources.jeu_essai --sortie donnees/essai --conf conf/essai.json
  PYTHONPATH=src python3 -m vigie.sources.preparer --brut donnees/essai/brut --sortie donnees/essai/prepare --conf donnees/essai/conf.json
else
  [ -d donnees/cert/brut ] || echouer "donnees/cert/brut absent : lancer d'abord scripts/extraire_donnees.sh"
  PYTHONPATH=src python3 -m vigie.sources.preparer --brut donnees/cert/brut --sortie donnees/cert/prepare --conf conf/cert.json
fi
python3 outils/mesures_donnees.py --jeu "$JEU"
chmod -R a+rwX donnees preuves 2>/dev/null || true # les conteneurs tournent sous un autre utilisateur ; leurs fichiers restent les leurs

etape 2 images "construction des images"
./vigie.sh construire > /tmp/vigie_construire.log 2>&1 || { tail -n 60 /tmp/vigie_construire.log; echouer "construction des images"; }
docker images --format '{{.Repository}}:{{.Tag}} {{.Size}}' | grep -E '^vigie' || true

# --- 3. Collecte ------------------------------------------------------------------------------------------------------
etape 3 collecte "amorçage et rejeu de l'historique jusqu'au $DEBUT_TEST (début du test)"
groupe collecte
outil vigie.sources.rejeu --facteur 0 --jusqu-au "$DEBUT_TEST"

# --- 4. Lots v1 par Airflow -------------------------------------------------------------------------------------------
etape 4 lots_v1 "Airflow : vigie_quotidien puis vigie_entrainement (réglage v1)"
groupe orchestration
dag vigie_quotidien '{}' 240 || echouer "vigie_quotidien"
dag vigie_entrainement '{}' 300 || echouer "vigie_entrainement"

# --- 5. Temps réel ----------------------------------------------------------------------------------------------------
etape 5 temps_reel "flux Spark sur la période de test, puis une menace simulée en direct"
groupe demo
outil vigie.sources.rejeu --facteur 0
outil vigie.chaine attendre-flux --minutes 90 || echouer "le flux n'a pas rattrapé Kafka"
# Menace « fuite_usb » en direct : outils/demo.py lance le générateur et attend l'alerte vue par l'exportateur.
python3 outils/demo.py menace --attente 900 || echouer "aucune alerte pour la menace simulée"
sleep 30 # dernier relevé de Prometheus
latences_prometheus
# Lot de messages défectueux (chapitre 6), envoyé avant la panne, hors de sa fenêtre : le travail anomalies vérifie à
# l'étape 6 que chacun a fini à sa place dans Silver. Le journal d'Actions ne reçoit que des totaux.
outil vigie.sources.anomalies > /tmp/vigie_anomalies.log 2>&1 \
  || { c=$?; grep -E "^ERREUR" /tmp/vigie_anomalies.log | tail -n 5 || true; echouer "envoi du lot d'anomalies (code $c)"; }
grep -E "^attendu" /tmp/vigie_anomalies.log | sed -E 's/ ; journal.*//' || true
# Panne provoquée (chapitre 13) : le générateur envoie toujours ; le flux doit repartir de ses points de reprise sans
# rien perdre ni doubler. « travail panne » compte les pertes et les doublons à l'étape 6, quand spark-lots est là.
panne_provoquee
sleep 60 # le flux rattrape ce qui s'est accumulé pendant la panne, le générateur envoie encore
outil vigie.sources.generateur --arreter || true
generateur_arrete || echouer "le générateur ne s'arrête pas après la panne provoquée"
outil vigie.chaine attendre-flux --minutes 30 || echouer "le flux n'a pas rattrapé la panne et la journée simulée"
fin_de_panne
# Plus aucune activité n'arrive ensuite : rejeu, générateurs et lot d'anomalies, tout ce que Bronze doit avoir copié.
# apres.json vient d'être relevé, après l'arrêt confirmé du générateur et le rattrapage du flux : c'est ce total.
total=$(somme_activites < preuves/panne/apres.json) || echouer "total des activités de Kafka"
noter kafka_nb_activites "$total"
noter panne_generateur_nb_messages "$((total - PANNE_DEPART))"
if [ -f outils/captures.py ] && python3 -c 'import playwright' 2> /dev/null; then
  python3 outils/captures.py --sortie preuves/captures --seulement grafana,simples || info "captures du temps réel incomplètes"
fi

# --- 6. Lots sur toute la période et évaluation ------------------------------------------------------------------------
etape 6 evaluation "Airflow : vigie_quotidien sur toute la période, parité flux/lots, vigie_evaluation"
groupe orchestration
code=0; travail panne || code=$?
case $code in # 3 : pertes ou doublons, comptés et notés ; bloquant sur le jeu fictif, signalé sur CERT (mesure du rapport)
  0) ;;
  3) [ "$JEU" = cert ] || echouer "pertes ou doublons après la panne provoquée"
     info "ATTENTION : pertes ou doublons après la panne provoquée (preuves/mesures/panne.json)" ;;
  *) echouer "bilan de la panne provoquée (code $code)" ;;
esac
code=0; travail anomalies || code=$?
case $code in # 3 : un message du lot d'anomalies n'a pas fini à sa place dans Silver
  0) ;;
  3) [ "$JEU" = cert ] || echouer "lot d'anomalies : des messages ne sont pas à leur place dans Silver"
     info "ATTENTION : lot d'anomalies pas entièrement à sa place (preuves/mesures/anomalies.json)" ;;
  *) echouer "vérification du lot d'anomalies (code $code)" ;;
esac
dag vigie_quotidien '{}' 240 || echouer "vigie_quotidien après le flux"
travail parite || echouer "parité entre le flux et les lots"
dag vigie_evaluation '{}' 180 || echouer "vigie_evaluation"
# Temps de réponse (chapitre 8) : la même question au cube que vigie_evaluation vient de publier, puis aux faits de Gold.
code=0; travail temps_cube || code=$?
if [ "$code" -ne 0 ]; then # bloquant sur le jeu fictif, signalé sur CERT (la mesure manque alors au rapport)
  [ "$JEU" = cert ] || echouer "temps de réponse du cube et des faits (code $code)"
  info "ATTENTION : temps de réponse du cube non mesuré (code $code)"
fi

# --- 7. Rejeu Kappa ---------------------------------------------------------------------------------------------------
etape 7 kappa "Airflow : vigie_rejeu (v2), vigie_bascule, puis évaluation du réglage v2"
dag vigie_rejeu '{"reglage": "v2"}' 420 || echouer "vigie_rejeu"
if dag vigie_bascule '{"vers": "v2"}' 120; then
  noter bascule_v2 acceptee
  dag vigie_evaluation '{"reglage": "v2"}' 180 || echouer "vigie_evaluation v2"
elif [ "$(dernier_code bascule)" = 2 ]; then # code 2 : décision du travail bascule, ses contrôles l'ont refusée
  noter bascule_v2 refusee
  info "bascule vers v2 refusée par ses contrôles : le réglage v1 reste en service"
else
  echouer "vigie_bascule : ni acceptée ni refusée par ses contrôles (code $(dernier_code bascule))"
fi
if [ -f outils/captures.py ] && python3 -c 'import playwright' 2> /dev/null; then
  python3 outils/captures.py --sortie preuves/captures --seulement airflow || info "captures d'Airflow incomplètes"
fi
if [ "$GRANDE" = oui ]; then # en mode complet (étape 9), ces DAG ont un horaire et partiraient tout seuls
  for d in vigie_quotidien vigie_entrainement; do airflow dags pause "$d" > /dev/null; done
  info "vigie_quotidien et vigie_entrainement en pause (pour les reprendre : airflow dags unpause <dag>)"
fi

# --- 8. Effacement ----------------------------------------------------------------------------------------------------
etape 8 effacement "effacement d'un employé parti (droit à l'effacement)"
groupe collecte
# L'identifiant choisi ne passe jamais par le journal : il va directement de PostgreSQL à l'entrée standard d'effacer.
# Numéro de demande propre à cette exécution : une seconde chaîne sur les mêmes volumes choisit un autre employé.
outil vigie.chaine choisir-efface | outil vigie.sources.effacer --employe - --demande "DEM-CHAINE-$(date +%Y%m%dT%H%M%S)"
# Les suppressions portées par Debezium doivent être dans Bronze, puis lues par les deux réglages de Silver, avant la
# purge : un VACUUM immédiat retire les fichiers que Silver n'aurait pas encore lus.
travail bronze || echouer "Bronze après l'effacement"
for r in v1 v2; do travail silver reglage=$r || echouer "Silver $r après l'effacement"; done
travail effacement immediat=oui || echouer "travail effacement"

# --- 9. Restitution ---------------------------------------------------------------------------------------------------
etape 9 restitution "tableaux de bord et captures d'écran"
if [ "$GRANDE" = oui ]; then
  info "tous les services ensemble (mode complet)"
  ./vigie.sh demarrer complet complet > /tmp/vigie_demarrer.log 2>&1 || { tail -n 40 /tmp/vigie_demarrer.log; echouer "mode complet"; }
  sleep 90 # Prometheus relève l'exportateur et Spark plusieurs fois avant les captures
  docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' | sort
  noter memoire_complet_mo "$(docker stats --no-stream --format '{{.MemUsage}}' | python3 -c '
import re, sys
unites = {"B": 1e-6, "KiB": 1.024e-3, "MiB": 1.048576, "GiB": 1073.741824, "kB": 1e-3, "MB": 1, "GB": 1000}
total = 0.0
for ligne in sys.stdin:
    m = re.match(r"\s*([\d.]+)\s*([A-Za-z]+)", ligne)
    if m:
        total += float(m.group(1)) * unites.get(m.group(2), 0)
print(round(total))')"
  ensemble=superset,grafana,airflow,simples
else
  groupe restitution
  sleep 60
  ensemble=superset,simples
fi
# Superset montre des départements et des fonctions du LDAP de CERT : ses captures viennent du jeu fictif seulement.
[ "$JEU" = essai ] || ensemble=${ensemble/superset,/}
if [ -f outils/captures.py ] && python3 -c 'import playwright' 2> /dev/null; then
  python3 outils/captures.py --sortie preuves/captures --seulement "$ensemble" || info "captures incomplètes"
fi

fin_etape
noter duree_totale_s $((SECONDS - DEBUT_CHAINE))
info "chaîne terminée en $(((SECONDS - DEBUT_CHAINE) / 60)) min"
ls preuves/mesures
