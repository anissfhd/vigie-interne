#!/usr/bin/env bash
# Télécharge CERT r4.2 depuis KiltHub, contrôle les empreintes et extrait seulement les fichiers utiles.
# Relançable après toute coupure. Ne supprime aucun fichier existant. Prévoir 6 Go libres.
#   bash scripts/extraire_donnees.sh
set -euo pipefail

ARCHIVES=${ARCHIVES:-donnees/cert/archives}
BRUT=${BRUT:-donnees/cert/brut}
AGENT='dataset-availability-check/1.0'
URL_DONNEES=${URL_DONNEES:-https://ndownloader.figshare.com/files/24856766}
TAILLE_DONNEES=${TAILLE_DONNEES:-4824287500}
MD5_DONNEES=${MD5_DONNEES:-cf64caa378acb77cd0c608a5576d998c}
URL_CORRIGE=${URL_CORRIGE:-https://ndownloader.figshare.com/files/24857828}
TAILLE_CORRIGE=${TAILLE_CORRIGE:-1254678}
MD5_CORRIGE=${MD5_CORRIGE:-c0c96eaa06915e417504f932756f58d8}
NB_LDAP=${NB_LDAP:-18}
LIBRE_MIN=${LIBRE_MIN:-6000000000}
PAUSE=${PAUSE:-15}

octets() { stat -c %s "$1" 2>/dev/null || echo 0; }

telecharger() { # adresse, fichier, taille, md5
  local url=$1 fichier=$2 taille=$3 md5=$4 essais=0
  # L'adresse signée du stockage expire vite : chaque reprise repasse par figshare.
  while [ "$(octets "$fichier")" -lt "$taille" ]; do
    essais=$((essais + 1))
    if [ "$essais" -gt 200 ]; then echo "abandon : $fichier incomplet après 200 essais" >&2; return 1; fi
    curl -fsSL -C - -A "$AGENT" --connect-timeout 30 --speed-limit 1000 --speed-time 60 -o "$fichier" "$url" \
      || { echo "coupure à $(octets "$fichier") octets, reprise" >&2; sleep "$PAUSE"; }
  done
  if ! echo "$md5  $fichier" | md5sum -c -; then
    mv "$fichier" "$fichier.corrompu"
    echo "empreinte fausse : fichier renommé en .corrompu, relancer le script" >&2
    return 1
  fi
}

extraire() {
  if [ -f "$BRUT/.complet" ]; then echo "extraction déjà faite"; return 0; fi
  if [ -e "$BRUT" ]; then echo "$BRUT existe mais n'est pas complet : l'écarter à la main puis relancer" >&2; return 1; fi
  local neuf outil=bzip2 f
  neuf=$(mktemp -d "$(dirname "$BRUT")/extraction.XXXXXX")
  chmod 755 "$neuf"
  if command -v lbzip2 >/dev/null; then outil=lbzip2; fi # utilise tous les coeurs
  # Jamais extraits : navigation web et e-mails (trop volumineux), scores psychologiques (données sensibles inutiles ici).
  tar --use-compress-program="$outil" -xf "$ARCHIVES/r4.2.tar.bz2" -C "$neuf" \
    --transform='s,^\./,,;s,^r4\.2/,,' --wildcards --no-anchored \
    'logon.csv' 'device.csv' 'file.csv' 'LDAP/*.csv' 'readme.txt' 'license.txt'
  tar -xjf "$ARCHIVES/answers.tar.bz2" -C "$neuf" \
    answers/insiders.csv answers/r4.2-1 answers/r4.2-2 answers/r4.2-3
  for f in logon.csv device.csv file.csv readme.txt license.txt answers/insiders.csv; do
    if [ ! -s "$neuf/$f" ]; then echo "absent de l'archive : $f (contenu partiel dans $neuf)" >&2; return 1; fi
  done
  if [ "$(find "$neuf/LDAP" -name '*.csv' | wc -l)" -ne "$NB_LDAP" ]; then echo "nombre de fichiers LDAP inattendu dans $neuf" >&2; return 1; fi
  if find "$neuf" -name http.csv -o -name email.csv -o -name psychometric.csv | grep -q .; then echo "fichier exclu présent dans $neuf" >&2; return 1; fi
  touch "$neuf/.complet"
  mv "$neuf" "$BRUT"
}

mkdir -p "$ARCHIVES" "$(dirname "$BRUT")"
libre=$(df -P -B1 "$ARCHIVES" | awk 'NR==2 {print $4}')
if [ "$libre" -lt "$LIBRE_MIN" ]; then echo "moins de $LIBRE_MIN octets libres" >&2; exit 1; fi
telecharger "$URL_CORRIGE" "$ARCHIVES/answers.tar.bz2" "$TAILLE_CORRIGE" "$MD5_CORRIGE"
telecharger "$URL_DONNEES" "$ARCHIVES/r4.2.tar.bz2" "$TAILLE_DONNEES" "$MD5_DONNEES"
extraire
echo "extraction terminée : $BRUT"
