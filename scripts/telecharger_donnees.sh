#!/usr/bin/env bash
# Télécharge CERT r4.2 depuis KiltHub, contrôle les empreintes md5 et extrait seulement les fichiers utiles.
# Usage : scripts/telecharger_donnees.sh [dossier_temporaire]   (prévoir 5 Go libres dans ce dossier)
set -euo pipefail

racine="$(cd "$(dirname "$0")/.." && pwd)"
destination="$racine/donnees/brutes"
temporaire="${1:-/tmp/vigie-telechargement}"

recuperer() { # nom, identifiant figshare, md5 attendu
  local fichier="$temporaire/$1"
  if ! echo "$3  $fichier" | md5sum --check --status 2>/dev/null; then
    curl --location --fail --retry 5 --retry-delay 5 --continue-at - --output "$fichier" \
      "https://ndownloader.figshare.com/files/$2"
    if ! echo "$3  $fichier" | md5sum --check --status; then
      rm -f "$fichier"
      echo "Empreinte incorrecte pour $1 : fichier supprimé, relancer le script." >&2
      exit 1
    fi
  fi
  echo "$1 : intact"
}

mkdir -p "$temporaire" "$destination"
recuperer answers.tar.bz2 24857828 c0c96eaa06915e417504f932756f58d8
recuperer r4.2.tar.bz2 24856766 cf64caa378acb77cd0c608a5576d998c

# lbzip2 utilise tous les coeurs ; bzip2 suffit s'il est absent.
outil=bzip2
if command -v lbzip2 >/dev/null; then outil=lbzip2; fi

tar --use-compress-program="$outil" -xf "$temporaire/answers.tar.bz2" -C "$destination"
# Exclus : navigation web et e-mails (trop volumineux), scores psychologiques (données sensibles inutiles ici).
tar --use-compress-program="$outil" -xf "$temporaire/r4.2.tar.bz2" -C "$destination" \
  --exclude='http.csv' --exclude='email.csv' --exclude='psychometric.csv'

echo "Lignes lues, en-tête compris :"
find "$destination" -maxdepth 2 -name '*.csv' -exec wc -l {} +
