# Contrat entre les modules

Les noms, formats et tables que plusieurs programmes partagent. Un changement ici touche plusieurs modules.

## 1. Vocabulaire

| Nom | Sens |
|---|---|
| `employe_pseudo` | pseudonyme d'un employé : `E` + 20 caractères hexadécimaux, HMAC-SHA256 avec la clé propre à cet employé |
| `personne_pseudo` | pseudonyme du coupable dans le corrigé. Il diffère de `employe_pseudo` quand le compte a été volé |
| `poste` | pseudonyme d'un ordinateur : `P` + 16 caractères hexadécimaux |
| `horodatage` | date métier de l'événement (2010-2011), sans fuseau |
| `kafka_horodatage`, `ingere_le`, `traite_le` | dates réelles |
| `origine` | `rejeu` pour l'historique CERT, `generateur` pour l'activité simulée en direct |
| `reglage` | définition des heures ouvrées : `v1` = 8 h à 18 h, `v2` = 7 h à 20 h |
| `relation_poste` | `personnel`, `partage`, `autrui` ou `inconnu` |

Types d'événement : `connexion`, `deconnexion`, `branchement_usb`, `retrait_usb`, `copie_fichier`.
Motifs d'alerte : `compte_parti`, `score_modele`, `usb_sans_habilitation`, `poste_autrui_hors_horaires`.
Gravités : `faible`, `moyenne`, `elevee`, `critique`.

## 2. Topics Kafka

| Topic | Partitions | Clé | Valeur | Conservation |
|---|---|---|---|---|
| `activites.brutes` | 3 | `employe_pseudo` | JSON chiffré (AES-256-GCM), une clé par employé | 365 jours |
| `cdc.public.employes` | 1 | `{"id_employe": ...}` | enveloppe Debezium en JSON | 7 jours |
| `cdc.public.habilitations` | 1 | `{"id_employe": ..., "type_habilitation": ...}` | enveloppe Debezium en JSON | 7 jours |
| `ref.postes` | 1 | `id_poste` | JSON | compacté |
| `alertes.menaces` | 1 | `employe_pseudo` | JSON | 30 jours, date du broker (`LogAppendTime`) |

Topics techniques : `connect-configs`, `connect-offsets`, `connect-statuts`, `__debezium-heartbeat.cdc`.

Message `alertes.menaces` (valeurs fictives) :

```json
{"version_schema": 1, "id_alerte": "9f2c4e1ab07d3355", "action": "ouverture", "employe_pseudo": "E3b1f...",
 "jour": "2011-05-19", "horodatage_premier_signal": "2011-05-19T22:14:05", "horodatage_dernier_signal": "2011-05-19T22:14:05",
 "gravite": "elevee", "motifs": ["score_modele"], "score_max": 0.94, "seuil": 0.81, "nb_signaux": 1,
 "evenement": {"id_evenement": "GEN-...", "type_evenement": "branchement_usb", "poste": "Pa41c..."},
 "explications": [{"variable": "rarete_usb", "valeur": 0.98, "texte": "clé USB presque jamais utilisée auparavant"}],
 "version_modele": "1", "version_variables": "v1", "origine": "generateur",
 "recue_le": "2026-12-20T17:40:05.120Z", "emise_le": "2026-12-20T17:40:12.480Z"}
```

`action` vaut `ouverture` ou `aggravation`. `recue_le` est l'arrivée dans Kafka de l'événement qui déclenche le message.
Latence d'une alerte = date Kafka du message d'alerte - `recue_le`.

## 3. Lac de données (Delta sur MinIO, `s3a://lac/<couche>/<table>`)

Les tables qui dépendent des heures ouvrées prennent le suffixe `_v2` pendant le rejeu Kappa.

| Couche | Tables |
|---|---|
| Bronze | `activites`, `cdc_rh`, `postes` : copie exacte de Kafka |
| Silver | `activites`, `quarantaine`, `employes`, `habilitations`, `postes`, `etiquettes` |
| Gold, étoile | `dim_temps`, `dim_employe`, `dim_poste`, `dim_activite`, `fait_activites`, `fait_alertes`, `cube_activite`, `indicateurs_jour` |
| Gold, modèle | `variables`, `scores`, `signaux`, `alertes`, `profils`, `mesures_modeles` |
| Gold, flux | `scores_flux`, `signaux_flux`, `alertes_flux` |

## 4. PostgreSQL

| Base | Contenu | Écrit par | Lu par |
|---|---|---|---|
| `rh` | `public.employes`, `public.habilitations`, coffre des clés (`coffre`), avancement du rejeu (`technique`) | `vigie_rh` | `vigie_cdc`, `vigie_traitements` |
| `analytics` | `public` (copie de Gold), `supervision` (suivi), `enquete` (décisions humaines) | `vigie_traitements` | `vigie_lecture` |
| `airflow`, `mlflow`, `superset` | bases internes de ces outils | chaque outil | chaque outil |

Le détail des colonnes est dans `infra/postgres/`.

Requêtes continues suivies dans `supervision.flux_etat` et `supervision.lots_flux` (colonne `flux`) :
`bronze_activites`, `bronze_cdc`, `bronze_postes`, `silver_rh`, `silver_postes`, `silver_activites`, `score`.

## 5. Travaux Spark

`conf/travaux.json` donne la liste fermée des travaux. Le lanceur (`vigie.lanceur`, port 8070) les exécute un par un dans le conteneur
`spark-lots` : `python -m <module> --<parametre> <valeur>`. Airflow et la commande `./vigie.sh travail <nom>` passent tous deux par lui.

| Code de sortie | Sens |
|---|---|
| 0 | réussi |
| 2 | échec, ou contrôle non satisfait |
| 3 | écart trouvé par un bilan de la chaîne complète : pertes ou doublons après la panne provoquée (travail `panne`), message défectueux qui n'a pas fini à sa place dans Silver (travail `anomalies`) |
| 99 | rien de nouveau à traiter (porte qualité seulement) |

## 6. Variables d'environnement

| Variable | Usage |
|---|---|
| `VIGIE_LAC`, `VIGIE_POINTS` | racine des tables, dossier des points de reprise |
| `VIGIE_KAFKA`, `VIGIE_CONNECT`, `VIGIE_S3` | adresses de Kafka, de Kafka Connect et de MinIO |
| `VIGIE_PG_HOTE`, `VIGIE_PG_ROLE`, `VIGIE_PG_MDP` | accès PostgreSQL du conteneur |
| `VIGIE_PG_LECTURE_MDP` | mot de passe du rôle `vigie_lecture` (exportateur) |
| `VIGIE_CLE_POSTES`, `VIGIE_CLE_REGISTRE` | clés HMAC des postes et du registre d'effacement, en hexadécimal |
| `VIGIE_JEU` | `cert` (vraies données) ou `essai` (jeu fictif) |
| `VIGIE_CONF` | dossier `conf/` du projet |
| `VIGIE_PREUVES` | dossier des preuves (`preuves` par défaut) ; les tests en donnent un autre, jamais lu par le rapport |
| `URL_LANCEUR`, `JETON_LANCEUR`, `DOSSIER_LANCEUR` | lanceur de travaux |

## 7. Mesures

Chaque programme qui produit un chiffre du rapport l'écrit dans `preuves/mesures/<nom>.json`. `outils/mesures_latex.py` les réunit dans
`latex/commun/mesures.tex`. Une mesure absente s'affiche en rouge dans le rapport.

Le rapport ne montre que les chiffres du jeu `cert`. Avec le jeu d'essai, `config.ecrire_mesures` écrit dans le dossier `preuves`
du projet un fichier `essai_<nom>.json` dont chaque clé commence par `essai_` (un dossier donné par `VIGIE_PREUVES` garde les noms) ;
la chaîne complète écrit `chaine_<jeu>.json`, et les programmes des sources ne déposent rien. `outils/mesures_latex.py` écarte, avec
un avertissement, tout fichier ou toute clé dont l'un des mots séparés par `_` est `essai`. Les nombres de tests (`tests.json`, clés
`tests_*`, `outils/bilan_tests.py`) ne dépendent d'aucun jeu : ils vont au rapport.

Captures d'écran : `outils/captures.py` les dépose dans `preuves/captures`, avec `index.json`, qui garde les captures de tous ses
appels. Pour le jeu `cert`, Superset est capturé par le compte `pilotage` (rôle `vigie_pilotage` seul, mot de passe dérivé de
`MDP_SUPERSET_WEB`, voir `infra/superset/comptes.py`) : la partie « Examen des alertes », qui montre des pseudonymes, y reste vide.
