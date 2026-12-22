# VigieInterne

Plateforme Big Data de détection des menaces internes en entreprise : repérer, parmi les journées de travail des employés,
celles qu'un analyste sécurité doit examiner en priorité (fuite de données avant un départ, clé USB sans habilitation,
compte utilisé après un départ, poste d'un collègue la nuit). Projet académique du module « Processus décisionnel Big Data ».

> **État au 22 décembre 2026 : projet terminé.** Le lien du dépôt a été rendu le 20 décembre ; les exécutions sur les
> vraies données, le rapport et la présentation ont été finalisés dans la nuit du 21 au 22 décembre sur ce même dépôt
> (voir l'historique des commits).
> Le projet a été réalisé avec l'aide de l'assistant Claude Code, comme le dit le rapport.

## Architecture

Architecture Kappa : un seul chemin de données, rejouable depuis Kafka.

| Rôle | Outil |
|---|---|
| Messages d'activité, changements RH, alertes | Apache Kafka 3.9 (mode KRaft) |
| Capture des changements de la base RH | Debezium 2.7 sur PostgreSQL 16 |
| Traitements en flux et par lot | Spark 4.0 Structured Streaming |
| Lac de données Bronze, Silver, Gold | Delta Lake 4.0 sur MinIO |
| Modèles (régression logistique, forêt aléatoire, gradient boosting) | Spark MLlib, suivi dans MLflow |
| Orchestration | Airflow 2.10, sans accès à Docker (lanceur HTTP) |
| Tableaux de bord métier | Superset 4.1 |
| Supervision technique | Prometheus et Grafana |
| Déploiement | Docker Compose, modes « leger » (8 Go) et « complet » (16 Go) |

Protection des données : pseudonymisation par HMAC, chiffrement AES-256-GCM par employé avant Kafka (détruire la clé rend
ses messages illisibles : droit à l'effacement), règles de la loi 09-08 (CNDP) et du RGPD. Détails : `docs/DECISIONS.md`.

## Résultats

Tout tourne sur GitHub Actions : les tests à chaque envoi, et la chaîne complète en neuf étapes (préparation, images,
rejeu de l'historique, DAG du lot et de l'entraînement, flux continu avec une menace simulée, des messages défectueux et
une panne provoquée, évaluation, rejeu Kappa et bascule, effacement d'un employé, tableaux de bord et captures), sur le
jeu fictif puis sur CERT r4.2. Les chiffres ci-dessous viennent de la dernière exécution sur CERT, sauf ceux des
tests, lancés à part sur le jeu fictif ; le rapport les lit directement dans `preuves/mesures/`.

| Preuve | Résultat |
|---|---|
| Tests automatiques sur le jeu fictif (sans Spark, Spark, intégration) | 536 tests sans Spark et Spark : 522 réussis, 14 ignorés, 0 échec ; 3 scripts d'intégration sur 3 réussis |
| Événements CERT rejoués dans Kafka | 1 705 820, sans perte de la préparation à Gold |
| Détection par le modèle v1 (gradient boosting) sur la période de test, budget de 5 alertes par jour ouvré | 14 personnes malveillantes sur 14 retrouvées (règle simple : 9) ; 18,8 % des journées signalées sont malveillantes |
| Même calcul en flux et en lot (réglage v1) | 358 298 événements comparés, 0 écart |
| Panne provoquée (arrêt brutal de Spark pendant un envoi) | 0 message perdu, 0 doublon ; alerte de supervision 176 s après l'arrêt, un peu moins de 3 minutes |
| Lot de messages défectueux | 15 sur 15 à leur place (quarantaine, gardés, doublon écarté) |
| Effacement d'un employé | plus aucune ligne avec son pseudonyme dans le lac |

Limites, détaillées aux chapitres 13 et 14 du rapport : données synthétiques ; le réglage v2 n'a pas donné de meilleur
modèle, mais la bascule a mis en service le candidat v2, une forêt aléatoire qui, sur la période de test,
ne retrouve que 12 personnes sur 14, contre 14 pour le gradient boosting
v1 ; la tenue sur une machine de 8 Go n'est pas vérifiée (l'exécution a eu 16 Go) ; la démonstration en direct est
prévue dans Codespaces mais n'y a pas encore été essayée.

## Livrables

- `livrables/rapport.pdf` et `livrables/presentation.pdf` : rapport et présentation, compilés avec les mesures de
  `preuves/mesures/`.
- `preuves/` : mesures agrégées (JSON) et captures d'écran des exécutions réelles. Aucune donnée CERT n'y figure ; la
  capture de Superset vient du jeu fictif, car le tableau de bord cite des départements de l'annuaire de CERT.

## Données

*CERT Insider Threat Test Dataset* r4.2 (Carnegie Mellon University, <https://doi.org/10.1184/R1/12841247.v1>). Les données
ne sont pas dans ce dépôt : la licence livrée avec l'archive interdit de les redistribuer. `scripts/extraire_donnees.sh` les
récupère à la source. Les tests utilisent un petit jeu entièrement inventé (`src/vigie/sources/jeu_essai.py`).

## Organisation

| Dossier | Contenu |
|---|---|
| `src/vigie/` | code Python : sources, traitements Spark, modèle, restitution |
| `tests/` | tests sans Spark, tests Spark (`tests/spark/`), scripts d'intégration |
| `conf/` | périodes du découpage, attendus des contrôles, liste des travaux |
| `infra/`, `compose.yaml`, `modes/` | images, bases, connecteur, services et limites de mémoire |
| `dags/` | DAG Airflow |
| `docs/` | contrat entre les modules, décisions et leurs raisons |
| `latex/` | rapport et présentation |
| `preuves/` | mesures agrégées et captures des exécutions réelles, lues par le rapport |
| `livrables/` | rapport et présentation en PDF |
| `outils/`, `scripts/` | démonstration, captures d'écran, mesures vers LaTeX, extraction des données |

## Commandes

```bash
./vigie.sh initialiser            # crée .env avec des secrets au hasard (jamais dans Git)
./vigie.sh construire             # construit les images
./vigie.sh demarrer leger collecte
./vigie.sh travail silver --reglage v1
```

Sous Windows (PowerShell) : `.\vigie.cmd` avec les mêmes commandes.

Chaîne complète sur GitHub Actions : un envoi sur la branche `chaine/essai` (jeu fictif) ou `chaine/cert` (CERT r4.2)
lance `.github/workflows/chaine.yml` ; ses mesures et captures arrivent dans l'artefact `preuves-<jeu>`.

Rapport et présentation (LaTeX, avec latexmk) :

```bash
python outils/mesures_latex.py                 # preuves/mesures/*.json -> latex/commun/mesures.tex
python outils/recadrer_captures.py             # preuves/captures -> preuves/captures/recadrees (Pillow)
cd latex && latexmk -pdf rapport.tex presentation.tex
```

Avant la soutenance, remplir `latex/commun/infos.tex` (nom, école, filière, encadrant, date).

## Tests

```bash
PYTHONPATH=src python -m unittest discover -s tests   # sans Spark
python tests/spark/test_commun.py                      # avec Spark 4.0.1 et Java 17
```
