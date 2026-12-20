# VigieInterne

Plateforme Big Data de détection des menaces internes en entreprise : repérer, parmi les journées de travail des employés,
celles qu'un analyste sécurité doit examiner en priorité (fuite de données avant un départ, clé USB sans habilitation,
compte utilisé après un départ, poste d'un collègue la nuit). Projet académique du module « Processus décisionnel Big Data ».

> **État au 20 décembre 2026, 22 h : projet en cours de réalisation.** Le dépôt continue d'avancer après cette date ;
> l'historique des commits montre ce qui a été fait et quand.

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

## Avancement

- **Fait et testé** (tests automatiques sur GitHub Actions, avec de vrais PostgreSQL et Kafka) : téléchargement et préparation
  des données CERT, contrôles de qualité à l'entrée, contrat des messages, chiffrement et pseudonymes, profil de chaque
  employé et 24 variables, règles d'alerte, mesures d'évaluation, décision de promotion d'un modèle, état du flux Spark
  identique au calcul par lot, signaux et alertes identiques en Spark et en Python, outils communs du lac.
- **Exploration des vraies données** : 1 705 820 événements, 1 000 employés, 70 incidents étiquetés ; les premiers modèles
  font mieux que la règle simple sur la période de validation.
- **En cours** : ingestion (rejeu, générateur, effacement), couches Bronze, Silver et Gold, porte qualité, apprentissage et
  notation, flux temps réel et rejeu Kappa, Airflow, Superset, Grafana, rapport et présentation LaTeX.
- **Ensuite** : exécution complète sur GitHub Actions (jeu fictif puis données réelles), captures d'écran réelles, résultats.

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

## Commandes

```bash
./vigie.sh initialiser            # crée .env avec des secrets au hasard (jamais dans Git)
./vigie.sh construire             # construit les images
./vigie.sh demarrer leger collecte
./vigie.sh travail silver --reglage v1
```

Sous Windows (PowerShell) : `.\vigie.cmd` avec les mêmes commandes (en cours d'écriture).

## Tests

```bash
PYTHONPATH=src python -m unittest discover -s tests   # sans Spark
python tests/spark/test_commun.py                      # avec Spark 4.0.1 et Java 17
```
