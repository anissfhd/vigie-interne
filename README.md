# VigieInterne

Plateforme Big Data de détection des menaces internes en entreprise : repérer un employé qui abuse de ses propres accès. Projet académique en cours de réalisation.

Les données viennent du *CERT Insider Threat Test Dataset* r4.2 (Carnegie Mellon University, <https://doi.org/10.1184/R1/12841247.v1>). Elles ne sont pas dans ce dépôt, car la licence livrée avec l'archive interdit de les redistribuer. Le script `scripts/telecharger_donnees.sh` les récupère à la source.

## Tests

```bash
PYTHONPATH=src python -m unittest discover -s tests
```
