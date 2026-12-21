# Décisions

Chaque choix important du projet, sa raison et ce qu'il coûte. Les décisions modifiées plus tard restent visibles, avec la date du changement.

## D1. Données CERT r4.2 (2026-12-20)
- **Choix :** *CERT Insider Threat Test Dataset* r4.2, de Carnegie Mellon University.
- **Raison :** 1 000 employés suivis pendant 17 mois, avec un corrigé officiel qui désigne les événements malveillants. Les données réelles de ce type ne sont pas publiées.
- **Coût :** les données sont synthétiques. Un bon score ici ne prouve pas la même efficacité dans une vraie entreprise.

## D2. Trois journaux sur cinq (2026-12-20)
- **Choix :** connexions, clés USB et copies de fichiers. La navigation web (14,5 Go), les e-mails (1,36 Go) et les scores psychologiques sont écartés.
- **Raison :** le volume retenu (environ 1,7 million d'événements) se traite sur une machine de 16 Go. Les scores psychologiques sont des données sensibles, inutiles à la détection visée.
- **Coût :** 4 330 des 7 323 événements malveillants du corrigé (59 %) concernent les journaux écartés. La détection porte donc surtout sur l'usage des clés USB et les connexions.

## D3. Aucune donnée dans le dépôt (2026-12-20)
- **Choix :** le dépôt contient un script de téléchargement avec contrôle d'empreinte, jamais les fichiers.
- **Raison :** KiltHub affiche une licence CC BY 4.0, mais le texte livré dans l'archive interdit la redistribution. On applique la règle la plus stricte.

## D4. Exécution sur GitHub Actions, démonstration dans Codespaces (2026-12-20, révisée le 2026-12-21)
- **Choix :** les tests et les exécutions complètes tournent sur GitHub Actions, dans le dépôt public. Les machines
  d'Actions offrent 4 coeurs et environ 16 Go à Docker : la chaîne reste en mode « leger » (un groupe de services à la
  fois), mais donne à Spark tous les coeurs et plus de marge mémoire, et sa dernière étape démarre tous les services
  ensemble (mode « complet ») pour les captures. Codespaces ne sert qu'à la démonstration en direct, ouvert depuis le site
  de GitHub.
- **Raison :** le PC de développement a 7,8 Go de RAM et ne peut pas lancer Docker en l'état. L'autorisation Codespaces
  n'a pas pu être donnée depuis l'outil de développement ; Actions fonctionne avec l'autorisation déjà accordée, et le
  dépôt public ne consomme pas de quota de minutes.
- **Coût :** le mode « complet » n'est exécuté qu'à la dernière étape, pour les captures, pas pour toute la chaîne ; une
  exécution Actions dure au plus 6 heures ; la démonstration dépend du réseau, avec un plan de secours (captures et vidéo).
- **Précaution :** les données CERT ne sortent jamais de la machine d'exécution : ni dans Git, ni dans un cache, ni dans un
  artefact, ni dans le journal public d'Actions (aucune valeur du jeu n'y est écrite, les identifiants sont masqués). Seules
  les mesures agrégées et les captures d'écran sans donnée CERT sont gardées.

## D5. Un seul code pour les variables du modèle (2026-12-20)
- **Choix :** les variables sont calculées par un module Python sans Spark, appelé à l'identique pendant l'apprentissage et dans le flux.
- **Raison :** deux implémentations finissent par diverger, et le modèle reçoit alors en production des valeurs qu'il n'a jamais vues. Ce module se teste aussi sans cluster.
- **Coût :** un passage par Python, plus lent qu'un calcul natif Spark.

## D6. Les étiquettes restent hors du flux (2026-12-20)
- **Choix :** le corrigé est chargé à part, comme le résultat d'une enquête.
- **Raison :** en entreprise, on ne sait pas au moment des faits qu'un événement est malveillant.

## D7. L'alerte est une journée de compte (2026-12-20)
- **Choix :** les événements signalés d'un même compte le même jour forment une seule alerte, et le seuil respecte un budget d'alertes par jour.
- **Raison :** un analyste examine une personne, pas une ligne de journal, et son temps est limité.
- **Règle stricte :** une personne est comptée comme détectée seulement si l'un de ses événements malveillants est signalé. Une fausse alerte sur elle ne compte pas.

## D8. Précision-rappel plutôt que ROC (2026-12-20)
- **Choix :** l'AUC-PR est la mesure principale, avec un intervalle de confiance obtenu en retirant au sort des comptes entiers.
- **Raison :** avec moins de 0,2 % de positifs, l'AUC-ROC paraît excellente même pour un modèle peu utile. Les événements d'un même compte ne sont pas indépendants, d'où ce tirage par groupe.

## D9. Le test ne sert qu'une fois (2026-12-20)
- **Choix :** le modèle, son seuil et sa mise en production se décident sur la période de validation.
- **Raison :** choisir d'après le test rendrait son score trop optimiste.

## D10. Airflow sans accès à Docker (2026-12-20)
- **Choix :** `docker.sock` n'est monté dans aucun conteneur.
- **Raison :** ce fichier donne le contrôle complet de la machine hôte.

## D11. Les chiffres du rapport sont générés (2026-12-20)
- **Choix :** chaque exécution dépose ses mesures en JSON, et `outils/mesures_latex.py` les transmet au rapport et à la présentation. Une mesure absente s'affiche en rouge.
- **Raison :** un chiffre recopié à la main peut être faux ou périmé.

## D12. Le compte utilisé n'est pas toujours celui du coupable (2026-12-20)
- **Constat :** dans le scénario 3, dix administrateurs volent le mot de passe de leur supérieur. Vingt connexions malveillantes sont donc enregistrées sous deux comptes de victimes.
- **Choix :** les alertes se regroupent par compte, puisque c'est tout ce que les journaux montrent. Les personnes détectées se comptent par coupable, d'après le corrigé.
- **Raison :** sans cette distinction, l'évaluation compterait 72 coupables au lieu de 70, dont deux innocents.
- **Conséquence :** une alerte désigne un compte à vérifier, jamais une personne à sanctionner. Le rapport doit le dire clairement.
