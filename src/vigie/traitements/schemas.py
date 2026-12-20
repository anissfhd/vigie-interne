"""Colonnes de chaque table du lac. Les travaux créent et écrivent leurs tables avec ces définitions, jamais autrement.

Chaque entrée : (couche, table) -> (colonnes au format DDL de Spark, colonnes de partition).
Les tables de SELON_REGLAGE dépendent des heures ouvrées : pendant le rejeu Kappa, elles existent aussi avec le suffixe _v2.
Aucune table ne contient d'identifiant d'employé ou de poste en clair, sauf bronze.cdc_rh et bronze.postes (copies de Kafka).
"""
from __future__ import annotations

from vigie.profil import CONTROLES, VARIABLES

ENTIERS = {"jours_historique", "usb_24h", "copies_24h", "en_retard"}
COLONNES_MODELE = ", ".join(
    [f"{nom} DOUBLE NOT NULL" for nom in VARIABLES]
    + [f"{nom} {'INT' if nom in ENTIERS else 'DOUBLE'} NOT NULL" for nom in CONTROLES])

BRONZE = ("topic STRING NOT NULL, kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, kafka_cle STRING, valeur BINARY, "
          "kafka_horodatage TIMESTAMP NOT NULL, ingere_le TIMESTAMP NOT NULL, jour_ingestion DATE NOT NULL")

SIGNAL = ("id_evenement STRING NOT NULL, id_alerte STRING NOT NULL, employe_pseudo STRING NOT NULL, horodatage TIMESTAMP NOT NULL, "
          "type_evenement STRING NOT NULL, poste STRING NOT NULL, score DOUBLE NOT NULL, motifs ARRAY<STRING> NOT NULL, "
          "version_modele STRING NOT NULL, origine STRING NOT NULL, calcule_le TIMESTAMP NOT NULL")

ALERTE = ("id_alerte STRING NOT NULL, employe_pseudo STRING NOT NULL, jour DATE NOT NULL, premier_signal_le TIMESTAMP NOT NULL, "
          "dernier_signal_le TIMESTAMP NOT NULL, nb_signaux INT NOT NULL, motifs ARRAY<STRING> NOT NULL, motif_principal STRING NOT NULL, "
          "score_max DOUBLE NOT NULL, seuil DOUBLE NOT NULL, gravite STRING NOT NULL, id_evenement_declencheur STRING NOT NULL, "
          "explication STRING, version_modele STRING NOT NULL, origine STRING NOT NULL, calcule_le TIMESTAMP NOT NULL")

TABLES: dict[tuple[str, str], tuple[str, tuple[str, ...]]] = {
    # --- Bronze : copie exacte de Kafka. Les activités y restent chiffrées.
    ("bronze", "activites"): (BRONZE, ("jour_ingestion",)),
    ("bronze", "cdc_rh"): (BRONZE, ("jour_ingestion",)),
    ("bronze", "postes"): (BRONZE, ("jour_ingestion",)),

    # --- Silver : données vérifiées, pseudonymisées, une ligne par événement.
    ("silver", "activites"): (
        "id_evenement STRING NOT NULL, journal STRING NOT NULL, type_evenement STRING NOT NULL, horodatage TIMESTAMP NOT NULL, "
        "mois STRING NOT NULL, jour DATE NOT NULL, heure INT NOT NULL, jour_semaine INT NOT NULL, hors_horaires BOOLEAN NOT NULL, "
        "employe_pseudo STRING NOT NULL, poste STRING NOT NULL, relation_poste STRING NOT NULL, extension STRING, type_reel STRING, "
        "extension_coherente BOOLEAN, nb_mots INT, origine STRING NOT NULL, avertissements ARRAY<STRING> NOT NULL, "
        "retard_s BIGINT NOT NULL, empreinte STRING NOT NULL, kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, "
        "kafka_horodatage TIMESTAMP NOT NULL, id_lot BIGINT NOT NULL, traite_le TIMESTAMP NOT NULL", ("mois",)),
    ("silver", "quarantaine"): (
        "source STRING NOT NULL, topic STRING NOT NULL, kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, "
        "employe_pseudo STRING, id_evenement STRING, journal STRING, motifs ARRAY<STRING> NOT NULL, "
        "valeurs_fautives MAP<STRING, STRING>, id_lot BIGINT NOT NULL, rejete_le TIMESTAMP NOT NULL, jour_rejet DATE NOT NULL",
        ("jour_rejet",)),
    ("silver", "employes"): (
        "employe_pseudo STRING NOT NULL, fonction STRING, departement STRING, unite_fonctionnelle STRING, statut STRING NOT NULL, "
        "valide_du TIMESTAMP NOT NULL, valide_au TIMESTAMP NOT NULL, est_courant BOOLEAN NOT NULL", ()),
    ("silver", "habilitations"): (
        "employe_pseudo STRING NOT NULL, type_habilitation STRING NOT NULL, statut STRING NOT NULL, motif STRING, "
        "valide_du TIMESTAMP NOT NULL, valide_au TIMESTAMP NOT NULL, est_courant BOOLEAN NOT NULL", ()),
    ("silver", "postes"): (
        "poste STRING NOT NULL, type_poste STRING NOT NULL, titulaire_pseudo STRING, date_effet TIMESTAMP NOT NULL, "
        "kafka_offset BIGINT NOT NULL, traite_le TIMESTAMP NOT NULL", ()),
    ("silver", "etiquettes"): (  # résultat des enquêtes : jamais dans le flux, jamais dans l'étoile
        "id_evenement STRING NOT NULL, id_incident STRING NOT NULL, scenario INT NOT NULL, horodatage TIMESTAMP NOT NULL, "
        "employe_pseudo STRING NOT NULL, personne_pseudo STRING NOT NULL, date_connue TIMESTAMP NOT NULL", ()),

    # --- Gold, modèle : variables, profils, scores, signaux et alertes calculés par lot.
    ("gold", "variables"): (
        "id_evenement STRING NOT NULL, employe_pseudo STRING NOT NULL, horodatage TIMESTAMP NOT NULL, jour DATE NOT NULL, "
        "mois STRING NOT NULL, type_evenement STRING NOT NULL, poste STRING NOT NULL, relation_poste STRING NOT NULL, "
        "origine STRING NOT NULL, kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, statut_employe STRING, "
        "usb_autorise BOOLEAN, " + COLONNES_MODELE, ("mois",)),
    ("gold", "profils"): (  # amorçage du flux : profil de chaque employé jusqu'à une coupure en positions Kafka
        "employe_pseudo STRING NOT NULL, version INT NOT NULL, profil_json STRING NOT NULL, derniers_ids STRING NOT NULL, "
        "coupure STRING NOT NULL, calcule_le TIMESTAMP NOT NULL", ()),
    ("gold", "scores"): (
        "id_evenement STRING NOT NULL, employe_pseudo STRING NOT NULL, horodatage TIMESTAMP NOT NULL, mois STRING NOT NULL, "
        "score DOUBLE NOT NULL, version_modele STRING NOT NULL, calcule_le TIMESTAMP NOT NULL", ("mois",)),
    ("gold", "signaux"): (SIGNAL, ()),
    ("gold", "alertes"): (ALERTE, ()),
    ("gold", "mesures_modeles"): (
        "session STRING NOT NULL, reglage STRING NOT NULL, algorithme STRING NOT NULL, version_modele STRING, periode STRING NOT NULL, "
        "mesure STRING NOT NULL, budget INT, scenario INT, valeur DOUBLE, borne_basse DOUBLE, borne_haute DOUBLE, "
        "mesure_le TIMESTAMP NOT NULL", ()),
    ("gold", "detection_personnes"): (  # accès restreint : évaluation seulement
        "session STRING NOT NULL, reglage STRING NOT NULL, periode STRING NOT NULL, algorithme STRING NOT NULL, budget INT NOT NULL, "
        "personne_pseudo STRING NOT NULL, scenario INT NOT NULL, nb_positifs INT NOT NULL, premier_positif TIMESTAMP, "
        "premiere_alerte TIMESTAMP, delai_heures DOUBLE, part_evitable DOUBLE", ()),

    # --- Gold, flux : écrit seulement par la requête continue « score ».
    ("gold", "scores_flux"): (
        "id_evenement STRING NOT NULL, employe_pseudo STRING NOT NULL, horodatage TIMESTAMP NOT NULL, score DOUBLE NOT NULL, "
        "version_modele STRING NOT NULL, kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL, recu_le TIMESTAMP NOT NULL, "
        "calcule_le TIMESTAMP NOT NULL", ()),
    ("gold", "signaux_flux"): (SIGNAL + ", recu_le TIMESTAMP NOT NULL", ()),
    ("gold", "alertes_flux"): (
        ALERTE + ", gravite_publiee STRING, action STRING, recue_le TIMESTAMP, emise_le TIMESTAMP", ()),

    # --- Gold, étoile : 4 dimensions, 2 faits, 1 cube et les indicateurs du jour.
    ("gold", "dim_temps"): (
        "temps_id INT NOT NULL, jour DATE NOT NULL, heure INT NOT NULL, jour_semaine INT NOT NULL, jour_libelle STRING NOT NULL, "
        "semaine DATE NOT NULL, mois DATE NOT NULL, trimestre STRING NOT NULL, annee INT NOT NULL, week_end BOOLEAN NOT NULL, "
        "est_ouvree BOOLEAN NOT NULL", ()),
    ("gold", "dim_employe"): (
        "employe_sk BIGINT NOT NULL, employe_pseudo STRING NOT NULL, role_metier STRING NOT NULL, departement STRING NOT NULL, "
        "unite_fonctionnelle STRING NOT NULL, statut STRING NOT NULL, valide_du TIMESTAMP NOT NULL, valide_au TIMESTAMP NOT NULL, "
        "est_courant BOOLEAN NOT NULL", ()),
    ("gold", "dim_poste"): ("poste_sk BIGINT NOT NULL, poste STRING NOT NULL, type_poste STRING NOT NULL", ()),
    ("gold", "dim_activite"): (
        "activite_id INT NOT NULL, type_evenement STRING NOT NULL, journal STRING NOT NULL, famille STRING NOT NULL, "
        "est_fermeture BOOLEAN NOT NULL", ()),
    ("gold", "fait_activites"): (
        "id_evenement STRING NOT NULL, temps_id INT NOT NULL, employe_sk BIGINT NOT NULL, poste_sk BIGINT NOT NULL, "
        "activite_id INT NOT NULL, horodatage TIMESTAMP NOT NULL, mois STRING NOT NULL, relation_poste STRING NOT NULL, "
        "hors_horaires BOOLEAN NOT NULL, extension STRING, est_signale BOOLEAN NOT NULL, origine STRING NOT NULL", ("mois",)),
    ("gold", "fait_alertes"): (
        "id_alerte STRING NOT NULL, temps_id INT NOT NULL, employe_sk BIGINT NOT NULL, jour DATE NOT NULL, "
        "premier_signal_le TIMESTAMP NOT NULL, dernier_signal_le TIMESTAMP NOT NULL, nb_signaux INT NOT NULL, score_max DOUBLE NOT NULL, "
        "seuil DOUBLE NOT NULL, gravite STRING NOT NULL, motif_principal STRING NOT NULL, motifs ARRAY<STRING> NOT NULL, "
        "explication STRING, version_modele STRING NOT NULL, origine STRING NOT NULL", ()),
    ("gold", "cube_activite"): (  # GROUP BY CUBE (mois, departement, type_evenement) ; moins de 5 employés : mesures cachées
        "mois DATE, departement STRING, type_evenement STRING, niveau_agregat INT NOT NULL, masque BOOLEAN NOT NULL, "
        "nb_employes BIGINT, nb_employes_signales BIGINT, nb_evenements BIGINT, nb_hors_horaires BIGINT, nb_signaux BIGINT", ()),
    ("gold", "indicateurs_jour"): (
        "jour DATE NOT NULL, nb_evenements BIGINT NOT NULL, nb_employes_actifs BIGINT NOT NULL, nb_hors_horaires BIGINT NOT NULL, "
        "nb_branchements_usb BIGINT NOT NULL, nb_copies BIGINT NOT NULL, nb_connexions_autrui BIGINT NOT NULL, "
        "nb_signaux BIGINT NOT NULL, nb_alertes BIGINT NOT NULL", ()),
}

SELON_REGLAGE = {
    ("silver", "activites"), ("silver", "quarantaine"),
    ("gold", "variables"), ("gold", "profils"), ("gold", "scores"), ("gold", "signaux"), ("gold", "alertes"),
    ("gold", "scores_flux"), ("gold", "signaux_flux"), ("gold", "alertes_flux"),
    ("gold", "dim_temps"), ("gold", "fait_activites"), ("gold", "fait_alertes"), ("gold", "cube_activite"),
    ("gold", "indicateurs_jour"),
}

# Ordre de priorité du motif principal d'une alerte, et texte montré dans Superset.
MOTIFS_LIBELLES = {
    "compte_parti": "Compte utilisé après le départ",
    "score_modele": "Activité inhabituelle pour cette personne",
    "usb_sans_habilitation": "Clé USB branchée sans habilitation",
    "poste_autrui_hors_horaires": "Poste d'un collègue, hors horaires",
}
SCENARIOS_LIBELLES = {1: "1 : fuite avant départ", 2: "2 : clé USB et recherche d'emploi", 3: "3 : administrateur mécontent"}
