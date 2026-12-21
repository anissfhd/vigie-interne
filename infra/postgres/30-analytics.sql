-- Base analytics : copie de Gold pour Superset (public), suivi technique (supervision) et décisions humaines (enquete).
\connect analytics
ALTER SCHEMA public OWNER TO vigie_traitements;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
SET ROLE vigie_traitements;

-- ---------------------------------------------------------------- supervision : écrit par Spark, lu par l'exportateur
CREATE SCHEMA supervision;

CREATE TABLE supervision.flux_etat (          -- état courant de chaque requête continue
    flux           text PRIMARY KEY,
    etat           text NOT NULL CHECK (etat IN ('actif', 'arrete', 'erreur')),
    id_requete     text NOT NULL,
    demarre_le     timestamptz NOT NULL,
    battement_le   timestamptz NOT NULL,
    version_modele text,
    message        text,
    repos_le       timestamptz                -- dernier déclenchement sans donnée nouvelle (onQueryIdle) : tout ce qui
                                              -- était écrit avant cet instant a été lu ; NULL tant qu'il n'y en a pas eu
);
CREATE TABLE supervision.lots_flux (          -- un micro-lot terminé : débit, durée, position atteinte
    id_requete  text NOT NULL,
    id_lot      bigint NOT NULL,
    flux        text NOT NULL,
    debut_le    timestamptz NOT NULL,
    duree_ms    bigint NOT NULL,
    nb_lus      bigint NOT NULL,
    offsets_fin jsonb,                        -- {"activites.brutes|0": 568610}, requêtes qui lisent Kafka seulement
    PRIMARY KEY (id_requete, id_lot)
);
-- Pas de contrainte « lues = valides + quarantaine + ... » : un bilan faux doit pouvoir être enregistré,
-- sinon la porte qualité ne le verrait jamais.
CREATE TABLE supervision.bilans_lots (
    id_requete     text NOT NULL,
    id_lot         bigint NOT NULL,           -- -1 : passage sans donnée nouvelle
    source         text NOT NULL CHECK (source IN ('activites', 'employes', 'habilitations', 'postes')),
    reglage        text NOT NULL,             -- v1 ou v2
    nb_lus         bigint NOT NULL,
    nb_valides     bigint NOT NULL,
    nb_quarantaine bigint NOT NULL,
    nb_doublons    bigint NOT NULL,
    nb_effaces     bigint NOT NULL,
    nb_tardifs     bigint NOT NULL,
    offsets_fin    jsonb NOT NULL,            -- prochaine position Kafka à lire, par partition
    ecrit_le       timestamptz NOT NULL DEFAULT now(),
    id_verdict     text,                      -- verdict qui a fermé ce lot ; NULL : lot à juger
    PRIMARY KEY (id_requete, id_lot, source)
);
CREATE TABLE supervision.controles_qualite (
    id_requete   text NOT NULL,
    id_lot       bigint NOT NULL,
    source       text NOT NULL,
    regle        text NOT NULL,
    criticite    text NOT NULL CHECK (criticite IN ('bloquante', 'majeure', 'mineure')),
    nb_controles bigint NOT NULL,             -- lignes auxquelles la règle s'applique
    nb_rejets    bigint NOT NULL,
    PRIMARY KEY (id_requete, id_lot, source, regle),
    FOREIGN KEY (id_requete, id_lot, source) REFERENCES supervision.bilans_lots ON DELETE CASCADE
);
CREATE TABLE supervision.cibles (             -- positions atteintes par Bronze : Silver doit aller jusque-là
    releve_le timestamptz PRIMARY KEY DEFAULT now(),
    positions jsonb NOT NULL
);
CREATE TABLE supervision.verdicts_qualite (
    id_verdict     text PRIMARY KEY,
    reglage        text NOT NULL,
    rendu_le       timestamptz NOT NULL DEFAULT now(),
    code           text NOT NULL CHECK (code IN ('conforme', 'derogation', 'aucune_nouveaute', 'incomplet',
                                                 'rien_controle', 'bilan_faux', 'non_conforme')),
    motifs         jsonb NOT NULL,
    derogation     text,
    nb_lus         bigint NOT NULL,
    version_silver bigint                     -- version Delta de silver/activites qui a été jugée
);
CREATE TABLE supervision.ecritures_tables (   -- fraîcheur de chaque table Delta
    couche        text NOT NULL CHECK (couche IN ('bronze', 'silver', 'gold')),
    nom_table     text NOT NULL,
    version_delta bigint NOT NULL,
    nb_lignes     bigint NOT NULL,
    ecrit_le      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (couche, nom_table, version_delta)
);
CREATE TABLE supervision.versions_actives (   -- la ligne la plus récente d'un domaine est en service
    domaine       text NOT NULL CHECK (domaine IN ('traitements', 'modele')),
    version       text NOT NULL,
    motif         text NOT NULL,
    active_depuis timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (domaine, active_depuis)
);
INSERT INTO supervision.versions_actives (domaine, version, motif)
VALUES ('traitements', 'v1', 'installation'), ('modele', 'regle', 'installation : règle simple, aucun modèle');
CREATE TABLE supervision.comparaisons_rejeu (
    compare_le timestamptz NOT NULL,
    code       text NOT NULL,
    libelle    text NOT NULL,
    valeur_v1  numeric,
    valeur_v2  numeric,
    bloquant   boolean NOT NULL,
    conforme   boolean,                       -- NULL : simple information
    PRIMARY KEY (compare_le, code)
);

-- ---------------------------------------------------------------- enquete : rempli par des personnes, jamais par le modèle
CREATE SCHEMA enquete;
CREATE TABLE enquete.decisions (
    id_alerte  text NOT NULL,
    decide_le  timestamptz NOT NULL DEFAULT now(),
    statut     text NOT NULL CHECK (statut IN ('en_examen', 'confirmee', 'ecartee')),
    motif      text NOT NULL CHECK (length(motif) >= 10),
    decide_par text NOT NULL,
    PRIMARY KEY (id_alerte, decide_le)
);
CREATE TABLE enquete.levees_anonymat (        -- une personne demande, une autre valide
    id_levee       integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id_alerte      text NOT NULL,
    employe_pseudo text NOT NULL,
    demandeur      text NOT NULL,
    valideur       text NOT NULL CHECK (valideur <> demandeur),
    motif          text NOT NULL CHECK (length(motif) >= 20),
    levee_le       timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------- public : tables publiées depuis Gold, lues par Superset
CREATE TABLE public.alertes (                 -- seule table publiée qui porte un pseudonyme
    id_alerte         text PRIMARY KEY,
    jour              date NOT NULL,
    premier_signal_le timestamp NOT NULL,
    dernier_signal_le timestamp NOT NULL CHECK (dernier_signal_le >= premier_signal_le),
    employe_pseudo    text NOT NULL,
    departement       text NOT NULL,
    role_metier       text NOT NULL,
    nb_signaux        integer NOT NULL CHECK (nb_signaux >= 1),
    score_max         double precision NOT NULL CHECK (score_max BETWEEN 0 AND 1),
    gravite           text NOT NULL CHECK (gravite IN ('faible', 'moyenne', 'elevee', 'critique')),
    rang_gravite      smallint NOT NULL CHECK (rang_gravite BETWEEN 0 AND 3),
    motif_principal   text NOT NULL,
    motifs_libelles   text NOT NULL,
    explication       text,
    version_modele    text NOT NULL,
    statut            text NOT NULL CHECK (statut IN ('nouvelle', 'en_examen', 'confirmee', 'ecartee'))
);
CREATE TABLE public.alertes_semaine (
    semaine         date NOT NULL,
    gravite         text NOT NULL,
    motif_principal text NOT NULL,
    nb_alertes      bigint NOT NULL,
    PRIMARY KEY (semaine, gravite, motif_principal)
);
CREATE TABLE public.cube_activite (           -- GROUP BY CUBE (mois, departement, type_evenement)
    niveau_agregat       smallint NOT NULL CHECK (niveau_agregat BETWEEN 0 AND 7), -- grouping_id : 0 détail, 5 département seul, 7 total
    mois                 date,
    departement          text,
    type_evenement       text,
    nb_employes          integer,
    nb_employes_signales integer,
    nb_evenements        bigint,
    nb_hors_horaires     bigint,
    nb_signaux           bigint,
    masque               boolean NOT NULL,    -- moins de 5 employés : mesures cachées
    UNIQUE NULLS NOT DISTINCT (niveau_agregat, mois, departement, type_evenement),
    CHECK (masque = (nb_employes IS NULL))
);
CREATE TABLE public.activite_heure (
    jour_semaine     smallint NOT NULL CHECK (jour_semaine BETWEEN 1 AND 7),
    jour_libelle     text NOT NULL,           -- « 1 lundi »
    heure            smallint NOT NULL CHECK (heure BETWEEN 0 AND 23),
    type_evenement   text NOT NULL,
    nb_evenements    bigint NOT NULL,
    nb_signaux       bigint NOT NULL,
    PRIMARY KEY (jour_semaine, heure, type_evenement)
);
CREATE TABLE public.indicateurs_jour (
    jour                  date PRIMARY KEY,
    nb_evenements         bigint NOT NULL,
    nb_employes_actifs    integer NOT NULL,
    nb_hors_horaires      bigint NOT NULL,
    nb_branchements_usb   bigint NOT NULL,
    nb_copies             bigint NOT NULL,
    nb_connexions_autrui  bigint NOT NULL,
    nb_signaux            bigint NOT NULL,
    nb_alertes            bigint NOT NULL
);
CREATE TABLE public.detection_scenarios (     -- personnes malveillantes retrouvées ou manquées, d'après le corrigé
    version_modele      text NOT NULL,
    periode             text NOT NULL CHECK (periode IN ('validation', 'test')),
    scenario            smallint NOT NULL,
    scenario_libelle    text NOT NULL,
    nb_personnes        integer NOT NULL,
    nb_detectees        integer NOT NULL CHECK (nb_detectees <= nb_personnes),
    delai_median_heures double precision,
    en_service          boolean NOT NULL,
    PRIMARY KEY (version_modele, periode, scenario)
);
CREATE TABLE public.courbe_charge (           -- personnes retrouvées selon le nombre d'alertes examinées par jour ouvré
    version_modele    text NOT NULL,
    periode           text NOT NULL CHECK (periode IN ('validation', 'test')),
    alertes_par_jour  integer NOT NULL,
    part_personnes    double precision NOT NULL CHECK (part_personnes BETWEEN 0 AND 1),
    precision_alertes double precision NOT NULL CHECK (precision_alertes BETWEEN 0 AND 1),
    en_service        boolean NOT NULL,
    PRIMARY KEY (version_modele, periode, alertes_par_jour)
);
CREATE TABLE public.departs_alertes (         -- alertes dans les semaines qui précèdent un départ
    semaines_avant_depart smallint PRIMARY KEY CHECK (semaines_avant_depart BETWEEN 0 AND 12),
    nb_employes           integer NOT NULL CHECK (nb_employes >= 5),
    nb_alertes            bigint NOT NULL,
    reference_pour_100    double precision NOT NULL
);
CREATE TABLE public.qualite_jour (
    traite_le    date NOT NULL,
    source       text NOT NULL,
    regle        text NOT NULL,
    criticite    text NOT NULL,
    nb_controles bigint NOT NULL,
    nb_rejets    bigint NOT NULL,
    PRIMARY KEY (traite_le, source, regle)
);
CREATE TABLE public.publications (
    table_publiee text NOT NULL,
    publiee_le    timestamptz NOT NULL DEFAULT now(),
    reglage       text NOT NULL,
    version_delta bigint NOT NULL,
    nb_lignes     bigint NOT NULL,
    PRIMARY KEY (table_publiee, publiee_le)
);

GRANT USAGE ON SCHEMA public, supervision TO vigie_lecture;
GRANT SELECT ON ALL TABLES IN SCHEMA public, supervision TO vigie_lecture;
RESET ROLE;
