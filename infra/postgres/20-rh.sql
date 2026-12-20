-- Base des ressources humaines : source suivie par Debezium, et coffre des clés de chiffrement.
\connect rh
ALTER SCHEMA public OWNER TO vigie_rh;
CREATE SCHEMA coffre AUTHORIZATION vigie_rh;     -- vigie_rh n'a pas le droit de créer un schéma dans la base
CREATE SCHEMA technique AUTHORIZATION vigie_rh;
SET ROLE vigie_rh;

CREATE TABLE public.employes (
    id_employe          varchar(7)   PRIMARY KEY CHECK (id_employe ~ '^[A-Z]{3}[0-9]{4}$'),
    nom_complet         varchar(60)  NOT NULL,
    courriel            varchar(80)  NOT NULL UNIQUE,
    fonction            varchar(40)  NOT NULL,
    unite_fonctionnelle varchar(40),
    departement         varchar(40),
    equipe              varchar(40),
    id_responsable      varchar(7) REFERENCES public.employes ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED,
    statut              varchar(10)  NOT NULL CHECK (statut IN ('actif', 'parti')),
    mois_depart         varchar(7),
    date_effet          timestamp(0) NOT NULL,
    origine             varchar(14)  NOT NULL CHECK (origine IN ('ldap', 'simulation', 'demonstration')),
    modifie_le          timestamptz  NOT NULL DEFAULT now(),
    CHECK ((statut = 'parti') = (mois_depart IS NOT NULL))
);
COMMENT ON COLUMN public.employes.nom_complet IS 'Identité directe : ne sort jamais de cette base';
COMMENT ON COLUMN public.employes.courriel    IS 'Identité directe : ne sort jamais de cette base';
COMMENT ON COLUMN public.employes.date_effet  IS 'Temps métier (2010-2011) : début de validité de cette version de la ligne';

CREATE TABLE public.habilitations (  -- pas de ligne = pas de droit
    id_employe        varchar(7)   NOT NULL REFERENCES public.employes ON DELETE CASCADE,
    type_habilitation varchar(16)  NOT NULL CHECK (type_habilitation IN ('administration', 'usb')),
    statut            varchar(10)  NOT NULL CHECK (statut IN ('active', 'suspendue', 'revoquee')),
    motif             varchar(20)  NOT NULL CHECK (motif IN ('fonction', 'usage_constate', 'regularisation', 'non_usage', 'depart')),
    date_effet        timestamp(0) NOT NULL,
    origine           varchar(14)  NOT NULL CHECK (origine IN ('ldap', 'simulation', 'demonstration')),
    modifie_le        timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (id_employe, type_habilitation)
);

-- Coffre : une clé par employé. Elle calcule son pseudonyme et chiffre ses messages ; la détruire les rend illisibles.
CREATE TABLE coffre.identites (
    id_employe     varchar(7)  PRIMARY KEY,
    employe_pseudo varchar(21) NOT NULL UNIQUE CHECK (employe_pseudo ~ '^E[0-9a-f]{20}$'),
    cle            bytea       NOT NULL CHECK (octet_length(cle) = 32),
    creee_le       timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE coffre.effacements (
    id_demande     varchar(40) PRIMARY KEY,
    employe_pseudo varchar(21) NOT NULL UNIQUE,
    empreinte_id   char(64)    NOT NULL UNIQUE,  -- reconnaît l'employé effacé sans garder son identifiant
    demande_le     timestamptz NOT NULL DEFAULT now()
);

-- Table technique : avancement du rejeu et battement de Debezium.
CREATE TABLE technique.avancement (
    mois              varchar(7)  PRIMARY KEY,
    lignes_confirmees integer     NOT NULL DEFAULT 0,
    termine_le        timestamptz
);
CREATE TABLE technique.battement (
    id       smallint    PRIMARY KEY CHECK (id = 1),
    battu_le timestamptz NOT NULL DEFAULT now()
);
INSERT INTO technique.battement (id) VALUES (1);

-- Seule la clé primaire est recopiée lors d'une suppression : une ligne effacée ne repart pas en entier dans Kafka.
ALTER TABLE public.employes      REPLICA IDENTITY DEFAULT;
ALTER TABLE public.habilitations REPLICA IDENTITY DEFAULT;
GRANT USAGE ON SCHEMA public, technique TO vigie_cdc;
GRANT SELECT ON public.employes, public.habilitations, technique.battement TO vigie_cdc;
GRANT UPDATE ON technique.battement TO vigie_cdc;
GRANT USAGE ON SCHEMA coffre TO vigie_traitements;
GRANT SELECT ON coffre.identites, coffre.effacements TO vigie_traitements;
RESET ROLE;

CREATE PUBLICATION vigie_pub FOR TABLE public.employes, public.habilitations, technique.battement;
