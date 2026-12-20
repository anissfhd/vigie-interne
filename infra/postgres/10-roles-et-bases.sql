-- Exécuté une seule fois par l'image postgres, quand le volume est vide. La base rh existe déjà (POSTGRES_DB).
\getenv mdp_rh          MDP_PG_RH
\getenv mdp_cdc         MDP_PG_CDC
\getenv mdp_traitements MDP_PG_TRAITEMENTS
\getenv mdp_airflow     MDP_PG_AIRFLOW
\getenv mdp_mlflow      MDP_PG_MLFLOW
\getenv mdp_superset    MDP_PG_SUPERSET
\getenv mdp_lecture     MDP_PG_LECTURE

CREATE ROLE vigie_rh          LOGIN PASSWORD :'mdp_rh';              -- application RH et coffre des clés
CREATE ROLE vigie_cdc         LOGIN REPLICATION PASSWORD :'mdp_cdc'; -- Debezium
CREATE ROLE vigie_traitements LOGIN PASSWORD :'mdp_traitements';     -- Spark : lit le coffre, écrit analytics
CREATE ROLE airflow           LOGIN PASSWORD :'mdp_airflow';
CREATE ROLE mlflow            LOGIN PASSWORD :'mdp_mlflow';
CREATE ROLE superset          LOGIN PASSWORD :'mdp_superset';
CREATE ROLE vigie_lecture     LOGIN PASSWORD :'mdp_lecture';         -- Superset et supervision : lecture seule

CREATE DATABASE analytics OWNER vigie_traitements;
CREATE DATABASE airflow   OWNER airflow;
CREATE DATABASE mlflow    OWNER mlflow;
CREATE DATABASE superset  OWNER superset;

REVOKE CONNECT ON DATABASE rh, analytics, airflow, mlflow, superset FROM PUBLIC;
GRANT CONNECT ON DATABASE rh TO vigie_rh, vigie_cdc, vigie_traitements;
GRANT CONNECT ON DATABASE analytics TO vigie_lecture;
