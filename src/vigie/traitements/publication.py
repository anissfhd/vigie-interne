"""Publication : copie les résultats de Gold dans la base analytics (schéma public), que lit Superset.

Lancement : python -m vigie.traitements.publication --reglage v1   (sans --reglage : le réglage en service)

1. Contrôles avant tout envoi (code 2 si l'un est faux, et rien ne change dans PostgreSQL) : les tables de l'étoile du
   réglage existent et viennent du même calcul de Gold (même étiquette dans leur journal Delta) ; chaque alerte retrouve
   son employé dans dim_employe.
2. Spark calcule les petites tables agrégées, puis les ramène au pilote : quelques milliers de lignes au plus.
3. Une seule transaction PostgreSQL remplace toutes les tables publiques : DELETE puis INSERT, le statut des alertes repris
   des décisions des analystes (enquete.decisions), une ligne par table dans public.publications. Jusqu'au COMMIT, les
   lecteurs voient l'ancienne version (MVCC) ; TRUNCATE les bloquerait. Au moindre écart (contrainte violée, nombre de
   lignes différent de Gold), tout est annulé et l'ancienne version reste en service.

gold.detection_personnes n'est jamais publiée telle quelle : seuls des comptes par scénario et par charge le sont.
"""
from __future__ import annotations

import argparse
import sys
import time
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vigie import config
from vigie.profil import REGLAGES
from vigie.traitements import commun as c
from vigie.traitements.gold import INCONNU, TABLES_DU_REGLAGE, Refus, effaces, sans_effaces
from vigie.traitements.schemas import MOTIFS_LIBELLES, SCENARIOS_LIBELLES

RANG_GRAVITE = {"faible": 0, "moyenne": 1, "elevee": 2, "critique": 3}
BUDGET_REFERENCE = 5        # alertes par jour ouvré retenues par défaut (modele.md 9.1)
PERIODES = ("validation", "test")
SEMAINES_AVANT_DEPART = 12
EXPLICATION = "ARRAY<STRUCT<variable: STRING, valeur: DOUBLE, texte: STRING>>"
INSTANT = "yyyy-MM-dd HH:mm:ss.SSSSSS"  # les instants partent en texte UTC : aucun fuseau local ne s'en mêle
COLONNES = {
    "alertes": ("id_alerte", "jour", "premier_signal_le", "dernier_signal_le", "employe_pseudo", "departement",
                "role_metier", "nb_signaux", "score_max", "gravite", "rang_gravite", "motif_principal", "motifs_libelles",
                "explication", "version_modele", "statut"),
    "alertes_semaine": ("semaine", "gravite", "motif_principal", "nb_alertes"),
    "cube_activite": ("niveau_agregat", "mois", "departement", "type_evenement", "nb_employes", "nb_employes_signales",
                      "nb_evenements", "nb_hors_horaires", "nb_signaux", "masque"),
    "activite_heure": ("jour_semaine", "jour_libelle", "heure", "type_evenement", "nb_evenements", "nb_signaux"),
    "indicateurs_jour": ("jour", "nb_evenements", "nb_employes_actifs", "nb_hors_horaires", "nb_branchements_usb",
                         "nb_copies", "nb_connexions_autrui", "nb_signaux", "nb_alertes"),
    "detection_scenarios": ("version_modele", "periode", "scenario", "scenario_libelle", "nb_personnes", "nb_detectees",
                            "delai_median_heures", "en_service"),
    "courbe_charge": ("version_modele", "periode", "alertes_par_jour", "part_personnes", "precision_alertes", "en_service"),
    "departs_alertes": ("semaines_avant_depart", "nb_employes", "nb_alertes", "reference_pour_100"),
}
QUALITE_JOUR = """
    INSERT INTO public.qualite_jour (traite_le, source, regle, criticite, nb_controles, nb_rejets)
    SELECT (b.ecrit_le AT TIME ZONE 'UTC')::date, q.source, q.regle, max(q.criticite), sum(q.nb_controles), sum(q.nb_rejets)
    FROM supervision.controles_qualite q JOIN supervision.bilans_lots b USING (id_requete, id_lot, source)
    WHERE b.reglage = %s GROUP BY 1, 2, 3"""
STATUTS = """
    UPDATE public.alertes a SET statut = d.statut
    FROM (SELECT DISTINCT ON (id_alerte) id_alerte, statut FROM enquete.decisions ORDER BY id_alerte, decide_le DESC) d
    WHERE a.id_alerte = d.id_alerte"""


@dataclass
class Envoi:
    """Une table publique et ses nouvelles lignes."""
    table: str
    lignes: list[tuple]
    version_delta: int  # version de la table Gold d'origine ; -1 pour une table qui ne vient pas du lac


class Ecart(RuntimeError):
    """PostgreSQL ne contient pas ce qui a été envoyé : la transaction est annulée."""


# --- Contrôles avant envoi ----------------------------------------------------------------------------------------------

def etiquette_gold(spark: SparkSession, table: str, reglage: str) -> str | None:
    """Étiquette du dernier calcul de Gold qui a écrit la table. Les commits sans étiquette (OPTIMIZE, VACUUM,
    suppression par l'effacement) sont ignorés : ils ne changent pas le calcul d'où viennent les lignes."""
    historique = spark.sql(f"DESCRIBE HISTORY delta.`{c.chemin('gold', table, reglage)}`")
    ligne = (historique.where(F.col("userMetadata").startswith("gold|")).orderBy(F.desc("version"))
             .select("userMetadata").first())
    return ligne[0] if ligne else None


def verifier_meme_calcul(spark: SparkSession, reglage: str) -> str:
    """Les tables du réglage viennent toutes du même calcul de Gold : sinon, une partie est d'avant et une partie d'après."""
    absentes = [table for table in TABLES_DU_REGLAGE + ("dim_employe", "dim_activite") if not c.existe(spark, "gold", table, reglage)]
    if absentes:
        raise Refus(f"tables Gold absentes pour {reglage} : {', '.join(absentes)} ; lancer d'abord Gold")
    etiquettes = {table: etiquette_gold(spark, table, reglage) for table in TABLES_DU_REGLAGE}
    if len(set(etiquettes.values())) != 1 or None in etiquettes.values():
        raise Refus("les tables Gold ne viennent pas du même calcul : " + ", ".join(f"{t} = {e}" for t, e in etiquettes.items()))
    return next(iter(etiquettes.values()))


# --- Tables à publier (Spark, petits résultats) -------------------------------------------------------------------------

def vers_lignes(df: DataFrame, table: str) -> list[tuple]:
    return [tuple(ligne) for ligne in df.select(*COLONNES[table]).collect()]


def alertes_gold(spark: SparkSession, reglage: str, registre: DataFrame) -> DataFrame:
    """fait_alertes avec l'employé de sa version (pseudonyme, département, rôle). Une alerte sans ligne dans dim_employe
    est une erreur : Gold n'a pas été recalculé après un changement de la dimension."""
    dim = c.lire(spark, "gold", "dim_employe").select("employe_sk", "employe_pseudo", "departement", "role_metier")
    jointes = c.lire(spark, "gold", "fait_alertes", reglage).join(F.broadcast(dim), "employe_sk", "left")
    orphelines = jointes.where(F.col("employe_pseudo").isNull()).count()
    if orphelines:
        raise Refus(f"{orphelines} alertes sans ligne dans dim_employe : relancer Gold")
    return sans_effaces(jointes, registre)


def texte_explication(colonne: str = "explication") -> F.Column:
    """Liste JSON de vigie.regles.expliquer -> phrases séparées par « ; ». Un texte qui n'est pas du JSON reste tel quel."""
    lue = F.from_json(F.col(colonne), EXPLICATION)
    phrases = F.array_join(F.filter(F.transform(lue, lambda raison: raison["texte"]), lambda t: t.isNotNull()), " ; ")
    return F.coalesce(F.when(phrases != "", phrases), F.when(lue.isNull(), F.col(colonne)))


def libelles(colonne: str = "motifs") -> F.Column:
    """Textes des motifs, dans l'ordre de priorité de schemas.MOTIFS_LIBELLES."""
    textes = F.array(*[F.when(F.array_contains(F.col(colonne), code), F.lit(texte)) for code, texte in MOTIFS_LIBELLES.items()])
    return F.array_join(F.filter(textes, lambda t: t.isNotNull()), " ; ")


def rang_gravite(colonne: str = "gravite") -> F.Column:
    rang = F.lit(None).cast("int")
    for gravite, valeur in RANG_GRAVITE.items():
        rang = F.when(F.col(colonne) == gravite, F.lit(valeur)).otherwise(rang)
    return rang


def alertes_publiques(alertes: DataFrame) -> DataFrame:
    return alertes.select(
        "id_alerte", "jour", F.date_format("premier_signal_le", INSTANT).alias("premier_signal_le"),
        F.date_format("dernier_signal_le", INSTANT).alias("dernier_signal_le"), "employe_pseudo", "departement", "role_metier",
        "nb_signaux", "score_max", "gravite", rang_gravite().alias("rang_gravite"), "motif_principal",
        libelles().alias("motifs_libelles"), texte_explication().alias("explication"), "version_modele",
        F.lit("nouvelle").alias("statut"))


def alertes_semaine(alertes: DataFrame) -> DataFrame:
    semaine = F.to_date(F.date_trunc("week", F.col("jour").cast("timestamp")))
    return alertes.groupBy(semaine.alias("semaine"), "gravite", "motif_principal").agg(F.count("*").alias("nb_alertes"))


def activite_heure(spark: SparkSession, reglage: str) -> DataFrame:
    """Heatmap jour × heure de l'historique rejoué, par type d'événement."""
    temps = c.lire(spark, "gold", "dim_temps", reglage).select("temps_id", "jour_semaine", "jour_libelle", "heure")
    types = c.lire(spark, "gold", "dim_activite").select("activite_id", "type_evenement")
    return (c.lire(spark, "gold", "fait_activites", reglage).where(F.col("origine") == "rejeu")
            .join(F.broadcast(temps), "temps_id").join(F.broadcast(types), "activite_id")
            .groupBy("jour_semaine", "jour_libelle", "heure", "type_evenement")
            .agg(F.count("*").alias("nb_evenements"), F.count(F.when(F.col("est_signale"), True)).alias("nb_signaux")))


def departs_alertes(spark: SparkSession, reglage: str, alertes: DataFrame) -> DataFrame:
    """Alertes dans les 12 semaines qui précèdent un départ, et taux de référence des employés sans départ connu.

    semaine s avant le départ : jours d tels que floor((départ - d) / 7) = s. Un employé ne compte pour la semaine s que
    si elle est entièrement observée. Une ligne n'est publiée que pour 5 employés au moins (comme le cube).
    """
    dim = c.lire(spark, "gold", "dim_employe").where(F.col("employe_sk") != INCONNU)
    departs = dim.where(F.col("statut") == "parti").groupBy("employe_pseudo").agg(F.to_date(F.min("valide_du")).alias("depart"))
    bornes = (c.lire(spark, "gold", "fait_activites", reglage).where(F.col("origine") == "rejeu")
              .agg(F.to_date(F.min("horodatage")).alias("debut"), F.to_date(F.max("horodatage")).alias("fin")).first())
    vide = spark.createDataFrame([], "semaines_avant_depart INT, nb_employes BIGINT, nb_alertes BIGINT, reference_pour_100 DOUBLE")
    if bornes["debut"] is None:
        return vide
    # une alerte sans version d'employé connue (INCONNU) ne compte ni parmi les départs ni dans la référence
    rejeu = alertes.where((F.col("origine") == "rejeu") & (F.col("employe_sk") != INCONNU))
    nb_sans_depart = dim.select("employe_pseudo").distinct().join(departs, "employe_pseudo", "left_anti").count()
    semaines_observees = ((bornes["fin"] - bornes["debut"]).days + 1) / 7
    if not nb_sans_depart:
        return vide
    reference = 100 * rejeu.join(departs, "employe_pseudo", "left_anti").count() / (nb_sans_depart * semaines_observees)
    s = F.col("semaines_avant_depart")
    exposes = (departs.crossJoin(spark.range(SEMAINES_AVANT_DEPART + 1).select(F.col("id").cast("int").alias("semaines_avant_depart")))
               .where((F.date_sub("depart", s * 7 + 6) >= F.lit(bornes["debut"])) & (F.date_sub("depart", s * 7) <= F.lit(bornes["fin"]))))
    vues = (rejeu.join(departs, "employe_pseudo")
            .withColumn("semaines_avant_depart", F.floor(F.datediff("depart", "jour") / 7).cast("int"))
            .join(exposes.select("employe_pseudo", "semaines_avant_depart"), ["employe_pseudo", "semaines_avant_depart"]))
    return (exposes.groupBy("semaines_avant_depart").agg(F.count("*").alias("nb_employes"))
            .join(vues.groupBy("semaines_avant_depart").agg(F.count("*").alias("nb_alertes")), "semaines_avant_depart", "left")
            .where(F.col("nb_employes") >= 5)
            .select("semaines_avant_depart", "nb_employes", F.coalesce(F.col("nb_alertes"), F.lit(0).cast("bigint")).alias("nb_alertes"),
                    F.lit(float(reference)).alias("reference_pour_100")))


def libelle_scenario(colonne: str = "scenario") -> F.Column:
    texte = F.concat(F.lit("scénario "), F.col(colonne).cast("string"))
    for numero, libelle in SCENARIOS_LIBELLES.items():
        texte = F.when(F.col(colonne) == numero, F.lit(libelle)).otherwise(texte)
    return texte


def evaluation(spark: SparkSession, reglage: str) -> tuple[DataFrame | None, DataFrame | None]:
    """detection_scenarios et courbe_charge, tirées de la dernière session d'évaluation du réglage (module modèle).

    La session la plus récente (plus grand mesure_le) contient la règle, les candidats et le modèle en service renotés
    sur les mêmes événements. Personnes retrouvées au budget de référence (5 alertes par jour ouvré) par scénario ;
    courbe : part des personnes retrouvées et précision par journée (mesure « precision_journee ») pour chaque budget.
    Sans ces tables, rien n'est publié pour elles.
    """
    if not (c.existe(spark, "gold", "detection_personnes") and c.existe(spark, "gold", "mesures_modeles")):
        return None, None
    mesures = c.lire(spark, "gold", "mesures_modeles").where(F.col("reglage") == reglage)
    derniere = mesures.groupBy("session").agg(F.max("mesure_le").alias("le")).orderBy(F.desc("le"), F.desc("session")).first()
    if derniere is None:
        return None, None
    session = F.col("session") == derniere["session"]
    versions = (mesures.where(session & F.col("version_modele").isNotNull())
                .groupBy("algorithme").agg(F.max("version_modele").alias("_version")))
    en_service = c.version_active("modele")

    def avec_version(df: DataFrame) -> DataFrame:
        return (df.join(F.broadcast(versions), "algorithme", "left")
                .withColumn("version_modele", F.coalesce(F.col("_version"), F.col("algorithme"))).drop("_version"))

    personnes = avec_version(c.lire(spark, "gold", "detection_personnes")
                             .where((F.col("reglage") == reglage) & session & F.col("periode").isin(*PERIODES)))
    retrouvee = F.col("premiere_alerte").isNotNull()
    scenarios = (personnes.where(F.col("budget") == BUDGET_REFERENCE)
                 .groupBy("version_modele", "periode", "scenario")
                 .agg(F.countDistinct("personne_pseudo").alias("nb_personnes"),
                      F.countDistinct(F.when(retrouvee, F.col("personne_pseudo"))).alias("nb_detectees"),
                      F.median(F.when(retrouvee, F.col("delai_heures"))).alias("delai_median_heures"))
                 .withColumn("scenario_libelle", libelle_scenario())
                 .withColumn("en_service", F.col("version_modele") == F.lit(en_service)))
    parts = (personnes.groupBy("version_modele", "periode", "budget")
             .agg((F.countDistinct(F.when(retrouvee, F.col("personne_pseudo"))) / F.countDistinct("personne_pseudo")).alias("part_personnes")))
    precisions = (avec_version(mesures.where(session & (F.col("mesure") == "precision_journee") & F.col("budget").isNotNull()
                                             & F.col("scenario").isNull() & F.col("valeur").isNotNull() & F.col("periode").isin(*PERIODES)))
                  .groupBy("version_modele", "periode", "budget").agg(F.max("valeur").alias("precision_alertes")))
    courbe = (parts.join(precisions, ["version_modele", "periode", "budget"])
              .select("version_modele", "periode", F.col("budget").alias("alertes_par_jour"), "part_personnes", "precision_alertes",
                      (F.col("version_modele") == F.lit(en_service)).alias("en_service")))
    return scenarios, courbe


def preparer(spark: SparkSession, reglage: str) -> list[Envoi]:
    """Toutes les tables publiques sauf qualite_jour, qui est recopiée par PostgreSQL lui-même."""
    def version(table: str, de_reglage: bool = True) -> int:
        return c.version_actuelle(spark, "gold", table, reglage if de_reglage else "v1")

    registre = effaces(spark)
    alertes = alertes_gold(spark, reglage, registre).persist()
    try:
        envois = [
            Envoi("alertes", vers_lignes(alertes_publiques(alertes), "alertes"), version("fait_alertes")),
            Envoi("alertes_semaine", vers_lignes(alertes_semaine(alertes), "alertes_semaine"), version("fait_alertes")),
            Envoi("cube_activite", vers_lignes(c.lire(spark, "gold", "cube_activite", reglage), "cube_activite"), version("cube_activite")),
            Envoi("activite_heure", vers_lignes(activite_heure(spark, reglage), "activite_heure"), version("fait_activites")),
            Envoi("indicateurs_jour", vers_lignes(c.lire(spark, "gold", "indicateurs_jour", reglage), "indicateurs_jour"),
                  version("indicateurs_jour")),
            Envoi("departs_alertes", vers_lignes(departs_alertes(spark, reglage, alertes), "departs_alertes"), version("fait_alertes")),
        ]
    finally:
        alertes.unpersist()
    scenarios, courbe = evaluation(spark, reglage)
    envois.append(Envoi("detection_scenarios", vers_lignes(scenarios, "detection_scenarios") if scenarios is not None else [],
                        version("detection_personnes", False) if scenarios is not None else -1))
    envois.append(Envoi("courbe_charge", vers_lignes(courbe, "courbe_charge") if courbe is not None else [],
                        version("mesures_modeles", False) if courbe is not None else -1))
    return envois


# --- Bascule dans PostgreSQL --------------------------------------------------------------------------------------------

def basculer(envois: list[Envoi], reglage: str, avant_validation: Callable | None = None) -> dict[str, int]:
    """Remplace toutes les tables publiques dans une seule transaction. Rend le nombre de lignes de chaque table.

    `avant_validation(curseur)` est appelé juste avant le COMMIT : les tests y vérifient qu'un autre lecteur voit encore
    l'ancienne version. Une exception, où qu'elle survienne, annule tout.
    """
    from psycopg2.extras import execute_values

    with closing(config.pg("analytics")) as connexion:
        try:
            with connexion.cursor() as curseur:
                nombres = {}
                for envoi in envois:
                    curseur.execute(f"DELETE FROM public.{envoi.table}")
                    if envoi.lignes:
                        execute_values(curseur, f"INSERT INTO public.{envoi.table} ({', '.join(COLONNES[envoi.table])}) VALUES %s",
                                       envoi.lignes, page_size=1000)
                    curseur.execute(f"SELECT count(*) FROM public.{envoi.table}")
                    nombres[envoi.table] = curseur.fetchone()[0]
                    if nombres[envoi.table] != len(envoi.lignes):
                        raise Ecart(f"public.{envoi.table} : {nombres[envoi.table]} lignes au lieu de {len(envoi.lignes)}")
                curseur.execute(STATUTS)
                curseur.execute("DELETE FROM public.qualite_jour")
                curseur.execute(QUALITE_JOUR, (reglage,))
                nombres["qualite_jour"] = curseur.rowcount
                journal = [(e.table, reglage, e.version_delta, nombres[e.table]) for e in envois]
                journal.append(("qualite_jour", reglage, -1, nombres["qualite_jour"]))
                execute_values(curseur, "INSERT INTO public.publications (table_publiee, reglage, version_delta, nb_lignes) VALUES %s",
                               journal)
                if avant_validation is not None:
                    avant_validation(curseur)
            connexion.commit()
        except Exception:
            connexion.rollback()
            raise
    return nombres


def publier(spark: SparkSession, reglage: str, avant_validation: Callable | None = None) -> int:
    debut = time.monotonic()
    import psycopg2

    try:
        etiquette = verifier_meme_calcul(spark, reglage)
        envois = preparer(spark, reglage)
        nombres = basculer(envois, reglage, avant_validation)
    except Refus as refus:
        print(f"Publication refusée : {refus}. L'ancienne publication reste en service.")
        return 2
    except Ecart as erreur:
        print(f"Publication annulée : {erreur}. L'ancienne publication reste en service.")
        return 2
    except psycopg2.Error as erreur:  # jamais le message de PostgreSQL : il cite les valeurs de la ligne refusée
        print(f"Publication annulée : erreur PostgreSQL ({config.erreur_pg(erreur)}). L'ancienne publication reste en service.")
        return 2
    mesures = {f"publication_{reglage}_nb_{table}": n for table, n in nombres.items()}
    mesures[f"publication_{reglage}_duree_s"] = {"valeur": round(time.monotonic() - debut, 1), "decimales": 1, "unite": "s"}
    config.ecrire_mesures(f"publication_{reglage}", mesures)
    print(f"Publication {reglage} ({etiquette}) : " + ", ".join(f"{table} {n}" for table, n in nombres.items()))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Copie les résultats de Gold dans analytics, en une transaction.")
    parser.add_argument("--reglage", choices=sorted(REGLAGES), help="v1 ou v2 ; par défaut, le réglage en service")
    args = parser.parse_args(argv)
    reglage = c.reglage_demande(args.reglage)
    try:
        with c.verrou("publication"):
            return publier(c.session(f"publication_{reglage}"), reglage)
    except c.Occupe:
        print("Une autre publication est en cours.")
        return 2


if __name__ == "__main__":
    sys.exit(main())
