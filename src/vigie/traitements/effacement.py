"""Effacement, côté Spark : retire du lac toutes les lignes des personnes inscrites au registre des effacements.

Lancement : python -m vigie.traitements.effacement             (fichiers retirés par VACUUM après 7 jours)
            python -m vigie.traitements.effacement --immediat  (démonstration : tout de suite ; refusé si un flux tourne)

Le registre (coffre.effacements, base rh) est rempli par la commande d'effacement du module sources, qui détruit aussi la
clé de la personne : ses messages Kafka sont dès lors illisibles. Ce travail fait le reste, dans l'ordre :

1. les faits de l'étoile rattachés à ses versions d'employé (par employe_sk, AVANT de supprimer ces versions) ;
2. toutes les lignes dont employe_pseudo, personne_pseudo ou kafka_cle porte son pseudonyme, dans Bronze, Silver et Gold,
   tables _v2 et _flux comprises ;
3. silver.postes : le titulaire devient NULL et le poste reste, comme après la republication de ref.postes sans titulaire ;
4. bronze.cdc_rh et bronze.postes, où l'identifiant est en clair : il est retrouvé par son empreinte au registre (HMAC avec
   VIGIE_CLE_REGISTRE), jamais lu en argument ni affiché ;
5. public.alertes (base analytics) : ses alertes déjà publiées ;
6. VACUUM de chaque table, puis vérification : plus aucune ligne pour ces personnes, sinon le code 2.

bronze.activites ne contient que des messages chiffrés avec une clé détruite, mais sa clé Kafka est le pseudonyme : ces
lignes sont supprimées, comme le prévoit la conception (traitements.md 9.4). Rien n'est perdu : le rejeu Kappa part de Kafka.

Chaque suppression passe par MERGE avec une source construite en mémoire : le journal Delta ne garde que la condition (des
noms de colonnes), jamais un pseudonyme ni un identifiant. Relancer le travail ne supprime rien de plus. Le cube et les
indicateurs, où la personne n'est qu'un compte parmi d'autres, sont recalculés par le prochain Gold, puis publiés.
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from contextlib import closing

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vigie import config
from vigie.pseudo import empreinte_registre
from vigie.traitements import commun as c
from vigie.traitements.maintenance import RETENTION_NORMALE, flux_actifs, vacuum

# (couche, table, colonnes qui portent le pseudonyme d'un employé), dans l'ordre de suppression
PAR_PSEUDONYME = (
    ("bronze", "activites", ("kafka_cle",)),
    ("silver", "activites", ("employe_pseudo",)),
    ("silver", "quarantaine", ("employe_pseudo",)),
    ("silver", "etiquettes", ("employe_pseudo", "personne_pseudo")),
    ("gold", "variables", ("employe_pseudo",)),
    ("gold", "profils", ("employe_pseudo",)),
    ("gold", "scores", ("employe_pseudo",)),
    ("gold", "signaux", ("employe_pseudo",)),
    ("gold", "alertes", ("employe_pseudo",)),
    ("gold", "scores_flux", ("employe_pseudo",)),
    ("gold", "signaux_flux", ("employe_pseudo",)),
    ("gold", "alertes_flux", ("employe_pseudo",)),
    ("gold", "detection_personnes", ("personne_pseudo",)),
    ("gold", "dim_employe", ("employe_pseudo",)),     # après les faits, qui ont besoin de ses clés
    ("silver", "employes", ("employe_pseudo",)),      # en dernier : les clés des faits se recalculent aussi d'ici
    ("silver", "habilitations", ("employe_pseudo",)),
)
PAR_CLE_EMPLOYE = (("gold", "fait_activites"), ("gold", "fait_alertes"))
PAR_IDENTIFIANT = (  # tables qui recopient des messages Kafka où l'identifiant est en clair
    ("bronze", "cdc_rh", "get_json_object(t.kafka_cle, '$.id_employe')"),
    ("bronze", "postes", "get_json_object(CAST(t.valeur AS STRING), '$.id_employe_attribue')"),
)
TITULAIRES = ("silver", "postes", "titulaire_pseudo")


def variantes(couche: str, table: str) -> tuple[str, ...]:
    return ("v1", "v2") if (couche, table) in c.schemas.SELON_REGLAGE else ("v1",)


def nom_complet(couche: str, table: str, reglage: str) -> str:
    return f"{couche}.{table}{c.suffixe(couche, table, reglage)}"


def compter(spark: SparkSession, couche: str, table: str, reglage: str, condition: str, source: DataFrame) -> int:
    """Lignes de la table (alias t) qui correspondent à au moins une ligne de `source` (alias s)."""
    cible = c.lire(spark, couche, table, reglage).alias("t")
    return cible.join(F.broadcast(source.alias("s")), F.expr(condition), "left_semi").count()


def supprimer(spark: SparkSession, couche: str, table: str, reglage: str, condition: str, source: DataFrame) -> int:
    """Supprime les lignes visées par `condition` ; rend leur nombre. Aucune écriture s'il n'y en a pas."""
    from delta.tables import DeltaTable

    nombre = compter(spark, couche, table, reglage, condition, source)
    if nombre:
        (DeltaTable.forPath(spark, c.chemin(couche, table, reglage)).alias("t")
         .merge(source.alias("s"), condition).whenMatchedDelete().execute())
    return nombre


def cles_effacees(spark: SparkSession, personnes: DataFrame) -> DataFrame:
    """employe_sk des versions des personnes effacées, tirées de dim_employe ET de silver.employes (même formule que Gold) :
    après une coupure entre deux étapes, l'une des deux suffit encore à les retrouver."""
    cles = set()
    lots = []
    if c.existe(spark, "gold", "dim_employe"):
        lots.append(c.lire(spark, "gold", "dim_employe").select("employe_pseudo", "employe_sk"))
    if c.existe(spark, "silver", "employes"):
        lots.append(c.lire(spark, "silver", "employes")
                    .select("employe_pseudo", F.xxhash64("employe_pseudo", "valide_du").alias("employe_sk")))
    for lot in lots:
        cles |= {ligne[0] for ligne in lot.join(F.broadcast(personnes), "employe_pseudo", "left_semi").select("employe_sk").collect()}
    return spark.createDataFrame([(cle,) for cle in sorted(cles)], "employe_sk BIGINT")


def identifiants_effaces(spark: SparkSession) -> DataFrame | None:
    """Identifiants en clair de Bronze RH dont l'empreinte est au registre, dans une table en mémoire jamais affichée.

    None si la clé du registre manque : ces deux tables ne peuvent alors pas être nettoyées.
    """
    empreintes = {e for (e,) in c.executer("rh", "SELECT empreinte_id FROM coffre.effacements")}
    lus = [c.lire(spark, couche, table).alias("t").select(F.expr(expression).alias("id_employe"))
           for couche, table, expression in PAR_IDENTIFIANT if c.existe(spark, couche, table)]
    if not empreintes or not lus:
        return spark.createDataFrame([], "id_employe STRING")
    if not os.environ.get("VIGIE_CLE_REGISTRE"):
        return None
    cle = config.cle("VIGIE_CLE_REGISTRE")
    tous = lus[0]
    for lot in lus[1:]:
        tous = tous.unionByName(lot)
    presents = [ligne[0] for ligne in tous.where(F.col("id_employe").isNotNull()).distinct().collect()]
    retenus = sorted(i for i in presents if empreinte_registre(cle, i) in empreintes)
    return spark.createDataFrame([(i,) for i in retenus], "id_employe STRING")


def retirer_publiees(pseudos: list[str]) -> int:
    """Alertes déjà publiées dans analytics. VACUUM FULL ensuite : un VACUUM simple garderait l'espace dans le fichier."""
    if not pseudos or not config.suivi_actif():
        return 0
    with closing(config.pg("analytics")) as connexion, connexion, connexion.cursor() as curseur:
        curseur.execute("DELETE FROM public.alertes WHERE employe_pseudo = ANY(%s)", (pseudos,))
        nombre = curseur.rowcount
    if nombre:
        with closing(config.pg("analytics")) as connexion:
            connexion.autocommit = True
            with connexion.cursor() as curseur:
                curseur.execute("VACUUM FULL public.alertes")
    return nombre


def consignes_flux(reglages: tuple[str, ...] = ("v1", "v2")) -> list[str]:
    """Ce que le flux doit faire après un effacement. L'état de la requête score garde un profil par employé, personne
    effacée comprise ; ce point de reprise appartient au module flux, ce travail n'y touche pas."""
    return [f"requête score ({r}) : l'arrêter, supprimer {c.point_reprise('score', r)}, puis la réamorcer depuis "
            f"gold.profils{c.suffixe('gold', 'profils', r)}, déjà sans la personne" for r in reglages]


def etapes(spark: SparkSession, personnes: DataFrame, cles: DataFrame, identifiants: DataFrame | None):
    """(couche, table, réglage, condition, source) de chaque suppression, dans l'ordre. Sert aussi à la vérification."""
    for couche, table in PAR_CLE_EMPLOYE:
        for reglage in variantes(couche, table):
            yield couche, table, reglage, "t.employe_sk = s.employe_sk", cles
    for couche, table, colonnes in PAR_PSEUDONYME:
        for reglage in variantes(couche, table):
            yield couche, table, reglage, " OR ".join(f"t.{colonne} = s.employe_pseudo" for colonne in colonnes), personnes
    if identifiants is not None:
        for couche, table, expression in PAR_IDENTIFIANT:
            yield couche, table, "v1", f"{expression} = s.id_employe", identifiants


def liberer_postes(spark: SparkSession, personnes: DataFrame) -> int:
    """silver.postes : titulaire effacé -> NULL. Le poste et son type restent utiles à l'étoile."""
    from delta.tables import DeltaTable

    couche, table, colonne = TITULAIRES
    if not c.existe(spark, couche, table):
        return 0
    condition = f"t.{colonne} = s.employe_pseudo"
    nombre = compter(spark, couche, table, "v1", condition, personnes)
    if nombre:
        (DeltaTable.forPath(spark, c.chemin(couche, table)).alias("t").merge(personnes.alias("s"), condition)
         .whenMatchedUpdate(set={colonne: "CAST(NULL AS STRING)"}).execute())
    return nombre


def effacer(spark: SparkSession, retention_heures: int) -> int:
    debut = time.monotonic()
    if not config.suivi_actif():
        print("Effacement impossible : le registre (base rh) n'est pas joignable quand VIGIE_SUIVI=non.")
        return 2
    if retention_heures < RETENTION_NORMALE and (actifs := flux_actifs()):
        print(f"--immediat refusé : flux encore actifs ({', '.join(actifs)}). Les arrêter d'abord.")
        return 2
    personnes = c.effaces(spark).persist()
    pseudos = [ligne[0] for ligne in personnes.collect()]
    supprimees: dict[str, int] = {}
    nb_postes = nb_publiees = nb_fichiers = restantes = 0
    identifiants = None
    chemins = []
    try:
        if pseudos:
            cles = cles_effacees(spark, personnes).persist()
            identifiants = identifiants_effaces(spark)
            for couche, table, reglage, condition, source in etapes(spark, personnes, cles, identifiants):
                if c.existe(spark, couche, table, reglage):
                    supprimees[nom_complet(couche, table, reglage)] = supprimer(spark, couche, table, reglage, condition, source)
            nb_postes = liberer_postes(spark, personnes)
            nb_publiees = retirer_publiees(pseudos)
            touchees = [(couche, table, reglage) for couche, table, reglage, *_ in etapes(spark, personnes, cles, identifiants)]
            touchees.append(TITULAIRES[:2] + ("v1",))
            chemins = sorted({c.chemin(couche, table, reglage) for couche, table, reglage in touchees
                              if c.existe(spark, couche, table, reglage)})
            for chemin in chemins:
                nb_fichiers += vacuum(spark, chemin, retention_heures)
            restantes = sum(compter(spark, couche, table, reglage, condition, source)
                            for couche, table, reglage, condition, source in etapes(spark, personnes, cles, identifiants)
                            if c.existe(spark, couche, table, reglage))
            if c.existe(spark, *TITULAIRES[:2]):
                restantes += compter(spark, *TITULAIRES[:2], "v1", f"t.{TITULAIRES[2]} = s.employe_pseudo", personnes)
            cles.unpersist()
    finally:
        personnes.unpersist()
    par_couche = {couche: sum(n for nom, n in supprimees.items() if nom.startswith(couche + ".")) for couche in ("bronze", "silver", "gold")}
    mesures = {
        "nb_personnes": len(pseudos), "nb_lignes": sum(supprimees.values()),
        **{f"nb_lignes_{couche}": n for couche, n in par_couche.items()},
        "nb_postes_liberes": nb_postes, "nb_alertes_publiees": nb_publiees, "nb_tables": len(chemins),
        "nb_fichiers_retires": nb_fichiers, "nb_restantes": restantes, "retention_heures": retention_heures,
        "bronze_rh": int(identifiants is not None or not pseudos),
        "duree_s": {"valeur": round(time.monotonic() - debut, 1), "decimales": 1, "unite": "s"},
    }
    config.ecrire_mesures("effacement", {f"effacement_{cle}": valeur for cle, valeur in mesures.items()})
    for nom, nombre in supprimees.items():
        if nombre:
            print(f"{nom} : {nombre} lignes supprimées")
    print(f"Effacement : {len(pseudos)} personnes au registre, {mesures['nb_lignes']} lignes supprimées, {nb_postes} postes "
          f"libérés, {nb_publiees} alertes publiées retirées, {nb_fichiers} fichiers retirés par VACUUM "
          f"(rétention {retention_heures} h).")
    if pseudos:
        print("À faire ensuite : relancer Gold puis la publication ; " + " ; ".join(consignes_flux()))
    if identifiants is None and pseudos:
        print("bronze.cdc_rh et bronze.postes non nettoyées : VIGIE_CLE_REGISTRE absente de l'environnement.")
        return 2
    if restantes:
        print(f"Vérification fausse : {restantes} lignes portent encore une personne effacée.")
        return 2
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Retire du lac les lignes des personnes inscrites au registre des effacements.")
    # « --immediat » seul, ou « --immediat=oui » tel que l'écrit le lanceur de travaux (conf/travaux.json).
    parser.add_argument("--immediat", nargs="?", const="oui", default="non", choices=("oui", "non"),
                        help="VACUUM sans délai (démonstration) ; refusé si un flux tourne encore")
    args = parser.parse_args(argv)
    args.immediat = args.immediat == "oui"
    try:
        with c.verrou("effacement"):
            return effacer(c.session("effacement"), 0 if args.immediat else RETENTION_NORMALE)
    except c.Occupe:
        print("Un autre effacement est en cours.")
        return 2


if __name__ == "__main__":
    sys.exit(main())
