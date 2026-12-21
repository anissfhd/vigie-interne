"""Temps de réponse d'une même question, posée au cube publié (PostgreSQL) puis aux faits de Gold (Spark).

Lancement : python -m vigie.traitements.temps_cube   (par le lanceur : ./vigie.sh travail temps_cube)

Un cube précalculé sert à répondre vite : ce travail le mesure pour le rapport (chapitre 8, tableau des temps de réponse).
La question est celle du graphique « Part des employés avec un signal, par département » de Superset (graphique c03 de
infra/superset/graphiques.yml) :
- cube : public.cube_activite au niveau 5 (département seul), lue par PostgreSQL avec la mesure part_signales de
  Superset. Les cellules masquées (moins de 5 personnes) restent dans la réponse avec une part NULL : les deux réponses
  ont ainsi les mêmes groupes ;
- faits : gold.fait_activites (historique rejoué seulement, comme le cube) joint à gold.dim_employe, puis agrégé par
  Spark. Chaque passage relit les tables Delta : c'est le travail qu'un cube évite.
Chaque requête est lancée une fois pour chauffer les caches, puis cinq fois. Chaque passage est chronométré avec
time.perf_counter, la réponse ramenée par fetchall ou collect pour que la requête aille au bout ; on garde la médiane.

Le réglage est celui de la dernière publication du cube (public.publications). Les deux réponses sont comparables quand le
total du cube (niveau 7) compte autant d'événements que l'historique rejoué des faits lus, comme le contrôle G5 de Gold :
rien n'a changé les faits depuis la publication. Elles doivent alors avoir le même nombre de groupes, sinon la mesure a
échoué. Le journal ne montre que des durées et des nombres : les réponses ne sortent pas de la fonction qui les
chronomètre, aucun département ni aucune part n'est affiché.

Mesures : preuves/mesures/temps_cube.json, clés cube_requete_*, en millisecondes et sans unité (le rapport écrit « ms »).
Code de sortie : 0, ou 2 si la mesure a échoué (cube jamais publié, table absente, groupes différents, requête en échec).
"""
from __future__ import annotations

import argparse
import sys
import time
import traceback
from collections.abc import Callable
from contextlib import closing
from dataclasses import dataclass
from statistics import median

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vigie import config
from vigie.traitements import commun as c
from vigie.traitements.gold import Refus

CHAUFFE, PASSAGES = 1, 5
DEPARTEMENT, TOTAL = 5, 7  # niveau_agregat (grouping_id) du cube : département seul ; total de tout le cube
# Mesure part_signales de Superset sur les cellules « département seul », sans le filtre masque = false du graphique.
QUESTION_CUBE = f"""
    SELECT departement, 100.0 * SUM(nb_employes_signales) / NULLIF(SUM(nb_employes), 0) AS part_signales
    FROM public.cube_activite WHERE niveau_agregat = {DEPARTEMENT}
    GROUP BY departement ORDER BY part_signales DESC NULLS LAST"""
DERNIERE_PUBLICATION = ("SELECT reglage FROM public.publications WHERE table_publiee = 'cube_activite' "
                        "ORDER BY publiee_le DESC LIMIT 1")
TOTAL_CUBE = f"SELECT nb_evenements FROM public.cube_activite WHERE niveau_agregat = {TOTAL}"


# --- Chronométrage et mesures (sans Spark ni base) -------------------------------------------------------------------

def chronometrer(requete: Callable[[], list], chauffe: int = CHAUFFE, passages: int = PASSAGES,
                 horloge: Callable[[], float] = time.perf_counter) -> tuple[list[float], list]:
    """Lance la requête `chauffe` fois sans compter, puis `passages` fois en chronométrant chaque passage.

    Rend les durées des passages comptés, en millisecondes, et la réponse du dernier passage.
    """
    reponse: list = []
    for _ in range(chauffe):
        reponse = requete()
    durees = []
    for _ in range(passages):
        debut = horloge()
        reponse = requete()
        durees.append((horloge() - debut) * 1000)
    return durees, reponse


def decimales(ms: float) -> int:
    """Au moins trois chiffres significatifs : 0,84 ms ; 12,3 ms ; 1844 ms."""
    return 2 if ms < 10 else 1 if ms < 100 else 0


def en_ms(durees: list[float]) -> dict:
    """Médiane des passages, au format des mesures du rapport. Pas d'unité : le texte écrit « ms » après la valeur."""
    valeur = median(durees)
    return {"valeur": round(valeur, 3), "decimales": decimales(valeur)}


@dataclass
class Resultat:
    """Ce qui sort de la mesure : des durées et des nombres, jamais une réponse."""
    reglage: str
    durees_cube: list[float]     # ms, passages comptés seulement
    durees_detail: list[float]
    nb_groupes_cube: int
    nb_groupes_detail: int
    total_cube: int | None       # événements du cube publié (niveau 7) ; None si cette cellule est masquée ou absente
    nb_faits: int                # faits rejoués lus par Spark

    def comparable(self) -> bool:
        """Le cube publié vient des faits lus : son total compte autant d'événements que leur historique rejoué."""
        return self.total_cube is not None and self.total_cube == self.nb_faits

    def ecart(self) -> bool:
        """Vrai si les deux réponses devraient porter sur les mêmes groupes mais n'en ont pas le même nombre."""
        return self.comparable() and self.nb_groupes_cube != self.nb_groupes_detail

    def mesures(self) -> dict:
        return {
            "cube_requete_cube_ms": en_ms(self.durees_cube),
            "cube_requete_detail_ms": en_ms(self.durees_detail),
            "cube_requete_nb_groupes": self.nb_groupes_cube,
            "cube_requete_nb_passages": len(self.durees_cube),
        }


# --- Les deux façons de poser la question ----------------------------------------------------------------------------

def question_cube(connexion) -> list[tuple]:
    """La question posée au cube publié, comme la pose Superset : (département, part en %), une ligne par groupe."""
    with connexion.cursor() as curseur:
        curseur.execute(QUESTION_CUBE)
        return curseur.fetchall()


def faits_rejoues(spark: SparkSession, reglage: str) -> DataFrame:
    """Faits de l'historique rejoué : le cube ne compte qu'eux, jamais les événements du générateur."""
    return c.lire(spark, "gold", "fait_activites", reglage).where(F.col("origine") == "rejeu")


def question_detail(spark: SparkSession, reglage: str) -> list:
    """La même question recalculée sur les faits. Un employé compte dans le département de sa version à la date du fait,
    comme dans le cube ; les tables Delta sont relues à chaque appel."""
    employes = c.lire(spark, "gold", "dim_employe").select("employe_sk", "employe_pseudo", "departement")
    signales = F.countDistinct(F.when(F.col("est_signale"), F.col("employe_pseudo")))
    return (faits_rejoues(spark, reglage).select("employe_sk", "est_signale")
            .join(F.broadcast(employes), "employe_sk")
            .groupBy("departement")
            .agg((F.lit(100.0) * signales / F.countDistinct("employe_pseudo")).alias("part_signales"))
            .orderBy(F.desc_nulls_last("part_signales"))
            .collect())


# --- Mesure ----------------------------------------------------------------------------------------------------------

def mesurer(nom_session: str = "temps_cube") -> Resultat:
    """PostgreSQL d'abord, avant que Spark ne démarre ; puis Spark. Seuls les nombres de groupes sortent d'ici."""
    with closing(config.pg("analytics")) as connexion:
        connexion.set_session(readonly=True, autocommit=True)  # une transaction par requête, comme Superset
        with connexion.cursor() as curseur:
            curseur.execute(DERNIERE_PUBLICATION)
            publiee = curseur.fetchone()
            curseur.execute(TOTAL_CUBE)
            total = curseur.fetchone()
        if publiee is None:
            raise Refus("le cube n'a jamais été publié : lancer d'abord Gold, puis la publication")
        durees_cube, reponse = chronometrer(lambda: question_cube(connexion))
        nb_groupes_cube = len(reponse)
    if not nb_groupes_cube:
        raise Refus("public.cube_activite n'a aucune cellule par département : relancer Gold, puis la publication")
    reglage = publiee[0]
    spark = c.session(nom_session)
    for table in ("fait_activites", "dim_employe"):
        if not c.existe(spark, "gold", table, reglage):
            raise Refus(f"gold.{table} absente pour le réglage {reglage} : lancer d'abord Gold")
    durees_detail, reponse = chronometrer(lambda: question_detail(spark, reglage))
    return Resultat(reglage, durees_cube, durees_detail, nb_groupes_cube, len(reponse),
                    None if total is None or total[0] is None else int(total[0]), faits_rejoues(spark, reglage).count())


def afficher(r: Resultat) -> None:
    """Des durées et des nombres seulement."""
    def serie(durees: list[float]) -> str:
        return " ; ".join(f"{d:.2f}" for d in durees)

    print(f"Même question posée {len(r.durees_cube)} fois après {CHAUFFE} passage de chauffe, "
          f"cube publié du réglage {r.reglage} :")
    print(f"  cube, PostgreSQL : {r.nb_groupes_cube} groupes ; {serie(r.durees_cube)} ms ; "
          f"médiane {median(r.durees_cube):.2f} ms")
    print(f"  faits, Spark : {r.nb_groupes_detail} groupes ; {serie(r.durees_detail)} ms ; "
          f"médiane {median(r.durees_detail):.2f} ms")
    if r.comparable():
        print(f"Réponses comparables : le total du cube et l'historique rejoué des faits comptent {r.nb_faits} événements.")
    else:
        total = "masqué ou absent" if r.total_cube is None else f"de {r.total_cube} événements"
        print(f"ATTENTION : réponses non comparables, {r.nb_faits} faits rejoués lus pour un total du cube {total} : "
              "les faits ont changé depuis la publication. Durées mesurées, nombres de groupes non comparés.")


def main(argv: list[str] | None = None) -> int:
    argparse.ArgumentParser(prog="temps_cube", description=__doc__.splitlines()[0]).parse_args(argv)
    try:
        resultat = mesurer()
    except Refus as refus:
        print(f"Temps de réponse non mesuré : {refus}")
        return 2
    except Exception:  # noqa: BLE001 - une requête en échec donne le code 2, avec sa trace
        traceback.print_exc()
        return 2
    afficher(resultat)
    if resultat.ecart():
        print(f"Mesure refusée : {resultat.nb_groupes_cube} groupes pour le cube, {resultat.nb_groupes_detail} pour les "
              "faits ; les deux réponses ne portent pas sur les mêmes départements. Relancer Gold, puis la publication.")
        return 2
    mesures = resultat.mesures()
    config.ecrire_mesures("temps_cube", mesures)
    print(f"Mesures écrites (médianes) : cube {mesures['cube_requete_cube_ms']['valeur']} ms, "
          f"faits {mesures['cube_requete_detail_ms']['valeur']} ms.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
