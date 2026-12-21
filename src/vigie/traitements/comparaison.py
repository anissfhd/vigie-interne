"""Travail « comparaison » : contrôles du rejeu Kappa avant la bascule de v1 vers v2 (traitements.md 8.4).

    python -m vigie.traitements.comparaison

La v2 ne change que la définition des heures ouvrées (7 h-20 h au lieu de 8 h-18 h). Sur la plage de positions Kafka
lue par les deux versions de silver.activites, tout doit donc être identique, sauf `hors_horaires` des heures 7, 18 et 19
des jours de semaine. Contrôles :

| Code | Contrôle | Bloquant |
|---|---|---|
| C1 | messages dans Kafka (fin − début, par partition, jusqu'aux positions finales du rejeu) = lignes lues par le rejeu de Silver v2 depuis Kafka | oui |
| C2_<journal> | lignes par journal, v1 et v2 | oui |
| C3 | identifiants présents d'un seul côté : 0 | oui |
| C4 | empreintes différentes pour un même identifiant : 0 | oui |
| C5 | `hors_horaires` changé hors des heures qui changent : 0 | oui |
| C6 | lignes hors horaires en v2 mais pas en v1 : 0 | oui |
| C7 | au moins une ligne a changé | oui |
| C8_<mois> | part des lignes hors horaires, v1 et v2 | non |
| C9_communes, C9_disparues, C9_nouvelles | alertes par employé et par jour, gold.alertes et gold.alertes_v2 | non |
| C10_<algorithme>_<mesure> | dernières mesures de validation des modèles v1 et v2, jamais celles du test | non |

C1 ne lit que les bilans du rejeu depuis Kafka (requête du point de reprise silver_activites_kafka_v2) : un passage de
Silver v2 depuis Bronze n'en fait pas partie. Il compte dans Kafka, pas dans Bronze : l'effacement retire de Bronze les
lignes d'un employé, alors que Kafka garde ses messages chiffrés, que le rejeu lit et compte (nb_effaces).

Toutes les lignes d'une comparaison portent le même compare_le dans supervision.comparaisons_rejeu ; bascule lit la
dernière. Code 2 si un contrôle bloquant est faux. Mesures : preuves/mesures/comparaison.json.
"""
from __future__ import annotations

import argparse
import sys
from contextlib import closing
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vigie import config
from vigie.profil import REGLAGES
from vigie.traitements import commun, silver

AVANT, APRES = "v1", "v2"
PERIODE_VALIDATION = "validation"
TOPIC_ACTIVITES = silver.TOPIC_ACTIVITES


def heures_changees(avant: dict = REGLAGES[AVANT], apres: dict = REGLAGES[APRES]) -> list[int]:
    """Heures de semaine dont le classement change entre deux réglages : 7, 18 et 19 entre v1 et v2."""
    def ouvree(reglage: dict, heure: int) -> bool:
        return reglage["debut"] <= heure < reglage["fin"]
    return [h for h in range(24) if ouvree(avant, h) != ouvree(apres, h)]


def fins(df: DataFrame) -> dict[int, int]:
    """Prochaine position à lire, par partition, d'après les lignes d'une table Silver."""
    return {int(l["kafka_partition"]): int(l["fin"]) + 1
            for l in df.groupBy("kafka_partition").agg(F.max("kafka_offset").alias("fin")).collect()}


def sous(positions: dict[int, int]) -> F.Column:
    """Vrai pour une ligne placée avant cette position de sa partition. Une partition absente n'a aucune ligne commune."""
    condition = F.lit(False)
    for partition, position in sorted(positions.items()):
        condition = F.when(F.col("kafka_partition") == partition, F.col("kafka_offset") < position).otherwise(condition)
    return condition


def nombre(valeur) -> float | None:
    return None if valeur is None else float(valeur)


def ligne(code: str, libelle: str, v1, v2, bloquant: bool, conforme: bool | None) -> tuple:
    """Une ligne de supervision.comparaisons_rejeu, sans compare_le. conforme vaut None pour une simple information."""
    return code, libelle, nombre(v1), nombre(v2), bloquant, conforme


def bornes_kafka(topic: str = TOPIC_ACTIVITES) -> dict[int, tuple[int, int]]:
    """(première position gardée, prochaine position à écrire) de chaque partition du topic, lues dans Kafka."""
    from confluent_kafka import Consumer, TopicPartition

    consommateur = Consumer({"bootstrap.servers": config.kafka(), "group.id": "vigie-comparaison",
                             "enable.auto.commit": False})
    try:
        meta = consommateur.list_topics(topic, timeout=30).topics.get(topic)
        if meta is None or meta.error is not None:
            raise RuntimeError(f"topic {topic} absent de Kafka")
        return {p: tuple(consommateur.get_watermark_offsets(TopicPartition(topic, p), timeout=30, cached=False))
                for p in meta.partitions}
    finally:
        consommateur.close()


def requete_du_rejeu(spark: SparkSession) -> str | None:
    """Identifiant de la requête du rejeu de Silver v2 depuis Kafka, écrit par Spark dans son point de reprise ; None
    si ce rejeu n'a jamais tourné."""
    try:
        return silver.lire_id_requete(spark, silver.point_de_reprise("silver_activites", APRES, "kafka"))
    except Exception:  # noqa: BLE001 - pas de point de reprise : aucun rejeu depuis Kafka
        return None


def attendus_kafka(bornes: dict[int, tuple[int, int]], fins_rejeu: dict[int, int]) -> int:
    """Messages de Kafka jusqu'aux positions finales du rejeu : somme, par partition, de min(fin du rejeu, fin) − début.
    Une partition que le rejeu n'a jamais lue ne compte pas ; ce qui est arrivé après le rejeu non plus."""
    return sum(max(0, min(fins_rejeu.get(p, bas), haut) - bas) for p, (bas, haut) in bornes.items())


def controle_kafka(spark: SparkSession, bornes=None) -> tuple:
    """C1 : tout ce que Kafka contenait jusqu'aux positions finales du rejeu a bien été lu par le rejeu de Silver v2.
    `bornes` : fonction qui rend les bornes du topic (bornes_kafka par défaut)."""
    lus, fins_rejeu, attendus = 0, {}, None
    id_rejeu = requete_du_rejeu(spark) if config.suivi_actif() else None
    if id_rejeu is not None:
        lus = commun.executer("analytics", "SELECT coalesce(sum(nb_lus), 0) FROM supervision.bilans_lots "
                                           "WHERE source = 'activites' AND reglage = %s AND id_requete = %s",
                              (APRES, id_rejeu))[0][0]
        for cle, fin in commun.executer(
                "analytics", "SELECT o.key, max(o.value::bigint) FROM supervision.bilans_lots b, "
                             "jsonb_each_text(b.offsets_fin) o WHERE b.source = 'activites' AND b.reglage = %s "
                             "AND b.id_requete = %s GROUP BY o.key", (APRES, id_rejeu)):
            topic, _, partition = cle.rpartition("|")
            if topic == TOPIC_ACTIVITES:
                fins_rejeu[int(partition)] = int(fin)
    if fins_rejeu:
        try:
            attendus = attendus_kafka((bornes or bornes_kafka)(TOPIC_ACTIVITES), fins_rejeu)
        except Exception as erreur:  # noqa: BLE001 - Kafka injoignable : C1 n'est pas vérifié, il est donc faux
            print(f"C1 : bornes du topic {TOPIC_ACTIVITES} illisibles ({type(erreur).__name__} : {erreur})", file=sys.stderr)
    return ligne("C1", "messages dans Kafka jusqu'aux positions finales du rejeu / lignes lues par le rejeu de Silver v2 "
                       "depuis Kafka", attendus, lus, True, attendus is not None and int(lus) == attendus)


def controles_silver(spark: SparkSession) -> list[tuple]:
    """C2 à C8, sur la plage de positions lue par les deux versions de Silver."""
    v1, v2 = commun.lire(spark, "silver", "activites", AVANT), commun.lire(spark, "silver", "activites", APRES)
    fin_v1, fin_v2 = fins(v1), fins(v2)
    plage = {p: min(fin_v1.get(p, 0), fin_v2.get(p, 0)) for p in set(fin_v1) | set(fin_v2)}
    colonnes = ["id_evenement", "journal", "empreinte", "hors_horaires", "heure", "jour_semaine", "mois"]
    a = v1.where(sous(plage)).select(*colonnes).persist()
    b = v2.where(sous(plage)).select(*colonnes).persist()
    lignes = []

    par_journal = (a.groupBy("journal").count().withColumnRenamed("count", "n1")
                   .join(b.groupBy("journal").count().withColumnRenamed("count", "n2"), "journal", "full_outer").collect())
    for l in sorted(par_journal, key=lambda l: l["journal"]):
        n1, n2 = l["n1"] or 0, l["n2"] or 0
        lignes.append(ligne(f"C2_{l['journal']}", f"lignes du journal {l['journal']} sur la plage commune", n1, n2, True, n1 == n2))

    cote = (a.select(*[F.col(c).alias(c + "_1") if c != "id_evenement" else F.col(c) for c in colonnes])
            .join(b.select(*[F.col(c).alias(c + "_2") if c != "id_evenement" else F.col(c) for c in colonnes]),
                  "id_evenement", "full_outer"))
    change = ~F.col("hors_horaires_1").eqNullSafe(F.col("hors_horaires_2"))
    heures = heures_changees()
    attendu = (F.col("jour_semaine_1") <= 5) & F.col("heure_1").isin(heures)
    r = cote.agg(
        F.sum(F.col("journal_2").isNull().cast("int")).alias("seul_v1"),
        F.sum(F.col("journal_1").isNull().cast("int")).alias("seul_v2"),
        F.sum((F.col("journal_1").isNotNull() & F.col("journal_2").isNotNull()).cast("int")).alias("communs"),
        F.sum((F.col("journal_1").isNotNull() & F.col("journal_2").isNotNull()
               & (F.col("empreinte_1") != F.col("empreinte_2"))).cast("int")).alias("empreintes"),
        F.sum((F.col("journal_1").isNotNull() & F.col("journal_2").isNotNull() & change & ~attendu).cast("int")).alias("inattendus"),
        F.sum((F.col("hors_horaires_2") & ~F.col("hors_horaires_1")).cast("int")).alias("elargis"),
        F.sum((F.col("journal_1").isNotNull() & F.col("journal_2").isNotNull() & change).cast("int")).alias("changes"),
    ).first()
    compte = {k: int(r[k] or 0) for k in r.asDict()}
    lignes += [
        ligne("C3", "identifiants présents seulement en v1 / seulement en v2", compte["seul_v1"], compte["seul_v2"], True,
              compte["seul_v1"] == 0 and compte["seul_v2"] == 0),
        ligne("C4", "identifiants communs / empreintes différentes", compte["communs"], compte["empreintes"], True,
              compte["empreintes"] == 0),
        ligne("C5", f"identifiants communs / hors_horaires changé hors des heures {heures} de semaine", compte["communs"],
              compte["inattendus"], True, compte["inattendus"] == 0),
        ligne("C6", "identifiants communs / hors horaires en v2 mais pas en v1", compte["communs"], compte["elargis"], True,
              compte["elargis"] == 0),
        ligne("C7", "identifiants communs / lignes dont hors_horaires a changé (au moins une)", compte["communs"],
              compte["changes"], True, compte["changes"] > 0),
    ]
    parts = (a.groupBy("mois").agg(F.avg(F.col("hors_horaires").cast("double")).alias("p1"))
             .join(b.groupBy("mois").agg(F.avg(F.col("hors_horaires").cast("double")).alias("p2")), "mois", "full_outer")
             .collect())
    for l in sorted(parts, key=lambda l: l["mois"]):
        lignes.append(ligne(f"C8_{l['mois']}", f"part des lignes hors horaires en {l['mois']}", l["p1"], l["p2"], False, None))
    a.unpersist()
    b.unpersist()
    return lignes


def controles_alertes(spark: SparkSession) -> list[tuple]:
    """C9 : les identifiants d'alerte dépendent du réglage ; on rapproche donc les alertes par employé et par jour."""
    if not (commun.existe(spark, "gold", "alertes", AVANT) and commun.existe(spark, "gold", "alertes", APRES)):
        return [ligne(f"C9_{nom}", f"alertes {nom} : tables absentes", None, None, False, None)
                for nom in ("communes", "disparues", "nouvelles")]
    cles = ["employe_pseudo", "jour"]
    a = commun.lire(spark, "gold", "alertes", AVANT).select(*cles).distinct().withColumn("en_v1", F.lit(True))
    b = commun.lire(spark, "gold", "alertes", APRES).select(*cles).distinct().withColumn("en_v2", F.lit(True))
    r = a.join(b, cles, "full_outer").agg(
        F.sum((F.col("en_v1") & F.col("en_v2")).cast("int")).alias("communes"),
        F.sum((F.col("en_v1") & F.col("en_v2").isNull()).cast("int")).alias("disparues"),
        F.sum((F.col("en_v1").isNull() & F.col("en_v2")).cast("int")).alias("nouvelles")).first()
    n = {k: int(r[k] or 0) for k in r.asDict()}
    return [
        ligne("C9_communes", "journées en alerte en v1 et en v2", n["communes"], n["communes"], False, None),
        ligne("C9_disparues", "journées en alerte en v1 seulement", n["disparues"], None, False, None),
        ligne("C9_nouvelles", "journées en alerte en v2 seulement", None, n["nouvelles"], False, None),
    ]


def controles_modeles(spark: SparkSession) -> list[tuple]:
    """C10 : mesures de validation de la dernière session de chaque réglage. Le test n'est jamais lu ici."""
    if not commun.existe(spark, "gold", "mesures_modeles"):
        return []
    mesures = (commun.lire(spark, "gold", "mesures_modeles")
               .where((F.col("periode") == PERIODE_VALIDATION) & F.col("scenario").isNull()))
    dernieres = mesures.groupBy("reglage").agg(F.max_by("session", "mesure_le").alias("session"))
    valeurs = {}
    for l in mesures.join(dernieres, ["reglage", "session"], "left_semi").collect():
        code = f"C10_{l['algorithme']}_{l['mesure']}" + ("" if l["budget"] is None else f"_b{l['budget']}")
        valeurs.setdefault(code, {})[l["reglage"]] = l["valeur"]
    return [ligne(code, "mesure de validation, dernière session v1 / v2", v.get(AVANT), v.get(APRES), False, None)
            for code, v in sorted(valeurs.items())]


def enregistrer(lignes: list[tuple], compare_le: datetime) -> None:
    if not config.suivi_actif():
        return
    with closing(config.pg("analytics")) as connexion, connexion, connexion.cursor() as curseur:
        curseur.executemany("INSERT INTO supervision.comparaisons_rejeu (compare_le, code, libelle, valeur_v1, valeur_v2, "
                            "bloquant, conforme) VALUES (%s, %s, %s, %s, %s, %s, %s)",
                            [(compare_le, *l) for l in lignes])


def mesures_de(lignes: list[tuple]) -> dict:
    """Mesures du rapport : une valeur absente n'est pas écrite (outils/mesures_latex.py n'accepte que des nombres).
    Les contrôles comptent des lignes, sauf C8 (parts) et C10 (mesures des modèles) : un compte est écrit en entier,
    pour que le rapport l'affiche sans décimales."""
    mesures = {}
    for code, _libelle, v1, v2, bloquant, conforme in lignes:
        cle = "comparaison_" + code.lower().replace("-", "_")
        for cote, valeur in (("_v1", v1), ("_v2", v2)):
            if valeur is not None:
                compte = not code.startswith(("C8_", "C10_")) and float(valeur).is_integer()
                mesures[cle + cote] = int(valeur) if compte else valeur
        if conforme is not None:
            mesures[cle + "_conforme"] = int(conforme)
    faux = [l[0] for l in lignes if l[4] and not l[5]]
    mesures["comparaison_nb_controles"] = len(lignes)
    mesures["comparaison_nb_bloquants_faux"] = len(faux)
    return mesures


def main(argv=None) -> int:
    argparse.ArgumentParser(description="Contrôles du rejeu Kappa : silver v1 et v2, alertes, modèles.").parse_args(argv)
    spark = commun.session("comparaison")
    manquantes = [r for r in (AVANT, APRES) if not commun.existe(spark, "silver", "activites", r)]
    if manquantes:
        print(f"comparaison impossible : silver.activites absente pour {manquantes} ; faire d'abord le rejeu")
        return 2
    lignes = [controle_kafka(spark), *controles_silver(spark), *controles_alertes(spark), *controles_modeles(spark)]
    compare_le = datetime.now(timezone.utc)
    enregistrer(lignes, compare_le)
    config.ecrire_mesures("comparaison", mesures_de(lignes))
    faux = [l[0] for l in lignes if l[4] and not l[5]]
    for code, libelle, v1, v2, bloquant, conforme in lignes:
        etat = "info" if conforme is None else ("ok" if conforme else "FAUX")
        print(f"{code:<28} {etat:<5} v1={v1} v2={v2}  {libelle}")
    print(f"comparaison du {compare_le.isoformat()} : {len(lignes)} contrôles, bloquants faux : {faux or 'aucun'}")
    return 2 if faux else 0


if __name__ == "__main__":
    sys.exit(main())
