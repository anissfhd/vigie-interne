"""Notation par lot : gold.scores, gold.signaux et gold.alertes recalculés depuis gold.variables, avec le modèle en service.

Aucune règle n'est écrite ici : le score vient de service.charger et service.noter, les signaux et les alertes de
signaux.signaux et signaux.alertes, comme dans le flux. Les trois tables sont remplacées en entier, à partir d'une
version figée de gold.variables : relancer la notation redonne les mêmes tables, à la colonne calcule_le près.

Un réglage qui n'est pas en service (rejeu Kappa : la v1 reste en service jusqu'à la bascule) est noté avec le modèle
que la bascule mettrait en service avec lui (bascule.modele_pour) : le modèle de la v1 ne lit pas les variables v2.

    python -m vigie.traitements.notation --reglage v1
"""
from __future__ import annotations

import argparse
import sys
import time
from datetime import datetime, timezone

from pyspark import StorageLevel
from pyspark.sql import functions as F

from vigie import config
from vigie.modele import bilan, periodes, service
from vigie.profil import REGLAGES
from vigie.traitements import bascule, commun, signaux


def modele(reglage: str) -> service.EnService:
    """Modèle qui note ce réglage.

    Réglage en service : le modèle de supervision.versions_actives. service.charger refuse un modèle appris sur d'autres
    variables, et cette incohérence doit arrêter la notation. Autre réglage : le choix de la bascule, pour que les alertes
    comparées avant la bascule soient celles qui seront en service ensuite.
    """
    reglage_en_service = commun.version_active("traitements")
    if reglage == reglage_en_service:
        return service.charger(reglage)
    version, pourquoi = bascule.modele_pour(reglage, commun.version_active("modele"), bascule.variables_mlflow,
                                            bascule.candidat_mlflow)
    print(f"notation {reglage} : réglage hors service ({reglage_en_service} en service) ; modèle {version} : {pourquoi}")
    return service.charger(reglage, version)


def executer(reglage: str) -> None:
    debut, spark = time.monotonic(), commun.session(f"notation-{reglage}")
    en_service = modele(reglage)
    version = periodes.version_gold(spark, reglage)
    calcule_le = F.lit(datetime.now(timezone.utc)).cast("timestamp")  # une seule valeur pour les trois tables

    notees = service.noter(commun.lire(spark, "gold", "variables", reglage, version), en_service).persist(StorageLevel.DISK_ONLY)
    trouves = None
    try:
        commun.ecrire(notees.withColumn("version_modele", F.lit(en_service.version_modele)).withColumn("calcule_le", calcule_le),
                      "gold", "scores", reglage)
        trouves = signaux.signaux(notees, en_service, reglage).withColumn("calcule_le", calcule_le)
        trouves = trouves.persist(StorageLevel.DISK_ONLY)  # la fonction pandas des explications ne tourne qu'une fois
        commun.ecrire(trouves, "gold", "signaux", reglage)
        alertes = signaux.alertes(trouves, en_service, reglage).withColumn("calcule_le", calcule_le)
        commun.ecrire(alertes, "gold", "alertes", reglage)
        nb_scores = notees.count()
    finally:
        notees.unpersist()
        if trouves is not None:
            trouves.unpersist()

    alertes = commun.lire(spark, "gold", "alertes", reglage)
    motifs = commun.lire(spark, "gold", "signaux", reglage).select(F.explode("motifs").alias("motif"))
    par_motif = {l["motif"]: l["count"] for l in motifs.groupBy("motif").count().collect()}
    par_gravite = {l["gravite"]: l["count"] for l in alertes.groupBy("gravite").count().collect()}
    r = f"notation_{reglage}"
    mesures = {f"{r}_version_modele": en_service.version_modele, f"{r}_version_gold_variables": int(version),
               f"{r}_nb_scores": int(nb_scores), f"{r}_nb_signaux": int(commun.lire(spark, "gold", "signaux", reglage).count()),
               f"{r}_nb_alertes": int(alertes.count()), f"{r}_duree_s": round(time.monotonic() - debut, 1)}
    mesures.update({f"{r}_nb_signaux_{motif}": int(n) for motif, n in par_motif.items()})
    mesures.update({f"{r}_nb_alertes_{gravite}": int(n) for gravite, n in par_gravite.items()})
    config.ecrire_mesures(r, mesures)
    seuils = f" (seuils {en_service.seuil:.6g} et {en_service.seuil_critique:.6g})" if en_service.modele is None else ""
    print(f"notation {reglage} : modèle {en_service.version_modele}{seuils}, {nb_scores} scores, "
          f"{mesures[f'{r}_nb_signaux']} signaux, {mesures[f'{r}_nb_alertes']} alertes")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Notation par lot avec le modèle en service : scores, signaux, alertes.")
    parser.add_argument("--reglage", choices=sorted(REGLAGES), help="réglage des variables (défaut : celui en service)")
    arguments = parser.parse_args(argv)
    return bilan.lancer("notation", executer, commun.reglage_demande(arguments.reglage))


if __name__ == "__main__":
    sys.exit(main())
