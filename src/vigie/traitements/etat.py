"""Profil de chaque employé gardé dans l'état du flux Spark (RocksDB).

Le profil de départ vient du calcul par lot : le flux ne relit jamais l'historique. Les variables sortent de la même
fonction que pour l'apprentissage, `profil.avancer`.
"""
from __future__ import annotations

import json
from collections.abc import Iterator

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql.streaming import StatefulProcessor

from vigie.profil import CONTROLES, RANG, REGLAGES, VARIABLES, VERSION_PROFIL, avancer

IDENTIFIANTS_GARDES = 200  # derniers événements vus par employé : reconnaît un message renvoyé par le producteur

# Colonnes d'entrée. `ts` : secondes métier. `recu_ms` : arrivée dans Kafka, en millisecondes réelles.
CONTEXTE = {
    "employe_pseudo": "STRING", "id_evenement": "STRING", "ts": "BIGINT", "type_evenement": "STRING", "poste": "STRING",
    "relation_poste": "STRING", "extension": "STRING", "est_admin": "BOOLEAN", "origine": "STRING",
    "kafka_partition": "INT", "kafka_offset": "BIGINT", "recu_ms": "BIGINT",
}
RECOPIEES = [nom for nom in CONTEXTE if nom not in VARIABLES]  # `est_admin` ressort comme variable
ENTIERS = {"jours_historique", "usb_24h", "copies_24h", "en_retard"}
SCHEMA_SORTIE = ", ".join(
    [f"{nom} {CONTEXTE[nom]}" for nom in RECOPIEES]
    + [f"{nom} DOUBLE" for nom in VARIABLES]
    + [f"{nom} {'INT' if nom in ENTIERS else 'DOUBLE'}" for nom in CONTROLES])
COLONNES = [*RECOPIEES, *VARIABLES, *CONTROLES]
SCHEMA_AMORCE = "employe_pseudo STRING, version INT, profil_json STRING, derniers_ids STRING"


def cle_ordre(evenement: dict) -> tuple:
    return evenement["ts"], RANG[evenement["type_evenement"]], evenement["id_evenement"]


def ecrire_json(objet) -> str:
    return json.dumps(objet, separators=(",", ":"))


class Profileur(StatefulProcessor):
    """Un état par employé : version, profil en JSON et derniers identifiants vus."""

    def __init__(self, reglage: str):
        self.reglage = REGLAGES[reglage]

    def init(self, handle) -> None:
        self.etat = handle.getValueState("profil", "version INT, profil STRING, derniers_ids STRING")

    def handleInitialState(self, key, initialState: pd.DataFrame, timerValues) -> None:
        ligne = initialState.iloc[0]
        self.etat.update((int(ligne["version"]), ligne["profil_json"], ligne["derniers_ids"]))

    def handleInputRows(self, key, rows: Iterator[pd.DataFrame], timerValues) -> Iterator[pd.DataFrame]:
        profil, vus = None, []
        if self.etat.exists():
            version, texte, identifiants = self.etat.get()
            if version != VERSION_PROFIL:
                raise ValueError("profil écrit par une autre version du programme : relancer l'amorçage")
            profil, vus = json.loads(texte), json.loads(identifiants)
        evenements = pd.concat(list(rows)).to_dict("records")
        sortie, deja_vus = [], set(vus)
        for e in sorted(evenements, key=cle_ordre):
            if e["id_evenement"] in deja_vus:
                continue
            profil, variables = avancer(profil, e, self.reglage)
            vus.append(e["id_evenement"])
            deja_vus.add(e["id_evenement"])
            sortie.append({**{c: e[c] for c in RECOPIEES}, **variables})
        if sortie:
            self.etat.update((VERSION_PROFIL, ecrire_json(profil), ecrire_json(vus[-IDENTIFIANTS_GARDES:])))
            yield pd.DataFrame(sortie, columns=COLONNES)

    def close(self) -> None:
        pass


def calculer_variables(evenements: DataFrame, reglage: str, amorce: DataFrame) -> DataFrame:
    """Variables du modèle pour un flux d'événements. `amorce` : profils calculés par le lot, au format SCHEMA_AMORCE."""
    return evenements.select(*CONTEXTE).groupBy("employe_pseudo").transformWithStateInPandas(
        statefulProcessor=Profileur(reglage), outputStructType=SCHEMA_SORTIE, outputMode="Update", timeMode="None",
        initialState=amorce.groupBy("employe_pseudo"))
