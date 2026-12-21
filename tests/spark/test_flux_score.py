"""Requête score sur tout le jeu d'essai : amorçage par gold.profils, arrêts et reprises, panne entre Kafka et la table
des alertes, lot rejoué alors que tout était écrit, puis égalité exacte avec le calcul par lot (vigie.traitements.signaux
sur l'ensemble des événements). Les messages partent dans le vrai Kafka du workflow, sur un topic à usage unique."""
import json
import time
import unittest
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from commun import charger_silver, lac_temporaire, sans_postgres, session

import fabrique
from flux_essais import FauxModele, lire_topic, nouveau_topic, supprimer_topic
from pyspark.sql import functions as F

from vigie.modele import service
from vigie.profil import CONTROLES, REGLAGES, VARIABLES, VERSION_PROFIL, avancer
from vigie.regles import GRAVITES, JOURS_SILENCE, MOTIFS_SANS_SILENCE
from vigie.traitements import commun as c
from vigie.traitements import etat, schemas, score, signaux
from vigie.traitements.flux import en_cles

COUPURE = datetime(2010, 5, 1)
# Coupures entre les ajouts à Silver, au milieu des journées : le 18 mai, une alerte s'aggrave d'un lot à l'autre.
BORNES = [datetime(2010, 5, 10, 12), datetime(2010, 5, 18, 16), datetime(2010, 6, 1), datetime(2010, 6, 15, 11)]
SEUIL, SEUIL_CRITIQUE = 0.4, 0.6
COLONNES_SCORE = ["id_evenement", "employe_pseudo", "horodatage", "score", "kafka_partition", "kafka_offset", "recu_le"]
COLONNES_SIGNAL = ["id_evenement", "id_alerte", "employe_pseudo", "horodatage", "type_evenement", "poste", "score", "motifs",
                   "version_modele", "origine"]
RECU = "2026-12-20T12:00:00.000Z"  # fabrique.TRAITE_LE : arrivée dans Kafka de tous les événements du jeu d'essai


def evenements(lignes) -> list[dict]:
    """Lignes Silver -> entrées du profil, avec est_admin à la date de l'événement, comme commun.a_la_date."""
    versions = defaultdict(list)
    for v in fabrique.silver_employes():
        versions[v["employe_pseudo"]].append(v)

    def admin(l):
        return any(v["valide_du"] <= l["horodatage"] < v["valide_au"] and v["fonction"] == "ITAdmin"
                   for v in versions[l["employe_pseudo"]])

    return [{"employe_pseudo": l["employe_pseudo"], "id_evenement": l["id_evenement"],
             "ts": int(l["horodatage"].replace(tzinfo=timezone.utc).timestamp()), "type_evenement": l["type_evenement"],
             "poste": l["poste"], "relation_poste": l["relation_poste"], "extension": l["extension"], "est_admin": admin(l),
             "origine": l["origine"], "kafka_partition": l["kafka_partition"], "kafka_offset": l["kafka_offset"],
             "recu_ms": int(l["kafka_horodatage"].replace(tzinfo=timezone.utc).timestamp() * 1000)} for l in lignes]


def calculer(entrees):
    """Référence en Python pur (comme tests/spark/test_etat.py) : variables de chaque événement, profils, ids vus."""
    profils, variables, vus = {}, {}, defaultdict(list)
    for e in sorted(entrees, key=etat.cle_ordre):
        profils[e["employe_pseudo"]], variables[e["id_evenement"]] = avancer(profils.get(e["employe_pseudo"]), e, REGLAGES["v1"])
        vus[e["employe_pseudo"]].append(e["id_evenement"])
    return profils, variables, vus


def sortie_attendue(e: dict, v: dict) -> tuple:
    """Ligne au format etat.SCHEMA_SORTIE, celui de la sortie de l'état du flux."""
    return (*[e[nom] for nom in etat.RECOPIEES], *[float(v[nom]) for nom in VARIABLES],
            *[int(v[nom]) if nom in etat.ENTIERS else float(v[nom]) for nom in CONTROLES])


def cles(messages) -> list[tuple]:
    return sorted((m["valeur"]["id_alerte"], m["valeur"]["gravite"]) for m in messages)


class TestScore(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        sans_postgres()
        cls.dossier = lac_temporaire()
        cls.spark = spark = session()
        cls.topic = nouveau_topic("essai.flux.score")
        lignes = sorted(fabrique.silver_activites("v1"), key=lambda l: (l["horodatage"], l["kafka_partition"], l["kafka_offset"]))
        coupure = {}
        for l in lignes:
            if l["horodatage"] >= COUPURE:
                coupure.setdefault(l["kafka_partition"], l["kafka_offset"])
        cls.coupure = coupure
        avant = [l for l in lignes if l["kafka_offset"] < coupure[l["kafka_partition"]]]
        apres = [l for l in lignes if l["kafka_offset"] >= coupure[l["kafka_partition"]]]
        cls.parts = [[l for l in apres if debut <= l["horodatage"] < fin]
                     for debut, fin in zip([COUPURE, *BORNES], [*BORNES, datetime.max])]

        # Profils de départ calculés par le lot jusqu'à la coupure, et variables de référence sur tout le jeu.
        profils, _, vus = calculer(evenements(avant))
        amorce = [(e, VERSION_PROFIL, etat.ecrire_json(p), etat.ecrire_json(vus[e][-etat.IDENTIFIANTS_GARDES:]),
                   json.dumps(en_cles(coupure)), fabrique.TRAITE_LE) for e, p in profils.items()]
        c.ecrire(spark.createDataFrame(amorce, schemas.TABLES[("gold", "profils")][0]), "gold", "profils")
        entrees = evenements(lignes)
        _, cls.reference, _ = calculer(entrees)
        cls.attendus = [e for e in entrees if e["kafka_offset"] >= coupure[e["kafka_partition"]]]

        charger_silver("v1", ("employes", "habilitations"))
        cls.ecrire_silver(avant, "overwrite")
        for part in cls.parts[:2]:
            cls.ecrire_silver(part, "append")

        modele = FauxModele(lambda: 0.5 * F.col("rarete_usb") + 0.3 * F.col("hors_horaires_inhabituel")
                            + 0.2 * F.col("rarete_poste"))
        cls.en_service = service.EnService("7", "v1", SEUIL, SEUIL_CRITIQUE, modele)
        cls.charger_d_origine = service.charger
        service.charger = lambda reglage="v1", version=None: cls.en_service

    @classmethod
    def tearDownClass(cls):
        service.charger = cls.charger_d_origine
        supprimer_topic(cls.topic)

    @classmethod
    def ecrire_silver(cls, lignes, mode):
        """Un fichier par mois et par ajout (une seule tâche) : les événements d'un employé arrivent dans l'ordre."""
        df = cls.spark.createDataFrame(list(lignes), schemas.TABLES[("silver", "activites")][0]).repartition(1)
        c.ecrire(df, "silver", "activites", "v1", mode=mode)

    def lancer(self):
        debut = time.time()
        requete = score.requete(self.spark, "v1", declencheur={"availableNow": True}, topic=self.topic, max_fichiers=1,
                                muet={})
        try:
            requete.awaitTermination()
        finally:
            lots = [p for p in requete.recentProgress if p.numInputRows]
            print(f"\nscore : {len(lots)} lot(s) avec données en {time.time() - debut:.0f} s", flush=True)
        self.assertIsNone(requete.exception())

    def photo(self) -> dict:
        """Contenu complet des trois tables du flux, calcule_le compris : un lot rejoué ne doit rien réécrire."""
        return {t: {ligne[0]: ligne.asDict() for ligne in c.lire(self.spark, "gold", t).collect()} for t in score.TABLES}

    def assertEgales(self, obtenu, attendu, nom):
        en_trop, manquants = obtenu.exceptAll(attendu), attendu.exceptAll(obtenu)
        n_trop, n_manquants = en_trop.count(), manquants.count()
        if n_trop or n_manquants:
            print(f"{nom} : en trop {en_trop.limit(3).collect()} ; manquants {manquants.limit(3).collect()}")
        self.assertEqual((n_trop, n_manquants), (0, 0), nom)

    def test_amorcage_reprises_panne_rejeu_et_parite(self):
        spark, point = self.spark, Path(c.point_reprise("score"))

        # 1. Premier démarrage : les fichiers d'avant la coupure ne donnent rien, les deux ajouts donnent deux lots.
        self.lancer()
        self.assertEqual(c.lire(spark, "gold", "scores_flux").count(), len(self.parts[0]) + len(self.parts[1]))
        self.assertEqual(json.loads((point / score.AMORCE).read_text())["coupure"], en_cles(self.coupure))

        # 2. Reprise après un arrêt : l'état vient du dossier de reprise, pas de gold.profils.
        self.ecrire_silver(self.parts[2], "append")
        self.lancer()

        # 3. Panne après l'envoi dans Kafka, avant l'écriture des alertes : le lot rejoué renvoie les mêmes messages.
        self.ecrire_silver(self.parts[3], "append")
        avant_panne = len(lire_topic(self.topic))
        d_origine, appels = score.fusionner_alertes, []

        def en_panne(source, reglage):
            appels.append(reglage)
            raise RuntimeError("panne simulée entre Kafka et gold.alertes_flux")

        score.fusionner_alertes = en_panne
        try:
            with self.assertRaises(Exception):
                self.lancer()
        finally:
            score.fusionner_alertes = d_origine
        self.assertEqual(len(appels), 1)
        pendant_panne = lire_topic(self.topic)[avant_panne:]
        self.assertTrue(pendant_panne, "le lot en panne devait envoyer des messages")
        self.lancer()
        rejoues = lire_topic(self.topic)[avant_panne + len(pendant_panne):]
        self.assertEqual(cles(rejoues), cles(pendant_panne))

        # 4. Dernier ajout, puis le même lot rejoué alors que tout était écrit : rien ne change, rien ne part.
        self.ecrire_silver(self.parts[4], "append")
        self.lancer()
        photo, nb_messages = self.photo(), len(lire_topic(self.topic))
        dernier = max(int(f.name) for f in (point / "commits").iterdir() if f.name.isdigit())
        for fichier in (point / "commits" / str(dernier), point / "commits" / f".{dernier}.crc"):
            fichier.unlink(missing_ok=True)
        self.lancer()
        self.assertEqual(self.photo(), photo)
        self.assertEqual(len(lire_topic(self.topic)), nb_messages)

        # 5. Parité avec le calcul par lot, sur les mêmes variables de référence.
        reference = spark.createDataFrame([sortie_attendue(e, self.reference[e["id_evenement"]]) for e in self.attendus],
                                          etat.SCHEMA_SORTIE)
        notees = score.noter_lot(reference, self.en_service, *score.contexte_rh(spark)).persist()
        attendus_signaux = signaux.signaux(notees, self.en_service, "v1").persist()
        attendues = signaux.alertes(attendus_signaux, self.en_service, "v1")
        scores = c.lire(spark, "gold", "scores_flux")
        self.assertEqual(scores.count(), len(self.attendus))
        self.assertEqual(scores.select("id_evenement").distinct().count(), len(self.attendus))
        self.assertEgales(scores.select(*COLONNES_SCORE), notees.select(*COLONNES_SCORE), "scores")
        self.assertEqual(scores.where(F.col("version_modele") != "7").count(), 0)
        self.assertEgales(c.lire(spark, "gold", "signaux_flux").select(*COLONNES_SIGNAL),
                          attendus_signaux.select(*COLONNES_SIGNAL), "signaux")
        # Alertes : quelques dizaines de lignes, comparées en Python. exceptAll sur la sortie de signaux.alertes fait
        # échouer l'optimiseur de Spark 4.0.1 ([INTERNAL_ERROR] Couldn't find id_alerte).
        colonnes_alerte = [n for n in spark.createDataFrame([], schemas.ALERTE).columns if n != "calcule_le"]
        alertes = c.lire(spark, "gold", "alertes_flux")
        obtenues = [l.asDict() for l in alertes.select(*colonnes_alerte).collect()]
        self.assertEqual(len(obtenues), len({a["id_alerte"] for a in obtenues}), "une ligne par alerte")
        self.assertEqual({a["id_alerte"]: a for a in obtenues},
                         {l["id_alerte"]: l.asDict() for l in attendues.select(*colonnes_alerte).collect()})
        self.verifier_messages({l["id_alerte"]: l.asDict() for l in alertes.collect()}, len(pendant_panne))

    def verifier_messages(self, alertes: dict, doublons_attendus: int):
        messages, self.complets = lire_topic(self.topic), 0
        suites = defaultdict(list)
        for m in messages:
            self.assertEqual(m["cle"], m["valeur"]["employe_pseudo"])
            suites[m["valeur"]["id_alerte"]].append(m["valeur"])
        uniques = {(m["valeur"]["id_alerte"], m["valeur"]["gravite"]) for m in messages}
        self.assertEqual(len(messages) - len(uniques), doublons_attendus, "seuls doublons : le lot rejoué après la panne")
        for id_alerte, suite in suites.items():
            gravites = list(dict.fromkeys(m["gravite"] for m in suite))
            self.assertEqual(gravites, sorted(gravites, key=GRAVITES.index), f"{id_alerte} : la gravité baisse")
            self.assertEqual({m["action"] for m in suite if m["gravite"] == gravites[0]}, {"ouverture"})
            self.assertEqual({m["action"] for m in suite if m["gravite"] != gravites[0]} - {"aggravation"}, set())
        for id_alerte, a in alertes.items():
            if a["gravite_publiee"] is None:  # silence : règles seules, déjà publiées moins de 7 jours avant
                self.assertNotIn(id_alerte, suites)
                self.assertTrue(set(a["motifs"]).isdisjoint(MOTIFS_SANS_SILENCE))
                for motif in a["motifs"]:
                    self.assertTrue(any(motif in b["motifs"] and b["gravite_publiee"] and b["employe_pseudo"] == a["employe_pseudo"]
                                        and 0 < (a["jour"] - b["jour"]).days < JOURS_SILENCE for b in alertes.values()))
                continue
            dernier = suites[id_alerte][-1]
            self.assertEqual((a["gravite_publiee"], a["action"]), (a["gravite"], dernier["action"]))
            self.assertEqual((dernier["gravite"], dernier["jour"], dernier["employe_pseudo"]),
                             (a["gravite"], a["jour"].isoformat(), a["employe_pseudo"]))
            self.assertEqual((dernier["version_modele"], dernier["version_variables"], dernier["recue_le"]), ("7", "v1", RECU))
            self.assertEqual(a["recue_le"].replace(tzinfo=timezone.utc).isoformat(timespec="milliseconds"), RECU.replace("Z", "+00:00"))
            self.assertEqual(a["emise_le"].replace(tzinfo=timezone.utc).isoformat(timespec="milliseconds"),
                             dernier["emise_le"].replace("Z", "+00:00"))
            if dernier["horodatage_dernier_signal"] != a["dernier_signal_le"].strftime("%Y-%m-%dT%H:%M:%S"):
                continue  # signaux arrivés après le dernier message, sans aggravation : le message décrit l'alerte d'alors
            self.complets += 1
            self.assertEqual((dernier["motifs"], dernier["nb_signaux"], dernier["score_max"], dernier["seuil"]),
                             (a["motifs"], a["nb_signaux"], a["score_max"], SEUIL))
            self.assertEqual(dernier["horodatage_premier_signal"], a["premier_signal_le"].strftime("%Y-%m-%dT%H:%M:%S"))
            self.assertEqual((dernier["evenement"]["id_evenement"], dernier["origine"]), (a["id_evenement_declencheur"], a["origine"]))
            self.assertEqual(json.loads(a["explication"] or "[]"), dernier["explications"])
        aggravations = sum(1 for suite in suites.values() if len({m["gravite"] for m in suite}) > 1)
        print(f"messages : {len(messages)} dont {doublons_attendus} doublon(s) ; alertes : {len(alertes)} ; "
              f"aggravations : {aggravations} ; silences : {sum(1 for a in alertes.values() if a['gravite_publiee'] is None)} ; "
              f"messages comparés champ à champ : {self.complets}")
        self.assertGreater(self.complets, 0)
        # Valeurs attendues d'après la simulation en Python pur du même découpage (vigie.regles et flux.decider).
        self.assertEqual((len(alertes), len(uniques), aggravations), (26, 27, 1))


if __name__ == "__main__":
    unittest.main(exit=True, verbosity=2)
