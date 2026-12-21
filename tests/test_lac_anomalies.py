"""Vérification du lot d'anomalies (vigie.traitements.anomalies), sans Spark : dernier lot du journal et jugement de
chaque envoi d'après ce que Silver a gardé, mis en quarantaine ou écarté."""
import csv
import tempfile
import unittest
from pathlib import Path

from vigie.sources.anomalies import COLONNES, TYPES
from vigie.traitements import anomalies


def envoi(type_anomalie, partition, position, envoye_le="2026-12-21T10:00:00Z", identifiant="GEN-1", **autres):
    code, destin = TYPES[type_anomalie]
    ligne = {"envoye_le": envoye_le, "type_anomalie": type_anomalie, "code_attendu": code, "destin_attendu": destin,
             "id_evenement": identifiant, "kafka_cle": "pseudo", "kafka_partition": str(partition),
             "kafka_offset": str(position)}
    ligne.update(autres)
    return ligne


class TestJournal(unittest.TestCase):
    def test_dernier_lot_seulement(self):
        with tempfile.TemporaryDirectory() as dossier:
            chemin = Path(dossier) / "anomalies_injectees.csv"
            with chemin.open("w", encoding="utf-8", newline="") as flux:
                ecrivain = csv.DictWriter(flux, COLONNES, lineterminator="\n")
                ecrivain.writeheader()
                ecrivain.writerow(envoi("json_illisible", 0, 5, envoye_le="2026-12-20T09:00:00Z"))
                ecrivain.writerow(envoi("json_illisible", 1, 7))
                ecrivain.writerow(envoi("champ_absent", 2, 9))
                ecrivain.writerow(envoi("type_inconnu", "", ""))  # jamais confirmé par Kafka
            lot = anomalies.dernier_lot(chemin)
        self.assertEqual([(ligne["type_anomalie"], ligne["kafka_offset"]) for ligne in lot],
                         [("json_illisible", "7"), ("champ_absent", "9")])

    def test_destins(self):
        self.assertEqual(anomalies.destin(envoi("employe_inconnu", 0, 1)), "quarantaine")
        self.assertEqual(anomalies.destin(envoi("retard", 0, 1)), "silver")
        self.assertEqual(anomalies.destin(envoi("doublon", 0, 1)), "ecarte")
        premier = envoi("doublon", 0, 1, code_attendu="", destin_attendu="insérée (premier envoi)")
        self.assertEqual(anomalies.destin(premier), "silver")


class TestJugement(unittest.TestCase):
    def setUp(self):
        self.lot = [
            envoi("json_illisible", 0, 10),
            envoi("doublon", 1, 20, code_attendu="", destin_attendu="insérée (premier envoi)", identifiant="GEN-D"),
            envoi("doublon", 1, 21, identifiant="GEN-D"),
            envoi("retard", 2, 30),
        ]
        self.valides = {(1, 20): [], (2, 30): ["evenement_tardif"]}
        self.quarantaine = {(0, 10): ["json_illisible"]}
        self.par_identifiant = {"GEN-D": 1}

    def test_tout_a_sa_place(self):
        conformes, ecarts = anomalies.juger(self.lot, self.valides, self.quarantaine, self.par_identifiant)
        self.assertEqual((conformes, dict(ecarts)), (4, {}))

    def test_mauvais_motif_ou_ligne_absente(self):
        conformes, ecarts = anomalies.juger(self.lot, {(1, 20): []}, {(0, 10): ["champ_absent"]}, self.par_identifiant)
        self.assertEqual((conformes, dict(ecarts)), (2, {"json_illisible": 1, "retard": 1}))

    def test_doublon_garde_deux_fois(self):
        conformes, ecarts = anomalies.juger(self.lot, self.valides, self.quarantaine, {"GEN-D": 2})
        self.assertEqual(dict(ecarts), {"doublon": 1})

    def test_valide_et_en_quarantaine_a_la_fois(self):
        valides = dict(self.valides, **{})
        valides[(0, 10)] = []
        conformes, ecarts = anomalies.juger(self.lot, valides, self.quarantaine, self.par_identifiant)
        self.assertEqual(dict(ecarts), {"json_illisible": 1})


if __name__ == "__main__":
    unittest.main()
