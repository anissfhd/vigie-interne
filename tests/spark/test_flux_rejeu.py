"""Rejeu Kappa : travail comparaison sur les Silver v1 et v2 de référence (et des tables Gold inventées), puis travail
bascule sur les lignes de supervision du vrai PostgreSQL : refus tant qu'une condition manque, bascule, retour arrière."""
import json
import unittest
import uuid
from datetime import date, datetime

from commun import charger_silver, lac_temporaire, session

import fabrique
from pyspark.sql import functions as F

from vigie import config
from vigie.traitements import bascule, comparaison, schemas
from vigie.traitements import commun as c

CALCULE = datetime(2026, 12, 20, 12, 0)


def sans_mlflow(*_):
    raise AssertionError("la règle simple est en service : MLflow ne doit pas être lu")


def alerte(employe: str, jour: date, reglage: str) -> dict:
    debut = datetime(jour.year, jour.month, jour.day, 22)
    return {"id_alerte": f"{employe}-{jour}-{reglage}", "employe_pseudo": employe, "jour": jour, "premier_signal_le": debut,
            "dernier_signal_le": debut, "nb_signaux": 1, "motifs": ["usb_sans_habilitation"],
            "motif_principal": "usb_sans_habilitation", "score_max": 0.0, "seuil": None, "gravite": "moyenne",
            "id_evenement_declencheur": "x", "explication": None, "version_modele": "regle", "origine": "rejeu",
            "calcule_le": CALCULE}


def mesure(session_, reglage: str, periode: str, valeur: float, quand: datetime) -> dict:
    return {"session": session_, "reglage": reglage, "algorithme": "gbt", "version_modele": None, "periode": periode,
            "mesure": "aucpr_journee", "budget": None, "scenario": None, "valeur": valeur, "borne_basse": None,
            "borne_haute": None, "mesure_le": quand}


class TestRejeu(unittest.TestCase):
    def setUp(self):
        lac_temporaire()
        self.spark = spark = session()
        self.marque = f"essai-flux-{uuid.uuid4().hex[:8]}"
        self.debut = c.executer("analytics", "SELECT now()")[0][0]
        for table in ("versions_actives", "comparaisons_rejeu"):
            colonne = "active_depuis" if table == "versions_actives" else "compare_le"
            self.addCleanup(c.executer, "analytics", f"DELETE FROM supervision.{table} WHERE {colonne} >= %s", (self.debut,))
        self.addCleanup(c.executer, "analytics", "DELETE FROM supervision.verdicts_qualite WHERE id_verdict LIKE %s",
                        (self.marque + "%",))
        self.addCleanup(c.executer, "analytics", "DELETE FROM supervision.bilans_lots WHERE id_requete = %s", (self.marque,))

        charger_silver("v1", ("activites",))
        charger_silver("v2", ("activites",))
        v2 = fabrique.silver_activites("v2")
        fins = {p: max(l["kafka_offset"] for l in v2 if l["kafka_partition"] == p) + 1 for p in range(fabrique.NB_PARTITIONS)}
        bronze = [("activites.brutes", l["kafka_partition"], l["kafka_offset"], l["employe_pseudo"], b"chiffre", fabrique.TRAITE_LE,
                   fabrique.TRAITE_LE, fabrique.TRAITE_LE.date()) for l in v2]
        c.ecrire(spark.createDataFrame(bronze, schemas.BRONZE), "bronze", "activites")
        c.executer("analytics", "INSERT INTO supervision.bilans_lots (id_requete, id_lot, source, reglage, nb_lus, nb_valides, "
                                "nb_quarantaine, nb_doublons, nb_effaces, nb_tardifs, offsets_fin) "
                                "VALUES (%s, 0, 'activites', 'v2', %s, %s, 0, 0, 0, 0, %s)",
                   (self.marque, len(v2), len(v2), json.dumps({f"activites.brutes|{p}": f for p, f in fins.items()})))
        mai3, mai4, mai5 = date(2010, 5, 3), date(2010, 5, 4), date(2010, 5, 5)
        colonnes = schemas.TABLES[("gold", "alertes")][0]
        c.ecrire(spark.createDataFrame([alerte("E1", mai3, "v1"), alerte("E1", mai4, "v1")], colonnes), "gold", "alertes", "v1")
        c.ecrire(spark.createDataFrame([alerte("E1", mai3, "v2"), alerte("E2", mai5, "v2")], colonnes), "gold", "alertes", "v2")
        mesures = [mesure("s0", "v1", "validation", 0.10, datetime(2026, 12, 1)), mesure("s1", "v1", "validation", 0.30, datetime(2026, 12, 10)),
                   mesure("s1", "v1", "test", 0.99, datetime(2026, 12, 10)), mesure("s2", "v2", "validation", 0.35, datetime(2026, 12, 15))]
        c.ecrire(spark.createDataFrame(mesures, schemas.TABLES[("gold", "mesures_modeles")][0]), "gold", "mesures_modeles")

    def derniere_comparaison(self) -> dict:
        lignes = c.executer("analytics", "SELECT code, valeur_v1, valeur_v2, bloquant, conforme FROM supervision.comparaisons_rejeu "
                                         "WHERE compare_le = (SELECT max(compare_le) FROM supervision.comparaisons_rejeu)")
        return {code: (None if v1 is None else float(v1), None if v2 is None else float(v2), bloquant, conforme)
                for code, v1, v2, bloquant, conforme in lignes}

    def basculer(self, vers: str) -> int:
        return bascule.main(["--vers", vers], variables_de=sans_mlflow, candidat_pour=sans_mlflow)

    def actives(self) -> tuple:
        return tuple(c.version_active(d) for d in ("traitements", "modele"))

    def test_comparaison_puis_bascule_et_retour(self):
        self.assertEqual(comparaison.main([]), 0)
        r = self.derniere_comparaison()
        bloquants = {code: v for code, v in r.items() if v[2]}
        self.assertTrue(all(v[3] for v in bloquants.values()), bloquants)
        self.assertEqual(set(bloquants), {"C1", "C2_connexions", "C2_fichiers", "C2_usb", "C3", "C4", "C5", "C6", "C7"})
        self.assertEqual(r["C1"][:2], (52448.0, 52448.0))
        self.assertEqual(r["C7"][1], 4621.0)  # lignes des heures 7, 18 et 19 de semaine
        self.assertEqual({k: r[k][:2] for k in ("C9_communes", "C9_disparues", "C9_nouvelles")},
                         {"C9_communes": (1.0, 1.0), "C9_disparues": (1.0, None), "C9_nouvelles": (None, 1.0)})
        self.assertEqual(r["C10_gbt_aucpr_journee"][:2], (0.30, 0.35))  # dernière session, jamais le test
        self.assertEqual(len([k for k in r if k.startswith("C8_")]), 6)
        mesures = json.loads((config.dossier_preuves() / "mesures" / "comparaison.json").read_text(encoding="utf-8"))
        self.assertEqual((mesures["comparaison_nb_bloquants_faux"], mesures["comparaison_c4_v2"]), (0, 0.0))

        # Une empreinte changée en v2 : C4 est faux, et la bascule refuse.
        v2 = c.lire(self.spark, "silver", "activites", "v2").persist()
        v2.count()
        fautive = v2.withColumn("empreinte", F.when(F.col("kafka_offset") == 7, F.lit("autre")).otherwise(F.col("empreinte")))
        c.ecrire(fautive, "silver", "activites", "v2")
        self.assertEqual(comparaison.main([]), 2)
        self.assertEqual(self.derniere_comparaison()["C4"][1:], (3.0, True, False))  # une ligne par partition
        self.assertEqual(self.basculer("v2"), 2)
        self.assertEqual(self.actives(), ("v1", "regle"))

        # Silver v2 corrigée, mais pas encore de verdict qualité v2 : refus. Puis verdict conforme : bascule.
        charger_silver("v2", ("activites",))
        self.assertEqual(comparaison.main([]), 0)
        self.assertEqual(self.basculer("v2"), 2)
        c.executer("analytics", "INSERT INTO supervision.verdicts_qualite (id_verdict, reglage, code, motifs, nb_lus) "
                                "VALUES (%s, 'v2', 'conforme', '[]', 52448), (%s, 'v2', 'aucune_nouveaute', '[]', 0)",
                   (self.marque + "-1", self.marque + "-2"))
        self.assertEqual(self.basculer("v2"), 0)
        self.assertEqual(self.actives(), ("v2", "regle"))
        self.assertEqual(self.basculer("v2"), 0, "déjà en service")

        # Retour arrière dans les 7 jours : permis sans nouvelle comparaison.
        c.executer("analytics", "DELETE FROM supervision.comparaisons_rejeu WHERE compare_le >= %s", (self.debut,))
        self.assertEqual(self.basculer("v1"), 0)
        self.assertEqual(self.actives(), ("v1", "regle"))
        self.assertEqual(self.basculer("v2"), 2, "sans comparaison, pas de nouvelle bascule")


if __name__ == "__main__":
    unittest.main(exit=True, verbosity=2)
