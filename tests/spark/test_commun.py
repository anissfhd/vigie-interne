"""Outils partagés : tables Delta, pseudonyme des postes calculé par Spark, état RH à la date de l'événement."""
import os
import unittest
from datetime import datetime

from commun import charger_silver, lac_temporaire, session
from pyspark.sql import functions as F

import fabrique
from vigie import pseudo
from vigie.traitements import commun as c
from vigie.traitements import schemas


class TestCommun(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ["VIGIE_SUIVI"] = os.environ.get("VIGIE_SUIVI", "oui") if os.environ.get("VIGIE_PG_HOTE") else "non"
        cls.spark = session()
        lac_temporaire()

    def test_toutes_les_tables_se_creent_avec_leur_schema(self):
        for (couche, table) in schemas.TABLES:
            for reglage in ("v1", "v2"):
                destination = c.creer(self.spark, couche, table, reglage)
                self.assertEqual(destination.endswith("_v2"), reglage == "v2" and (couche, table) in schemas.SELON_REGLAGE)
                proprietes = {r["key"]: r["value"] for r in self.spark.sql(f"SHOW TBLPROPERTIES delta.`{destination}`").collect()}
                self.assertEqual(proprietes.get("delta.enableDeletionVectors"), "false", destination)

    def test_conformer_refuse_une_colonne_manquante(self):
        with self.assertRaises(ValueError):
            c.conformer(self.spark.createDataFrame([("P1",)], "poste STRING"), "gold", "dim_poste")

    def test_pseudo_poste_identique_a_python(self):
        postes = sorted(fabrique.postes())[:20] + [None]
        df = c.avec_pseudo_poste(self.spark.createDataFrame([(p,) for p in postes], "id_poste STRING"))
        obtenus = {r["id_poste"]: r["poste"] for r in df.collect()}
        for p in postes:
            self.assertEqual(obtenus[p], None if p is None else pseudo.pseudo_poste(fabrique.CLE_POSTES, p))
        plan = df._jdf.queryExecution().toString()
        self.assertNotIn(fabrique.CLE_POSTES.hex()[:16], plan.lower())

    def test_a_la_date_ne_change_pas_le_nombre_de_lignes(self):
        charger_silver(tables=("activites", "employes", "habilitations"))
        activites = c.lire(self.spark, "silver", "activites")
        resultat = c.a_la_date(activites, c.lire(self.spark, "silver", "employes"), c.lire(self.spark, "silver", "habilitations"))
        self.assertEqual(resultat.count(), activites.count())
        avant_droits = resultat.where(F.col("horodatage") < F.lit(datetime(2010, 2, 1))).select("usb_autorise").distinct().collect()
        self.assertEqual([r["usb_autorise"] for r in avant_droits], [None])
        apres = resultat.where(F.col("horodatage") >= F.lit(datetime(2010, 2, 1)))
        self.assertEqual(apres.where(F.col("usb_autorise").isNull()).count(), 0)
        self.assertGreater(apres.where("usb_autorise").count(), 0)
        self.assertGreater(apres.where("NOT usb_autorise").count(), 0)
        self.assertEqual(resultat.where(F.col("statut_employe").isNull()).count(), 0)
        administrateurs = {e["employe_pseudo"] for e in fabrique.silver_employes() if e["fonction"] == "ITAdmin"}
        trouves = {r["employe_pseudo"] for r in resultat.where("est_admin").select("employe_pseudo").distinct().collect()}
        self.assertTrue(trouves and trouves <= administrateurs)

    def test_ecrire_puis_lire_et_positions(self):
        lignes = [("activites.brutes", p, o, "E1", b"x", datetime(2026, 1, 1), datetime(2026, 1, 1), datetime(2026, 1, 1).date())
                  for p in range(3) for o in range(4)]
        df = self.spark.createDataFrame(lignes, schemas.TABLES[("bronze", "activites")][0])
        version = c.ecrire(df, "bronze", "activites", mode="append")
        self.assertEqual(c.lire(self.spark, "bronze", "activites", version=version).count(), 12)
        self.assertEqual(c.positions(df), {"activites.brutes|0": 4, "activites.brutes|1": 4, "activites.brutes|2": 4})


if __name__ == "__main__":
    unittest.main(verbosity=2)
