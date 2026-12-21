"""Silver sur tout le jeu d'essai : égalité exacte avec la référence de la fabrique (v1 et v2), bilans, porte qualité,
second passage sans rien écrire."""
import json
import shutil
import unittest
from pathlib import Path
from unittest import mock

from commun import fabrique, lac_temporaire, remplir_coffre, session
from test_lac_commun import (IGNORER_ACTIVITES, IGNORER_POSTES, bilans, comparer, ecrire_bronze, executer, maintenant_pg,
                             messages_activites, messages_cdc, messages_postes, nettoyer_supervision, reference)

from vigie.traitements import bronze, commun, porte, silver

REGLAGES = ("v1", "v2")


class TestSilver(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session()
        cls.dossier = lac_temporaire()
        cls.addClassCleanup(shutil.rmtree, cls.dossier, True)
        cls.debut = maintenant_pg()
        cls.addClassCleanup(nettoyer_supervision, cls.debut)
        remplir_coffre()
        cls.activites, cls.cdc, cls.postes = messages_activites(), messages_cdc(), messages_postes()
        ecrire_bronze(cls.spark, "activites", cls.activites)
        ecrire_bronze(cls.spark, "cdc_rh", cls.cdc)
        ecrire_bronze(cls.spark, "postes", cls.postes)
        cls.sorties = {r: silver.main(["--reglage", r]) for r in REGLAGES}

    def test_a_sorties(self):
        self.assertEqual(self.sorties, {"v1": 0, "v2": 0})

    def test_activites(self):
        for r in REGLAGES:
            with self.subTest(reglage=r):
                comparer(self, commun.lire(self.spark, "silver", "activites", r), reference(self.spark, "activites", r),
                         IGNORER_ACTIVITES, f"silver.activites {r}")

    def test_heures_ouvrees_selon_le_reglage(self):
        hors = {r: commun.lire(self.spark, "silver", "activites", r).where("hors_horaires").count() for r in REGLAGES}
        self.assertEqual(hors, {r: sum(l["hors_horaires"] for l in fabrique.silver_activites(r)) for r in REGLAGES})
        self.assertGreater(hors["v1"], hors["v2"])  # 7 h - 20 h ouvre plus large que 8 h - 18 h

    def test_rh_et_postes(self):
        for table in ("employes", "habilitations"):
            comparer(self, commun.lire(self.spark, "silver", table), reference(self.spark, table), nom=f"silver.{table}")
        comparer(self, commun.lire(self.spark, "silver", "postes"), reference(self.spark, "postes"), IGNORER_POSTES, "silver.postes")

    def test_bilans_et_quarantaine(self):
        attendus = {"activites": len(self.activites), "postes": len(self.postes),
                    "employes": sum(m["topic"] == "cdc.public.employes" for m in self.cdc),
                    "habilitations": sum(m["topic"] == "cdc.public.habilitations" for m in self.cdc)}
        lots = [b for b in bilans(self.debut, "v1") if b["id_lot"] >= 0]
        self.assertEqual(sorted(b["source"] for b in lots), sorted(attendus))  # un lot par source au premier passage
        for b in lots:
            with self.subTest(source=b["source"]):
                self.assertEqual((b["nb_lus"], b["nb_valides"], b["nb_quarantaine"], b["nb_doublons"], b["nb_effaces"], b["nb_tardifs"]),
                                 (attendus[b["source"]], attendus[b["source"]], 0, 0, 0, 0))
        fins = {}
        for m in self.activites:
            fins[f"{m['topic']}|{m['kafka_partition']}"] = m["kafka_offset"] + 1
        self.assertEqual(next(b for b in lots if b["source"] == "activites")["offsets_fin"], fins)
        v2 = [b for b in bilans(self.debut, "v2")]
        self.assertEqual({(b["source"], b["id_lot"], b["nb_lus"]) for b in v2 if b["source"] != "activites"},
                         {("employes", -1, 0), ("habilitations", -1, 0), ("postes", -1, 0)})  # RH et postes : déjà à jour
        for r in REGLAGES:
            self.assertEqual(commun.lire(self.spark, "silver", "quarantaine", r).count(), 0)
        controles = executer("analytics", "SELECT c.regle, c.nb_controles, c.nb_rejets FROM supervision.controles_qualite c "
                                          "JOIN supervision.bilans_lots b USING (id_requete, id_lot, source) "
                                          "WHERE b.ecrit_le >= %s AND b.source = 'activites' AND b.reglage = 'v1'", (self.debut,))
        par_regle = {regle: (n, rejets) for regle, n, rejets in controles}
        self.assertEqual(par_regle["cle_absente"], (len(self.activites), 0))
        self.assertEqual(par_regle["extension_inconnue"][0], sum(m["type_evenement"] == "copie_fichier" for m in fabrique.messages()))
        self.assertTrue(all(rejets == 0 for _, rejets in par_regle.values()), par_regle)

    def test_mesures(self):
        mesures = json.loads((Path(self.dossier) / "preuves" / "mesures" / "silver_v1.json").read_text(encoding="utf-8"))
        self.assertEqual(mesures["silver_v1_nb_lignes"], len(fabrique.messages()))
        self.assertEqual(mesures["silver_v1_nb_quarantaine"], 0)
        rh = json.loads((Path(self.dossier) / "preuves" / "mesures" / "silver_rh.json").read_text(encoding="utf-8"))
        self.assertEqual(rh["silver_nb_versions_employes"], len(fabrique.silver_employes()))

    def test_z_porte_puis_second_passage(self):
        anciens = executer("analytics", "SELECT count(*) FROM supervision.bilans_lots WHERE reglage IN ('v1', 'v2') "
                                        "AND id_verdict IS NULL AND ecrit_le < %s", (self.debut,))[0][0]
        if anciens:
            self.skipTest(f"{anciens} lots ouverts laissés par un autre essai : la porte les jugerait aussi")
        bronze.relever_cibles(self.spark)
        self.assertEqual(porte.main(["--reglage", "v1"]), 0)
        self.assertEqual(porte.main(["--reglage", "v2"]), 0)
        verdicts = executer("analytics", "SELECT reglage, code, nb_lus, derogation FROM supervision.verdicts_qualite "
                                         "WHERE rendu_le >= %s ORDER BY rendu_le", (self.debut,))
        total_v1 = len(self.activites) + len(self.cdc) + len(self.postes)
        self.assertEqual([tuple(v) for v in verdicts], [("v1", "conforme", total_v1, None), ("v2", "conforme", len(self.activites), None)])
        self.assertTrue(all(b["id_verdict"] for b in bilans(self.debut)), "lots jugés conformes : tous fermés")

        tables = ("activites", "quarantaine", "employes", "habilitations", "postes")
        avant = {t: commun.version_actuelle(self.spark, "silver", t) for t in tables}
        self.assertEqual(silver.main(["--reglage", "v1"]), 0)
        self.assertEqual({t: commun.version_actuelle(self.spark, "silver", t) for t in tables}, avant, "second passage : aucune écriture")
        vides = [b for b in bilans(self.debut, "v1") if b["id_verdict"] is None]
        self.assertEqual(sorted((b["source"], b["id_lot"], b["nb_lus"]) for b in vides),
                         [(s, -1, 0) for s in ("activites", "employes", "habilitations", "postes")])
        self.assertEqual(porte.main(["--reglage", "v1"]), 99)

    def test_zz_lot_pendant_le_flux(self):
        """Le flux continu tient le verrou de silver_activites : le travail en lot n'ouvre aucune requête, attend que les
        bilans du flux couvrent Bronze, puis note un passage sans donnée nouvelle. Sinon, échec après l'attente."""
        avant = commun.version_actuelle(self.spark, "silver", "activites")
        with mock.patch.object(bronze, "flux_actif", return_value=True), commun.verrou("silver_activites"):
            self.assertEqual(silver.main(["--reglage", "v1"]), 0)
            with mock.patch.object(silver, "ATTENTE_FLUX_S", 0), mock.patch.object(silver, "positions_atteintes", return_value={}):
                self.assertEqual(silver.main(["--reglage", "v1"]), 2)
        self.assertEqual(commun.version_actuelle(self.spark, "silver", "activites"), avant)
        passages = [b for b in bilans(self.debut, "v1", "activites") if b["id_requete"].startswith("silver_activites-flux-")]
        self.assertEqual([(b["id_lot"], b["nb_lus"], b["offsets_fin"]) for b in passages], [(-1, 0, {})])


if __name__ == "__main__":
    unittest.main(verbosity=2)
