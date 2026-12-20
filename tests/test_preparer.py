import csv
import gzip
import json
import shutil
import tempfile
import unittest
from collections import Counter
from pathlib import Path

from vigie.sources import contrat
from vigie.sources.jeu_essai import generer
from vigie.sources.preparer import lire_activites, preparer

RACINE = Path(__file__).resolve().parent.parent


class TestPreparation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dossier = Path(tempfile.mkdtemp(prefix="vigie_"))
        cls.addClassCleanup(shutil.rmtree, cls.dossier)
        cls.conf = generer(cls.dossier, json.loads((RACINE / "conf" / "essai.json").read_text(encoding="utf-8")))
        cls.prepare = cls.dossier / "prepare"
        cls.manifeste = preparer(cls.dossier / "brut", cls.prepare, cls.conf)
        cls.messages = list(lire_activites(cls.prepare / "activites"))

    def lire_csv(self, nom):
        with open(self.prepare / nom, encoding="utf-8", newline="") as flux:
            return list(csv.DictReader(flux))

    def lire_jsonl(self, nom):
        return [json.loads(ligne) for ligne in (self.prepare / nom).read_text(encoding="utf-8").splitlines()]

    def test_tous_les_controles_passent(self):
        self.assertEqual([c for c in self.manifeste["controles"] if not c["reussi"]], [])
        self.assertTrue(self.manifeste["valide"])

    def test_messages_valides_tries_et_sans_indice(self):
        connus = {f"EMP{n:04d}" for n in range(1, 91)}
        self.assertFalse(any(contrat.controler(contrat.encoder(m), connus) for m in self.messages))
        self.assertEqual(self.messages, sorted(self.messages, key=contrat.cle_tri))
        self.assertEqual({tuple(m) for m in self.messages}, {(
            "version", "id_evenement", "journal", "type_evenement", "horodatage", "id_employe", "id_poste", "fichier", "origine")})

    def test_etiquettes_separees_et_comptes_usurpes(self):
        etiquettes, incidents = self.lire_csv("etiquettes.csv"), self.lire_csv("incidents.csv")
        self.assertEqual((len(etiquettes), len(incidents)), tuple(self.conf["attendu"]["corrige"]))
        par_identifiant = {m["id_evenement"]: m for m in self.messages}
        for e in etiquettes:
            self.assertEqual(par_identifiant[e["id_evenement"]]["id_employe"], e["id_employe_compte"])
        usurpes = [e for e in etiquettes if e["id_employe_compte"] != e["id_employe_malveillant"]]
        self.assertEqual((len(usurpes), {e["scenario"] for e in usurpes}), (8, {"3"}))

    def test_un_depart_ne_precede_jamais_la_derniere_activite(self):
        derniere = {m["id_employe"]: m["horodatage"] for m in self.messages}
        departs = [c["valeurs"] for c in self.lire_jsonl("changements_rh.jsonl") if c["valeurs"].get("statut") == "parti"]
        self.assertEqual(len(departs), 24)
        for d in departs:
            self.assertLess(derniere[d["id_employe"]], d["date_effet"])
            self.assertEqual(derniere[d["id_employe"]][:7], d["mois_depart"])

    def test_changements_dans_l_ordre_et_droits_revoques_au_depart(self):
        changements = self.lire_jsonl("changements_rh.jsonl")
        dates = [c["date_effet"] for c in changements]
        self.assertEqual(dates, sorted(dates))
        droits = {}
        for c in changements:
            v = c["valeurs"]
            if c["table"] == "habilitations":
                droits[v["id_employe"], v["type_habilitation"]] = v["statut"]
        partis = {c["valeurs"]["id_employe"] for c in changements if c["valeurs"].get("statut") == "parti"}
        self.assertFalse([cle for cle, statut in droits.items() if cle[0] in partis and statut != "revoquee"])
        self.assertEqual(sum(1 for c in changements if c["valeurs"].get("type_habilitation") == "administration" and c["valeurs"]["statut"] == "active"), 8)

    def test_modeles_et_cibles_de_demonstration(self):
        corrige = {e["id_evenement"] for e in self.lire_csv("etiquettes.csv")}
        with gzip.open(self.prepare / "journees_modeles.jsonl.gz", "rt", encoding="utf-8") as flux:
            modeles = [json.loads(ligne) for ligne in flux]
        self.assertTrue(modeles)
        self.assertFalse(corrige & {m["id_evenement"] for m in modeles})
        branchements = Counter(m["id_employe"] for m in self.messages if m["type_evenement"] == "branchement_usb")
        cibles = self.lire_csv("cibles_demo.csv")
        self.assertTrue(cibles)
        self.assertFalse([c for c in cibles if branchements[c["id_employe"]]])

    def test_deux_preparations_donnent_les_memes_fichiers(self):
        autre = preparer(self.dossier / "brut", self.dossier / "prepare_bis", self.conf)
        self.assertEqual(autre["fichiers"], self.manifeste["fichiers"])

    def test_une_ligne_perdue_est_detectee(self):
        copie = self.dossier / "abime"
        shutil.copytree(self.dossier / "brut", copie)
        lignes = (copie / "device.csv").read_text(encoding="utf-8").splitlines(keepends=True)
        (copie / "device.csv").write_text("".join(lignes[:-1]), encoding="utf-8", newline="")
        manifeste = preparer(copie, self.dossier / "prepare_abime", self.conf)
        self.assertFalse(manifeste["valide"])
        self.assertIn("P2", [c["code"] for c in manifeste["controles"] if not c["reussi"]])


if __name__ == "__main__":
    unittest.main()
