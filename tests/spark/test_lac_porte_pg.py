"""Porte qualité sur le vrai PostgreSQL du workflow, sans Spark : lots écrits comme les écrit Silver, verdicts enregistrés,
lots fermés, codes de sortie. Un réglage propre à l'essai isole ses lignes de celles des autres fichiers."""
import os
import shutil
import tempfile
import unittest
import uuid

import commun  # noqa: F401 - chemins et variables des tests
from test_lac_commun import executer

from vigie.traitements import porte, qualite, silver

TOPIC = f"essai.lac.porte.{uuid.uuid4().hex[:8]}"


def controles(source, nb, rejets=None, sans=()):
    rejets = rejets or {}
    return [{"source": source, "regle": r.code, "criticite": r.criticite, "nb_controles": nb, "nb_rejets": rejets.get(r.code, 0)}
            for r in qualite.regles(source) if r.code not in sans]


def bilan(nb_lus, nb_valides, fin, nb_quarantaine=0):
    return {"source": "activites", "nb_lus": nb_lus, "nb_valides": nb_valides, "nb_quarantaine": nb_quarantaine,
            "nb_doublons": 0, "nb_effaces": 0, "nb_tardifs": 0, "offsets_fin": {f"{TOPIC}|0": fin}}


class TestPorteSurPostgres(unittest.TestCase):
    def setUp(self):
        self.reglage = f"essai_lac_{uuid.uuid4().hex[:8]}"
        self.debut = executer("analytics", "SELECT now()")[0][0]
        preuves = tempfile.mkdtemp(prefix="vigie_preuves_")
        self.addCleanup(shutil.rmtree, preuves, True)
        ancien = os.environ.get("VIGIE_PREUVES")
        os.environ["VIGIE_PREUVES"] = preuves
        self.addCleanup(lambda: os.environ.pop("VIGIE_PREUVES") if ancien is None else os.environ.update(VIGIE_PREUVES=ancien))
        self.addCleanup(executer, "analytics", "DELETE FROM supervision.cibles WHERE releve_le >= %s", (self.debut,))
        self.addCleanup(executer, "analytics", "DELETE FROM supervision.verdicts_qualite WHERE reglage = %s", (self.reglage,))
        self.addCleanup(executer, "analytics", "DELETE FROM supervision.bilans_lots WHERE reglage = %s", (self.reglage,))
        executer("analytics", "INSERT INTO supervision.cibles (positions) VALUES (%s::jsonb)", (f'{{"{TOPIC}|0": 100}}',))

    def porte(self, *options):
        return porte.main(["--reglage", self.reglage, *options])

    def dernier_verdict(self):
        return executer("analytics", "SELECT id_verdict, code, motifs, derogation, nb_lus FROM supervision.verdicts_qualite "
                                     "WHERE reglage = %s ORDER BY rendu_le DESC LIMIT 1", (self.reglage,))[0]

    def ouverts(self):
        return executer("analytics", "SELECT id_requete, id_lot FROM supervision.bilans_lots WHERE reglage = %s AND id_verdict IS NULL "
                                     "ORDER BY ecrit_le", (self.reglage,))

    def test_parcours_complet(self):
        # 1. Bronze relevé, Silver pas encore passé : incomplet.
        self.assertEqual(self.porte(), 2)
        self.assertEqual(self.dernier_verdict()[1], "incomplet")
        # 2. Un lot propre, toutes les règles exécutées : conforme, et le lot est fermé par ce verdict.
        silver.enregistrer_lot("r1", 0, self.reglage, [bilan(100, 100, 100)], controles("activites", 100))
        self.assertEqual(self.porte(), 0)
        id_verdict, code, motifs, derogation, nb_lus = self.dernier_verdict()
        self.assertEqual((code, motifs, derogation, nb_lus), ("conforme", [], None, 100))
        self.assertEqual(self.ouverts(), [])
        self.assertEqual(executer("analytics", "SELECT id_verdict FROM supervision.bilans_lots WHERE reglage = %s", (self.reglage,)),
                         [(id_verdict,)])
        # 3. Silver repasse sans rien de nouveau (lot -1) : 99.
        silver.enregistrer_lot("r2", -1, self.reglage, [silver.bilan_vide("activites")], [])
        self.assertEqual(self.porte(), 99)
        self.assertEqual(self.dernier_verdict()[1], "aucune_nouveaute")
        # 4. Un message illisible avec la clé de l'employé (règle bloquante) : non conforme, le lot reste ouvert.
        silver.enregistrer_lot("r3", 0, self.reglage, [bilan(50, 49, 150, 1)],
                               controles("activites", 50, {"dechiffrement_impossible": 1}))
        self.assertEqual(self.porte(), 2)
        _, code, motifs, _, _ = self.dernier_verdict()
        self.assertEqual(code, "non_conforme")
        self.assertTrue(any("dechiffrement_impossible" in m for m in motifs), motifs)
        self.assertEqual(self.ouverts(), [("r3", 0)])
        # 5. Le même lot, contesté, passe avec une justification écrite : dérogation enregistrée, lot fermé.
        texte = "clé de l'employé remplacée pendant l'essai, message perdu"
        self.assertEqual(self.porte("--derogation", texte), 0)
        _, code, motifs, derogation, nb_lus = self.dernier_verdict()
        self.assertEqual((code, derogation, nb_lus), ("derogation", texte, 50))
        self.assertTrue(all(m.startswith("lots contestés : ") for m in motifs), motifs)
        self.assertEqual(self.ouverts(), [])
        # 6. Bilan déséquilibré : bilan_faux, même avec une dérogation.
        silver.enregistrer_lot("r4", 0, self.reglage, [bilan(10, 8, 160)], controles("activites", 10))
        self.assertEqual(self.porte("--derogation", "on publie quand même cette fois"), 2)
        self.assertEqual(self.dernier_verdict()[1:4:2], ("bilan_faux", None))
        executer("analytics", "DELETE FROM supervision.bilans_lots WHERE reglage = %s AND id_requete = 'r4'", (self.reglage,))
        # 7. Une règle jamais exécutée : rien_controle.
        silver.enregistrer_lot("r5", 0, self.reglage, [bilan(10, 10, 170)], controles("activites", 10, sans=("cle_absente",)))
        self.assertEqual(self.porte(), 2)
        _, code, motifs, _, _ = self.dernier_verdict()
        self.assertEqual(code, "rien_controle")
        self.assertTrue(any("cle_absente" in m for m in motifs), motifs)

    def test_lot_rejoue_remplace_les_comptes(self):
        """foreachBatch peut rejouer un lot : le second bilan remplace le premier, sans toucher id_verdict."""
        silver.enregistrer_lot("r1", 0, self.reglage, [bilan(100, 90, 100, 10)], controles("activites", 100))
        silver.enregistrer_lot("r1", 0, self.reglage, [bilan(100, 100, 100)], controles("activites", 100))
        lignes = executer("analytics", "SELECT nb_valides, nb_quarantaine FROM supervision.bilans_lots WHERE reglage = %s", (self.reglage,))
        self.assertEqual(lignes, [(100, 0)])
        nb = executer("analytics", "SELECT count(*) FROM supervision.controles_qualite c JOIN supervision.bilans_lots b "
                                   "USING (id_requete, id_lot, source) WHERE b.reglage = %s", (self.reglage,))[0][0]
        self.assertEqual(nb, len(qualite.regles("activites")))


if __name__ == "__main__":
    unittest.main(verbosity=2)
