"""Porte qualité, décision pure (sans Spark ni base), et cohérence de la liste des règles de qualité."""
import contextlib
import inspect
import io
import re
import unittest

from vigie.sources import contrat
from vigie.traitements import porte, qualite
from vigie.traitements.porte import Bilan, Controle

CIBLES = {"activites.brutes|0": 100}


def bilan(source="activites", nb_lus=100, nb_valides=None, lot=0, requete="r1", **autres):
    valides = nb_lus - sum(autres.get(n, 0) for n in ("nb_quarantaine", "nb_doublons", "nb_effaces")) if nb_valides is None else nb_valides
    return Bilan(requete, lot, source, nb_lus, valides, **autres)


def controles(b: Bilan, rejets=None, sans=()):
    """Un contrôle par règle de la source, comme les écrit Silver ; `rejets` : {code: nombre}."""
    rejets = rejets or {}
    return [Controle(b.id_requete, b.id_lot, b.source, r.code, r.criticite, b.nb_lus - b.nb_effaces, rejets.get(r.code, 0))
            for r in qualite.regles(b.source) if r.code not in sans]


def decider(bilans, liste_controles, contestes=([], []), attendu=False, derogation="", cibles=CIBLES, atteints=None):
    return porte.decider(cibles, CIBLES if atteints is None else atteints, (bilans, liste_controles), contestes, attendu, derogation)


class TestAvancement(unittest.TestCase):
    def test_sans_cibles_rien_n_est_controle(self):
        v = decider([bilan()], [], cibles=None)
        self.assertEqual((v.code, porte.code_sortie(v)), ("rien_controle", 2))

    def test_silver_en_retard_sur_bronze(self):
        v = decider([bilan()], [], atteints={"activites.brutes|0": 97})
        self.assertEqual(v.code, "incomplet")
        self.assertIn("activites.brutes|0 : 3 messages", v.motifs[0])

    def test_aucun_bilan_ouvert(self):
        self.assertEqual(decider([], []).code, "rien_controle")


class TestDecision(unittest.TestCase):
    def test_lot_propre_conforme(self):
        b = bilan()
        v = decider([b], controles(b))
        self.assertEqual((v.code, v.motifs, porte.code_sortie(v)), ("conforme", (), 0))

    def test_rien_de_nouveau_99(self):
        b = bilan(nb_lus=0, lot=-1)
        v = decider([b], [])
        self.assertEqual((v.code, porte.code_sortie(v)), ("aucune_nouveaute", 99))

    def test_rien_lu_alors_que_des_donnees_sont_attendues(self):
        self.assertEqual(decider([bilan(nb_lus=0, lot=-1)], [], attendu=True).code, "rien_controle")

    def test_regle_non_executee(self):
        b = bilan()
        v = decider([b], controles(b, sans=("horodatage_invalide",)))
        self.assertEqual(v.code, "rien_controle")
        self.assertIn("activites/horodatage_invalide", v.motifs[0])

    def test_regle_toujours_qui_n_a_pas_vu_toutes_les_lignes(self):
        b = bilan(nb_lus=100, nb_effaces=4)
        liste = [c if c.regle != "cle_absente" else Controle(c.id_requete, c.id_lot, c.source, c.regle, c.criticite, 95, 0)
                 for c in controles(b)]
        self.assertEqual(decider([b], liste).code, "rien_controle")
        self.assertEqual(decider([b], controles(b)).code, "conforme")  # 96 = 100 lues - 4 effacées

    def test_bilan_faux(self):
        b = bilan(nb_lus=100, nb_valides=90, nb_quarantaine=5)
        self.assertEqual(decider([b], controles(b)).code, "bilan_faux")

    def test_aucun_rejet_bloquant_tolere(self):
        b = bilan(nb_lus=100, nb_quarantaine=1)
        v = decider([b], controles(b, {"dechiffrement_impossible": 1}))
        self.assertEqual((v.code, porte.code_sortie(v)), ("non_conforme", 2))

    def test_majeure_plancher_de_cinq_lignes(self):
        for rejets, code in ((5, "conforme"), (6, "non_conforme")):
            b = bilan(nb_lus=100, nb_quarantaine=rejets)
            self.assertEqual(decider([b], controles(b, {"poste_invalide": rejets})).code, code, rejets)

    def test_majeure_un_pour_cent(self):
        for rejets, code in ((100, "conforme"), (101, "non_conforme")):
            b = bilan(nb_lus=10_000, nb_quarantaine=rejets)
            self.assertEqual(decider([b], controles(b, {"json_illisible": rejets})).code, code, rejets)

    def test_mineure_cinq_pour_cent(self):
        for rejets, code in ((500, "conforme"), (501, "non_conforme")):
            b = bilan(nb_lus=10_000)
            self.assertEqual(decider([b], controles(b, {"extension_inconnue": rejets})).code, code, rejets)

    def test_retard_ne_bloque_jamais_mais_se_signale(self):
        b = bilan(nb_lus=10_000, nb_tardifs=9_000)
        v = decider([b], controles(b, {"evenement_tardif": 9_000}))
        self.assertEqual(v.code, "conforme")
        self.assertIn("amorcer_scoring", v.motifs[0])

    def test_quarantaine_trop_grande_ou_sans_ligne_valide(self):
        b = bilan(nb_lus=1_000, nb_quarantaine=11)  # rejets répartis sur deux règles, chacune sous son seuil
        v = decider([b], controles(b, {"poste_invalide": 6, "type_inconnu": 5}))
        self.assertEqual(v.code, "non_conforme")
        self.assertIn("11 lignes en quarantaine", " ".join(v.motifs))
        p = bilan(source="postes", nb_lus=3, nb_quarantaine=3)  # 3 rejets : sous le plancher de 5, mais plus rien de valide
        v = decider([p], controles(p, {"json_illisible": 3}))
        self.assertEqual(v.code, "non_conforme")
        self.assertIn("postes : aucune ligne valide", v.motifs)

    def test_derogation_ecrite(self):
        b = bilan(nb_lus=100, nb_quarantaine=1)
        v = decider([b], controles(b, {"dechiffrement_impossible": 1}), derogation="  clé remplacée par erreur, message perdu  ")
        self.assertEqual((v.code, porte.code_sortie(v)), ("derogation", 0))
        self.assertEqual(v.motifs[-1], "dérogation : clé remplacée par erreur, message perdu")

    def test_une_derogation_ne_couvre_pas_un_controle_absent(self):
        b = bilan()
        v = decider([b], controles(b, sans=("cle_absente",)), derogation="on publie quand même cette fois")
        self.assertEqual(v.code, "rien_controle")

    def test_lots_contestes_juges_a_part(self):
        neuf = bilan(nb_lus=10_000, requete="r2")
        ancien = bilan(nb_lus=100, nb_quarantaine=50, requete="r1")
        mauvais = controles(ancien, {"poste_invalide": 50})
        ensemble = decider([neuf, ancien], controles(neuf) + mauvais)
        a_part = decider([neuf], controles(neuf), contestes=([ancien], mauvais))
        # Mélangés, 50 rejets sur 10 100 lignes passent sous le seuil de 1 % : l'anomalie d'hier serait diluée.
        self.assertEqual(ensemble.code, "conforme")
        self.assertEqual(a_part.code, "non_conforme")
        self.assertTrue(all(m.startswith("lots contestés : ") for m in a_part.motifs))

    def test_le_jugement_le_plus_severe_gagne(self):
        neuf, vide = bilan(requete="r2"), bilan(nb_lus=0, lot=-1)
        self.assertEqual(decider([neuf], controles(neuf), contestes=([vide], [])).code, "conforme")
        faux = bilan(nb_lus=10, nb_valides=3)
        self.assertEqual(decider([neuf], controles(neuf), contestes=([faux], controles(faux))).code, "bilan_faux")

    def test_derogation_trop_courte_refusee(self):
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as sortie:
            porte.main(["--reglage", "v1", "--derogation", "  bof  "])
        self.assertEqual(sortie.exception.code, 2)

    def test_nom_de_la_table_jugee(self):
        self.assertEqual((porte.table_activites("v1"), porte.table_activites("v2")), ("activites", "activites_v2"))


class TestRegles(unittest.TestCase):
    def test_codes_uniques_et_criticites_connues(self):
        for source in qualite.SOURCES:
            codes = [r.code for r in qualite.regles(source)]
            self.assertEqual(len(codes), len(set(codes)), source)
            self.assertEqual(len(qualite.toujours(source)), 1, source)
        for r in qualite.REGLES:
            self.assertIn(r.criticite, qualite.CRITICITES)
            self.assertIn(r.etape, qualite.ETAPES)
            self.assertTrue(r.description, r.code)
            for sql in (r.si, r.rejet):
                self.assertEqual(sql.count("("), sql.count(")"), sql)
                self.assertEqual(sql.count("'") % 2, 0, sql)
        self.assertTrue(all(r.etape == "message" for r in qualite.REGLES if r.source != "activites"))

    def test_les_codes_du_controle_des_sources_existent_dans_silver(self):
        codes = {r.code for r in qualite.regles("activites")}
        messages = [b"{", b'{"version": 1}', contrat.encoder({"version": 1, "id_evenement": "x", "journal": "usb", "type_evenement": "teleportation",
                                                       "horodatage": "2099-01-01T00:00:00", "id_employe": "?12", "id_poste": "PC-1",
                                                       "fichier": None, "origine": "rejeu"})]
        trouves = {code for m in messages for code in contrat.controler(m, set())}
        self.assertTrue(trouves and trouves <= codes, trouves - codes)
        corps = inspect.getsource(contrat.controler)  # tous les codes que le contrôle des sources peut rendre
        tous = {a or b for a, b in re.findall(r'(?:return|=) \["([a-z_]+)"\]|codes\.append\("([a-z_]+)"\)', corps)}
        self.assertGreaterEqual(len(tous), 9)
        self.assertTrue(tous <= codes, tous - codes)

    def test_fiche_complete(self):
        fiche = qualite.fiche()
        for r in qualite.REGLES:
            self.assertIn(f"`{r.code}`", fiche)
        with contextlib.redirect_stdout(io.StringIO()) as sortie:
            self.assertEqual(qualite.main([]), 0)
        self.assertEqual(sortie.getvalue(), fiche)


if __name__ == "__main__":
    unittest.main(verbosity=2)
