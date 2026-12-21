"""Parties de Gold qui se vérifient sans Spark : masquage du cube, contrôles du corrigé, tables couvertes par l'effacement,
durées de conservation et colonnes publiées face au DDL de la base analytics.

pyspark n'est pas installé dans l'essai Python pur : le temps d'importer un module de traitement, ses modules sont
remplacés par des objets vides. Seules des fonctions qui n'appellent pas Spark sont essayées ici.
"""
import csv
import importlib
import random
import re
import sys
import unittest
from collections import defaultdict
from datetime import date
from itertools import product
from pathlib import Path
from unittest import mock

import fabrique

from vigie.regles import GRAVITES
from vigie.sources.contrat import PREFIXE, TYPES_PAR_JOURNAL
from vigie.traitements import schemas

RACINE = Path(__file__).resolve().parents[1]
FAUX_MODULES = ("pyspark", "pyspark.sql", "pyspark.sql.functions", "pyspark.sql.window", "pyspark.sql.types", "delta", "delta.tables")


def importer(nom: str):
    """Importe un module de vigie.traitements avec des modules Spark factices, sans les laisser dans sys.modules."""
    with mock.patch.dict(sys.modules, {module: mock.MagicMock() for module in FAUX_MODULES}):
        for deja in [m for m in sys.modules if m.startswith("vigie.traitements.") and m != "vigie.traitements.schemas"]:
            del sys.modules[deja]
        return importlib.import_module(nom)


gold = importer("vigie.traitements.gold")
etiquettes = importer("vigie.traitements.etiquettes")
publication = importer("vigie.traitements.publication")
effacement = importer("vigie.traitements.effacement")
maintenance = importer("vigie.traitements.maintenance")


def colonnes(couche: str, table: str) -> set[str]:
    """Noms des colonnes d'une table du lac, lus dans sa définition (aucun type composé n'y contient « , » suivi d'un nom)."""
    ddl = schemas.TABLES[(couche, table)][0]
    return {m.group(1) for m in re.finditer(r"(?:^|, )([a-z_0-9]+) [A-Z]", ddl)}


def cube(detail: list[tuple]) -> list[dict]:
    """GROUP BY CUBE (mois, departement, type_evenement) en Python. detail : (mois, dép., type, employé, nb, signaux)."""
    groupes = defaultdict(lambda: {"employes": set(), "signales": set(), "nb": 0, "sig": 0})
    for mois, dep, type_evenement, employe, nb, sig in detail:
        for masque in product((0, 1), repeat=3):
            cle = tuple(None if m else v for m, v in zip(masque, (mois, dep, type_evenement)))
            g = groupes[cle, 4 * masque[0] + 2 * masque[1] + masque[2]]
            g["employes"].add(employe)
            g["nb"] += nb
            g["sig"] += sig
            if sig:
                g["signales"].add(employe)
    return [{"mois": k[0], "departement": k[1], "type_evenement": k[2], "niveau_agregat": niveau,
             "nb_employes": len(g["employes"]), "nb_employes_signales": len(g["signales"]), "nb_evenements": g["nb"],
             "nb_hors_horaires": 0, "nb_signaux": g["sig"]} for (k, niveau), g in groupes.items()]


def lignes_du_cube(cellules: list[dict]) -> dict[tuple, list[dict]]:
    index = {tuple(c[a] for a in gold.AXES): c for c in cellules}
    lignes = defaultdict(list)
    for cle, cellule in index.items():
        for rang in range(3):
            if cle[rang] is not None:
                lignes[cle[:rang] + (None,) + cle[rang + 1:], rang].append(cellule)
    return {k: (index[k[0]], v) for k, v in lignes.items()}


class TestMasquage(unittest.TestCase):
    def verifier(self, cellules: list[dict]):
        masquees, primaires, complements = gold.masquer(cellules)
        self.assertEqual(len(masquees), len(cellules))
        par_cle ={tuple(c[a] for a in gold.AXES): c for c in masquees}
        for cellule in cellules:
            apres = par_cle[tuple(cellule[a] for a in gold.AXES)]
            if cellule["nb_employes"] < gold.PETIT_GROUPE:
                self.assertTrue(apres["masque"], cellule)
            if apres["masque"]:
                self.assertTrue(all(apres[m] is None for m in gold.MESURES_CUBE))
            else:
                self.assertEqual({m: apres[m] for m in gold.MESURES_CUBE}, {m: cellule[m] for m in gold.MESURES_CUBE})
        for (total, membres) in lignes_du_cube(masquees).values():
            if not total["masque"]:
                self.assertNotEqual(sum(m["masque"] for m in membres), 1, "une soustraction révélerait la cellule masquée")
        self.assertEqual(primaires, sum(c["nb_employes"] < gold.PETIT_GROUPE for c in cellules))
        self.assertEqual(primaires + complements, sum(c["masque"] for c in masquees))
        return par_cle, complements

    def test_un_petit_departement_entraine_un_masquage_complementaire(self):
        detail = [("2010-01", dep, "connexion", f"{dep}{n}", 3, 0) for dep, effectif in (("A", 9), ("B", 7), ("C", 3)) for n in range(effectif)]
        par_cle, complements = self.verifier(cube(detail))
        self.assertTrue(par_cle["2010-01", "C", "connexion"]["masque"])
        self.assertTrue(par_cle["2010-01", "B", "connexion"]["masque"])  # la plus petite des autres cellules de la ligne
        self.assertFalse(par_cle["2010-01", "A", "connexion"]["masque"])
        self.assertFalse(par_cle[None, None, None]["masque"])
        self.assertGreaterEqual(complements, 1)

    def test_rien_n_est_masque_quand_tous_les_groupes_sont_assez_grands(self):
        detail = [(m, d, t, f"{d}{n}", 1, n % 2) for m in ("2010-01", "2010-02") for d in "AB" for t in ("connexion", "copie_fichier")
                  for n in range(6)]
        masquees, primaires, complements = gold.masquer(cube(detail))
        self.assertEqual((primaires, complements), (0, 0))
        self.assertFalse(any(c["masque"] for c in masquees))

    def test_cubes_tires_au_hasard(self):
        hasard = random.Random(11)
        for _ in range(40):
            detail = []
            for employe in range(hasard.randint(3, 60)):
                dep = hasard.choice("ABCDEF"[:hasard.randint(1, 6)])
                for mois in hasard.sample(["2010-01", "2010-02", "2010-03"], hasard.randint(1, 3)):
                    for type_evenement in hasard.sample(["connexion", "branchement_usb", "copie_fichier"], hasard.randint(1, 3)):
                        detail.append((mois, dep, type_evenement, f"e{employe}", hasard.randint(1, 9), hasard.randint(0, 1)))
            cellules = cube(detail)
            self.verifier(cellules)
            melangees = cellules[:]
            hasard.shuffle(melangees)
            self.assertEqual(sorted(map(repr, gold.masquer(melangees)[0])), sorted(map(repr, gold.masquer(cellules)[0])))


class TestDimensions(unittest.TestCase):
    def test_activites_conformes_au_contrat(self):
        self.assertEqual({(t, j) for _, t, j, _, _ in gold.ACTIVITES},
                         {(t, j) for j, types in TYPES_PAR_JOURNAL.items() for t in types})
        self.assertEqual(len({a[0] for a in gold.ACTIVITES}), len(gold.ACTIVITES))
        self.assertEqual({a[1] for a in gold.ACTIVITES if a[4]}, {"deconnexion", "retrait_usb"})

    def test_commits_qui_ne_font_que_retirer(self):
        self.assertTrue(all(gold.retrait_seulement(op, None) for op in ("DELETE", "OPTIMIZE", "VACUUM START", "VACUUM END")))
        suppression = {"numTargetRowsInserted": "0", "numTargetRowsUpdated": "0", "numTargetRowsDeleted": "12"}
        self.assertTrue(gold.retrait_seulement("MERGE", suppression))
        self.assertFalse(gold.retrait_seulement("MERGE", {**suppression, "numTargetRowsInserted": "1"}))
        self.assertFalse(gold.retrait_seulement("MERGE", {**suppression, "numTargetRowsUpdated": "3"}))
        self.assertFalse(gold.retrait_seulement("MERGE", None))  # nombres inconnus : prudence
        for operation in ("WRITE", "STREAMING UPDATE", "UPDATE", "CREATE OR REPLACE TABLE"):
            self.assertFalse(gold.retrait_seulement(operation, {}), operation)

    def test_jours_et_tables_du_reglage(self):
        self.assertEqual(len(gold.JOURS), 7)
        for table in gold.TABLES_DU_REGLAGE:
            self.assertIn(("gold", table), schemas.SELON_REGLAGE)


class TestFichiersDuCorrige(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.incidents = etiquettes.lire_csv(fabrique.prepare() / "incidents.csv")
        cls.etiquettes = etiquettes.lire_csv(fabrique.prepare() / "etiquettes.csv")

    def fautes(self, incidents=None, lignes=None) -> dict:
        resultat = etiquettes.controler_fichiers(incidents or self.incidents, lignes or self.etiquettes)
        return {cle: n for cle, n in resultat.items() if n and cle != "nb_hors_episode"}

    def test_le_corrige_du_jeu_d_essai_est_coherent(self):
        self.assertEqual(self.fautes(), {})
        resume = etiquettes.resumer(self.incidents, self.etiquettes)
        self.assertEqual(resume["nb_lignes"], len(fabrique.silver_etiquettes()))
        self.assertEqual(resume["nb_incidents"], len(self.incidents))
        self.assertEqual(sum(resume[f"nb_scenario_{s}"] for s in etiquettes.SCENARIOS), resume["nb_lignes"])
        attendu = sum(e["employe_pseudo"] != e["personne_pseudo"] for e in fabrique.silver_etiquettes())
        self.assertEqual(resume["nb_comptes_differents"], attendu)

    def test_chaque_ecart_est_compte(self):
        modifiees = [dict(e) for e in self.etiquettes]
        modifiees[0]["scenario"] = "3" if modifiees[0]["scenario"] != "3" else "1"
        self.assertEqual(self.fautes(lignes=modifiees), {"nb_desaccords_incident": 1})
        self.assertEqual(self.fautes(lignes=self.etiquettes[1:]), {"nb_compteurs_faux": 1})
        self.assertEqual(self.fautes(lignes=self.etiquettes + self.etiquettes[:1]), {"nb_doublons": 1, "nb_compteurs_faux": 1})
        inconnue = dict(self.etiquettes[0], id_incident="INC-999")
        self.assertEqual(self.fautes(lignes=[inconnue] + self.etiquettes[1:]), {"nb_incident_inconnu": 1, "nb_compteurs_faux": 1})
        illisible = dict(self.etiquettes[0], horodatage="hier soir")
        self.assertEqual(self.fautes(lignes=[illisible] + self.etiquettes[1:]), {"nb_illisibles": 1, "nb_compteurs_faux": 1})

    def test_prefixes_des_journaux(self):
        self.assertEqual(set(etiquettes.COMPTEURS), set(PREFIXE.values()))
        with open(fabrique.prepare() / "incidents.csv", encoding="utf-8", newline="") as flux:
            entete = next(csv.reader(flux))
        self.assertTrue(set(etiquettes.COMPTEURS.values()) <= set(entete))


class TestCouvertureDeLEffacement(unittest.TestCase):
    PSEUDONYMES = {"employe_pseudo", "personne_pseudo", "titulaire_pseudo"}

    def test_toute_table_qui_porte_un_pseudonyme_est_traitee(self):
        traitees = {(couche, table): set(cols) for couche, table, cols in effacement.PAR_PSEUDONYME}
        traitees[effacement.TITULAIRES[:2]] = {effacement.TITULAIRES[2]}
        for (couche, table) in schemas.TABLES:
            portees = colonnes(couche, table) & self.PSEUDONYMES
            if portees:
                self.assertEqual(traitees.get((couche, table)), portees, f"{couche}.{table}")
        for (couche, table), cols in traitees.items():
            self.assertTrue(cols <= colonnes(couche, table) | {"kafka_cle"}, f"{couche}.{table}")

    def test_faits_bronze_et_ordre(self):
        avec_cle = {(couche, table) for (couche, table) in schemas.TABLES if "employe_sk" in colonnes(couche, table)} - {("gold", "dim_employe")}
        self.assertEqual(set(effacement.PAR_CLE_EMPLOYE), avec_cle)
        bronze = {table for couche, table in schemas.TABLES if couche == "bronze"}
        self.assertEqual(bronze, {"activites"} | {table for _, table, _ in effacement.PAR_IDENTIFIANT})
        ordre = [(couche, table) for couche, table, _ in effacement.PAR_PSEUDONYME]
        self.assertLess(ordre.index(("gold", "dim_employe")), ordre.index(("silver", "employes")))


class TestConservation(unittest.TestCase):
    def test_reculer_de_quelques_mois(self):
        self.assertEqual(maintenance.reculer(date(2011, 3, 31), 1), date(2011, 2, 28))
        self.assertEqual(maintenance.reculer(date(2012, 3, 31), 1), date(2012, 2, 29))
        self.assertEqual(maintenance.reculer(date(2011, 5, 15), 12), date(2010, 5, 15))
        self.assertEqual(maintenance.reculer(date(2010, 1, 10), 3), date(2009, 10, 10))
        self.assertEqual(maintenance.reculer(date(2010, 1, 10), 0), date(2010, 1, 10))

    def test_regles_sur_des_colonnes_existantes(self):
        for (couche, table), (colonne, mois, reference) in maintenance.CONSERVATION.items():
            self.assertIn(colonne, colonnes(couche, table), f"{couche}.{table}")
            self.assertIn(reference, ("metier", "table"))
            self.assertGreater(mois, 0)
        for couche, table in maintenance.ALERTES:
            self.assertTrue({"id_alerte", "jour"} <= colonnes(couche, table))
            self.assertNotIn((couche, table), maintenance.CONSERVATION)

    def test_mode_de_purge(self):
        with mock.patch.dict("os.environ", {"VIGIE_PURGE": "compter"}):
            self.assertEqual(maintenance.mode_purge(), "compter")
        with mock.patch.dict("os.environ", {"VIGIE_PURGE": "tout"}):
            with self.assertRaises(RuntimeError):
                maintenance.mode_purge()


class TestPublication(unittest.TestCase):
    def test_colonnes_publiees_egales_au_ddl(self):
        sql = (RACINE / "infra" / "postgres" / "30-analytics.sql").read_text(encoding="utf-8")
        for table, publiees in publication.COLONNES.items():
            bloc = re.search(rf"CREATE TABLE public\.{table} \((.*?)\n\);", sql, re.S)
            self.assertIsNotNone(bloc, table)
            noms = [m.group(1) for m in re.finditer(r"^\s{4}([a-z_0-9]+)\s", bloc.group(1), re.M)]
            self.assertEqual(sorted(noms), sorted(publiees), table)
        self.assertNotIn("personne_pseudo", {c for cols in publication.COLONNES.values() for c in cols})

    def test_rangs_de_gravite(self):
        self.assertEqual(list(publication.RANG_GRAVITE), list(GRAVITES))
        self.assertEqual(list(publication.RANG_GRAVITE.values()), [0, 1, 2, 3])


if __name__ == "__main__":
    unittest.main()
