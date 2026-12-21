"""temps_cube sur de petites tables inventées : l'étoile est écrite avec les fonctions de Gold dans un lac temporaire, le
cube publié par publication.basculer dans la vraie base analytics du workflow.

Quatre départements inventés, dont deux de moins de 5 personnes que dim_employe regroupe dans AUTRES ; un employé arrivé
en février, dont les faits de janvier n'ont pas de version (INCONNU) ; trois événements du générateur, signalés, que ni le
cube ni la question posée aux faits ne doivent compter. Le réglage v2 n'a pas les faits des Achats : un groupe de moins.
Sans PostgreSQL (hors du workflow), seule la question posée aux faits est essayée.
"""
import contextlib
import io
import json
import os
import unittest
from collections import defaultdict
from contextlib import closing
from datetime import date, datetime, timedelta
from unittest import mock

os.environ["VIGIE_SUIVI"] = os.environ.get("VIGIE_SUIVI", "oui") if os.environ.get("VIGIE_PG_HOTE") else "non"

from commun import lac_temporaire, session  # noqa: E402

from vigie import config  # noqa: E402
from vigie.pseudo import PSEUDO_INCONNU  # noqa: E402
from vigie.traitements import commun as c  # noqa: E402
from vigie.traitements import gold, publication, temps_cube  # noqa: E402
from vigie.traitements.schemas import TABLES  # noqa: E402

AVEC_PG = config.suivi_actif()
PG_ABSENT = "PostgreSQL du workflow Essais absent"
EFFECTIFS = {"Finance": 7, "Achats": 5, "Atelier": 2, "Accueil": 1}  # moins de 5 personnes : AUTRES dans dim_employe
ARRIVEE = datetime(2010, 2, 1)  # le dernier employé, aux Finances, n'a pas de version avant cette date
JOURS = [date(2010, 1, 4) + timedelta(days=n) for n in range(3)] + [date(2010, 2, 2) + timedelta(days=n) for n in range(3)]
TYPES = ("connexion", "copie_fichier", "branchement_usb")
SIGNALES = {1, 2, 3, 8, 13, 16}  # numéros des employés qui ont un événement signalé (16 : l'arrivée tardive)
GENERATEUR = 4                  # employé des Finances jamais signalé dans l'historique, signalé par le générateur
ACTIVITES = ("id_evenement STRING, employe_pseudo STRING, type_evenement STRING, horodatage TIMESTAMP, mois STRING, "
             "jour DATE, relation_poste STRING, hors_horaires BOOLEAN, extension STRING, origine STRING, poste STRING")
CLES = {"cube_requete_cube_ms", "cube_requete_detail_ms", "cube_requete_nb_groupes", "cube_requete_nb_passages"}


def pseudo(numero: int) -> str:
    return f"E{numero:020x}"


def employes() -> list[dict]:
    """silver.employes inventée : une version par employé, numérotés à partir de 1 dans l'ordre de EFFECTIFS."""
    departements = [d for d, effectif in EFFECTIFS.items() for _ in range(effectif)] + ["Finance"]
    return [{"employe_pseudo": pseudo(numero), "fonction": "Employe", "departement": departement,
             "unite_fonctionnelle": "Unite", "statut": "actif",
             "valide_du": ARRIVEE if numero == len(departements) else datetime(2009, 1, 1),
             "valide_au": datetime(2200, 1, 1), "est_courant": True}
            for numero, departement in enumerate(departements, 1)]


def evenements() -> list[dict]:
    """Chaque employé, chaque jour, chaque type ; l'arrivée tardive en janvier seulement, avant sa version. Un événement
    signalé par employé de SIGNALES, et trois événements du générateur, signalés eux aussi."""
    lignes = []
    for numero, e in enumerate(employes(), 1):
        for jour in JOURS:
            if e["valide_du"] == ARRIVEE and jour >= ARRIVEE.date():
                continue
            for rang, type_evenement in enumerate(TYPES):
                lignes.append({"employe_pseudo": e["employe_pseudo"], "type_evenement": type_evenement,
                               "horodatage": datetime(jour.year, jour.month, jour.day, 9 + 5 * rang), "origine": "rejeu",
                               "signale": numero in SIGNALES and jour == JOURS[0] and rang == 1})
    lignes += [{"employe_pseudo": pseudo(GENERATEUR), "type_evenement": "copie_fichier", "origine": "generateur",
                "horodatage": datetime(2010, 2, 3, 10 + n), "signale": True} for n in range(3)]
    return [{**e, "id_evenement": f"EV-{n:05d}"} for n, e in enumerate(lignes)]


def departement_de(evenement: dict) -> str:
    return next(e["departement"] for e in employes() if e["employe_pseudo"] == evenement["employe_pseudo"])


def parts_attendues(lignes: list[dict]) -> dict[str, float]:
    """Part des employés signalés par département, en Python : département de la version valable à la date du fait,
    regroupé dans AUTRES sous 5 personnes, INCONNU sans version ; historique rejoué seulement."""
    versions = {e["employe_pseudo"]: e for e in employes()}
    effectifs = defaultdict(set)
    for e in employes():
        effectifs[e["departement"]].add(e["employe_pseudo"])
    general = {d: d if len(p) >= gold.PETIT_GROUPE else "AUTRES" for d, p in effectifs.items()}
    personnes, signales = defaultdict(set), defaultdict(set)
    for e in lignes:
        if e["origine"] != "rejeu":
            continue
        v = versions[e["employe_pseudo"]]
        departement = general[v["departement"]] if v["valide_du"] <= e["horodatage"] < v["valide_au"] else "INCONNU"
        personnes[departement].add(e["employe_pseudo"])
        if e["signale"]:
            signales[departement].add(e["employe_pseudo"])
    return {d: 100.0 * len(signales[d]) / len(p) for d, p in personnes.items()}


def ecrire_dim(spark, lignes: list[dict]) -> None:
    c.ecrire(gold.dim_employe(spark.createDataFrame(lignes, TABLES[("silver", "employes")][0])), "gold", "dim_employe")


def ecrire_faits(spark, reglage: str, lignes: list[dict], avec_cube: bool = True) -> None:
    """gold.fait_activites (et gold.cube_activite, masqué) du réglage, calculés par les fonctions de Gold."""
    activites = spark.createDataFrame(
        [(e["id_evenement"], e["employe_pseudo"], e["type_evenement"], e["horodatage"], e["horodatage"].strftime("%Y-%m"),
          e["horodatage"].date(), "sien", e["horodatage"].hour >= 18, None, e["origine"], "P0") for e in lignes], ACTIVITES)
    dims = {"dim_employe": c.lire(spark, "gold", "dim_employe"),
            "dim_poste": gold.dim_poste(spark.createDataFrame([], TABLES[("silver", "postes")][0])),
            "dim_activite": gold.dim_activite(spark)}
    signaux = spark.createDataFrame([(e["id_evenement"],) for e in lignes if e["signale"]], "id_evenement STRING")
    enrichis = gold.enrichir(activites, dims, signaux).persist()
    try:
        c.ecrire(enrichis, "gold", "fait_activites", reglage)
        if avec_cube:
            cellules, _, _ = gold.masquer(gold.cube_brut(enrichis))
            c.ecrire(gold.cube_final(spark, cellules), "gold", "cube_activite", reglage)
    finally:
        enrichis.unpersist()


def executer(requete: str, parametres=()) -> list[tuple]:
    return c.executer("analytics", requete, parametres)


class TestTempsCube(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session()
        cls.lac = lac_temporaire()
        cls.fichier = cls.lac / "preuves" / "mesures" / "temps_cube.json"
        cls.evenements = {"v1": evenements(), "v2": [e for e in evenements() if departement_de(e) != "Achats"]}
        ecrire_dim(cls.spark, employes())
        for reglage, lignes in cls.evenements.items():
            ecrire_faits(cls.spark, reglage, lignes)
        cls.debut = executer("SELECT now()")[0][0] if AVEC_PG else None

    @classmethod
    def tearDownClass(cls):
        if AVEC_PG:
            executer("DELETE FROM public.cube_activite")
            executer("DELETE FROM public.qualite_jour")
            executer("DELETE FROM public.publications WHERE publiee_le >= %s", (cls.debut,))

    def publier(self, reglage: str) -> None:
        """Comme le travail publication : gold.cube_activite du réglage copiée dans public.cube_activite, en une transaction."""
        lignes = publication.vers_lignes(c.lire(self.spark, "gold", "cube_activite", reglage), "cube_activite")
        version = c.version_actuelle(self.spark, "gold", "cube_activite", reglage)
        publication.basculer([publication.Envoi("cube_activite", lignes, version)], reglage)

    def lancer(self) -> tuple[int, str]:
        """Le travail comme le lance le lanceur ; son journal ne cite ni département ni pseudonyme."""
        with contextlib.redirect_stdout(io.StringIO()) as sortie, contextlib.redirect_stderr(io.StringIO()) as erreurs:
            code = temps_cube.main([])
        texte = sortie.getvalue() + erreurs.getvalue()
        for nom in set(EFFECTIFS) | {"AUTRES", "INCONNU", PSEUDO_INCONNU} | {e["employe_pseudo"] for e in employes()}:
            self.assertNotIn(nom, texte)
        return code, texte

    def test_a_question_posee_aux_faits(self):
        """Sans PostgreSQL aussi : la question recalculée par Spark, face au calcul en Python."""
        for reglage, lignes in self.evenements.items():
            reponse = temps_cube.question_detail(self.spark, reglage)
            obtenues = {ligne["departement"]: ligne["part_signales"] for ligne in reponse}
            attendues = parts_attendues(lignes)
            self.assertEqual(set(obtenues), set(attendues), reglage)
            self.assertEqual(len(attendues), 4 if reglage == "v1" else 3)
            # INCONNU : les faits sans version ont tous le même membre de dim_employe, quel que soit leur nombre de
            # personnes ; sa part n'a donc pas le sens de celle du cube et n'est pas comparée.
            for departement, part in attendues.items():
                if departement != "INCONNU":
                    self.assertAlmostEqual(obtenues[departement], part, places=9, msg=(reglage, departement))
            parts = [ligne["part_signales"] for ligne in reponse]
            self.assertEqual(parts, sorted(parts, reverse=True))  # comme Superset : la plus forte part d'abord

    @unittest.skipUnless(AVEC_PG, PG_ABSENT)
    def test_b_mesure_complete(self):
        self.publier("v1")
        code, texte = self.lancer()
        self.assertEqual(code, 0, texte)
        self.assertIn("Réponses comparables", texte)
        mesures = json.loads(self.fichier.read_text(encoding="utf-8"))
        self.assertEqual(set(mesures), CLES)
        cube, detail = mesures["cube_requete_cube_ms"], mesures["cube_requete_detail_ms"]
        for mesure in (cube, detail):
            self.assertEqual(set(mesure), {"valeur", "decimales"})  # nombre seul : le rapport écrit « ms »
            self.assertGreater(mesure["valeur"], 0)
            self.assertIn(mesure["decimales"], (0, 1, 2))
        self.assertLess(cube["valeur"], detail["valeur"])  # le cube répond plus vite que le recalcul sur les faits
        self.assertEqual((mesures["cube_requete_nb_groupes"], mesures["cube_requete_nb_passages"]), (4, temps_cube.PASSAGES))

    @unittest.skipUnless(AVEC_PG, PG_ABSENT)
    def test_c_meme_reponse_des_deux_cotes(self):
        self.publier("v1")
        with closing(config.pg("analytics")) as connexion:
            cube = {d: (None if p is None else float(p)) for d, p in temps_cube.question_cube(connexion)}
        detail = {ligne["departement"]: ligne["part_signales"] for ligne in temps_cube.question_detail(self.spark, "v1")}
        self.assertEqual(set(cube), set(detail))
        masques = {d for (d,) in executer("SELECT departement FROM public.cube_activite WHERE niveau_agregat = 5 AND masque")}
        self.assertEqual({d for d, p in cube.items() if p is None}, masques)  # masquée : part NULL, groupe gardé
        self.assertLessEqual({"AUTRES", "INCONNU"}, masques)
        visibles = set(cube) - masques
        self.assertIn("Finance", visibles)
        for departement in visibles:
            self.assertAlmostEqual(cube[departement], detail[departement], places=9, msg=departement)

    @unittest.skipUnless(AVEC_PG, PG_ABSENT)
    def test_d_reglage_de_la_derniere_publication(self):
        self.publier("v1")
        self.publier("v2")
        resultat = temps_cube.mesurer()
        self.assertEqual(resultat.reglage, "v2")
        self.assertTrue(resultat.comparable())
        self.assertEqual((resultat.nb_groupes_cube, resultat.nb_groupes_detail), (3, 3))
        self.assertEqual(resultat.nb_faits, sum(e["origine"] == "rejeu" for e in self.evenements["v2"]))
        self.assertEqual((len(resultat.durees_cube), len(resultat.durees_detail)), (temps_cube.PASSAGES,) * 2)

    @unittest.skipUnless(AVEC_PG, PG_ABSENT)
    def test_e_faits_recrits_apres_la_publication(self):
        """Gold a récrit les faits sans republier le cube : durées mesurées, nombres de groupes non comparés."""
        self.publier("v1")
        ecrire_faits(self.spark, "v1", self.evenements["v2"], avec_cube=False)  # les faits v1 perdent les Achats
        try:
            code, texte = self.lancer()
        finally:
            ecrire_faits(self.spark, "v1", self.evenements["v1"], avec_cube=False)
        self.assertEqual(code, 0, texte)
        self.assertIn("non comparables", texte)
        self.assertIn("PostgreSQL : 4 groupes", texte)
        self.assertIn("Spark : 3 groupes", texte)
        self.assertEqual(json.loads(self.fichier.read_text(encoding="utf-8"))["cube_requete_nb_groupes"], 4)

    @unittest.skipUnless(AVEC_PG, PG_ABSENT)
    def test_f_groupes_differents_mesure_refusee(self):
        """Mêmes faits que le cube publié, mais la dimension a fondu les Achats dans les Finances : mesure refusée."""
        self.publier("v1")
        self.fichier.unlink(missing_ok=True)
        fondus = [{**e, "departement": "Finance" if e["departement"] == "Achats" else e["departement"]} for e in employes()]
        ecrire_dim(self.spark, fondus)
        try:
            code, texte = self.lancer()
        finally:
            ecrire_dim(self.spark, employes())
        self.assertEqual(code, 2, texte)
        self.assertIn("4 groupes pour le cube, 3 pour les faits", texte)
        self.assertFalse(self.fichier.exists())

    @unittest.skipUnless(AVEC_PG, PG_ABSENT)
    def test_g_rien_a_mesurer(self):
        self.publier("v1")
        with mock.patch.dict(os.environ, {"VIGIE_LAC": (self.lac / "vide").as_uri()}):
            code, texte = self.lancer()
        self.assertEqual(code, 2)
        self.assertIn("gold.fait_activites absente pour le réglage v1", texte)
        executer("DELETE FROM public.cube_activite")
        code, texte = self.lancer()
        self.assertEqual(code, 2)
        self.assertIn("aucune cellule par département", texte)
        executer("DELETE FROM public.publications WHERE table_publiee = 'cube_activite'")
        code, texte = self.lancer()
        self.assertEqual(code, 2)
        self.assertIn("jamais été publié", texte)


if __name__ == "__main__":
    unittest.main(verbosity=2)
