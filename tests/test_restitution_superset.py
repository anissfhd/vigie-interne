"""Superset : chaque graphique porte sur des colonnes qui existent dans analytics (DDL de infra/postgres/30-analytics.sql),
le paquet d'import est cohérent, aucun rôle ne voit une table qu'il ne doit pas lire, et le compte pilotage (captures du
jeu cert) n'a que le rôle vigie_pilotage."""
import importlib.util
import io
import os
import re
import sys
import unittest
import zipfile
from pathlib import Path
from unittest import mock

import yaml

RACINE = Path(__file__).resolve().parents[1]
SUPERSET = RACINE / "infra" / "superset"
TYPES_DDL = {"text": "TEXT", "date": "DATE", "timestamp": "TIMESTAMP", "timestamptz": "TIMESTAMPTZ", "smallint": "SMALLINT",
             "integer": "INTEGER", "bigint": "BIGINT", "boolean": "BOOLEAN", "double precision": "DOUBLE PRECISION",
             "jsonb": "JSONB"}
MOTS_SQL = {"count", "distinct", "sum", "avg", "nullif", "double", "precision"}


def module(nom: str):
    if str(SUPERSET) not in sys.path:
        sys.path.insert(0, str(SUPERSET))
    spec = importlib.util.spec_from_file_location(nom, SUPERSET / f"{nom}.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


paquet = module("paquet")
controler = module("controler")
comptes = module("comptes")
initialiser = module("initialiser")  # les modules de Superset ne sont importés que dans ses fonctions
MDP_ADMIN = "mdp-admin-des-essais-" + "z" * 24  # fictif, pour les essais seulement


def tables_publiques() -> dict[str, dict[str, str]]:
    """{table: {colonne: type}} des tables public.* du DDL qui fait foi."""
    ddl = (RACINE / "infra" / "postgres" / "30-analytics.sql").read_text(encoding="utf-8")
    tables = {}
    for nom, corps in re.findall(r"CREATE TABLE public\.(\w+) \((.*?)\n\);", ddl, flags=re.S):
        colonnes = {}
        for ligne in corps.splitlines():
            ligne = ligne.split("--")[0].strip()
            m = re.match(r"(\w+)\s+(double precision|timestamptz|timestamp|\w+)", ligne)
            if m and m.group(1).upper() not in ("PRIMARY", "UNIQUE", "CHECK", "FOREIGN", "CONSTRAINT"):
                colonnes[m.group(1)] = TYPES_DDL[m.group(2).lower()]
        tables[nom] = colonnes
    return tables


class TestColonnes(unittest.TestCase):
    def setUp(self):
        self.definition = paquet.charger()
        self.tables = tables_publiques()

    def test_lecture_du_ddl(self):
        self.assertIn("alertes", self.tables)
        self.assertEqual(self.tables["alertes"]["score_max"], "DOUBLE PRECISION")
        self.assertEqual(self.tables["cube_activite"]["masque"], "BOOLEAN")
        self.assertNotIn("PRIMARY", self.tables["alertes_semaine"])

    def test_jeux_identiques_au_ddl(self):
        for j in self.definition["jeux"]:
            self.assertIn(j["table"], self.tables, f"{j['table']} n'est pas une table de public")
            self.assertEqual({c["nom"]: c["type"] for c in j["colonnes"]}, self.tables[j["table"]], j["table"])
            if j.get("date_principale"):
                self.assertIn(j["date_principale"], self.tables[j["table"]])

    def test_mesures_sur_des_colonnes_de_leur_table(self):
        for j in self.definition["jeux"]:
            for m in j.get("mesures", []):
                mots = {mot.lower() for mot in re.findall(r"[A-Za-z_]\w*", m["expression"])} - MOTS_SQL
                self.assertFalse(mots - set(self.tables[j["table"]]), f"{j['table']}.{m['nom']} : {mots}")

    def test_graphiques(self):
        jeux = {j["table"]: j for j in self.definition["jeux"]}
        graphiques = self.definition["graphiques"]
        self.assertEqual(len(graphiques), 10)
        self.assertEqual(len({g["question"] for g in graphiques}), 10)
        for g in graphiques:
            colonnes = set(self.tables[g["table"]])
            mesures = {m["nom"] for m in jeux[g["table"]].get("mesures", [])}
            self.assertFalse(set(paquet.colonnes_citees(g["params"])) - colonnes, g["cle"])
            self.assertFalse(set(paquet.mesures_citees(g["params"])) - mesures, g["cle"])
            for filtre in g["params"].get("adhoc_filters", []):
                self.assertIn(filtre["operator"], ("==", "IN"), g["cle"])

    def test_aucune_table_restreinte(self):
        """gold.detection_personnes (personnes du corrigé) n'est jamais publiée : aucun jeu ne vient d'ailleurs que public."""
        texte = (SUPERSET / "graphiques.yml").read_text(encoding="utf-8")
        self.assertNotIn("detection_personnes", texte)
        for j in self.definition["jeux"]:
            self.assertIn(j["table"], self.tables)
        for f, contenu in paquet.fichiers(self.definition).items():
            if f.startswith("datasets/"):
                self.assertEqual(contenu["schema"], "public")
                self.assertIsNone(contenu["sql"])  # pas de requête libre qui irait lire un autre schéma


class TestPaquet(unittest.TestCase):
    def setUp(self):
        self.definition = paquet.charger()
        self.fichiers = paquet.fichiers(self.definition)

    def test_coherent(self):
        self.assertEqual(paquet.verifier(self.fichiers), [])

    def test_defauts_detectes(self):
        fichiers = paquet.fichiers(self.definition)
        fichiers["charts/c02_alertes_semaine.yaml"]["params"]["groupby"] = ["colonne_absente"]
        fichiers["databases/analytics.yaml"]["sqlalchemy_uri"] = "postgresql+psycopg2://vigie_lecture:secret@postgres/analytics"
        del fichiers["databases/analytics.yaml"]["extra"]
        defauts = "\n".join(paquet.verifier(fichiers))
        self.assertIn("colonne inconnue colonne_absente", defauts)
        self.assertIn("masqué", defauts)
        self.assertIn("extra", defauts)

    def test_base_en_lecture_seule(self):
        b = self.fichiers[paquet.FICHIER_BASE]
        self.assertTrue(b["sqlalchemy_uri"].startswith(f"postgresql+psycopg2://vigie_lecture:{paquet.MASQUE}@postgres:5432/"))
        self.assertFalse(b["expose_in_sqllab"] or b["allow_dml"] or b["allow_ctas"] or b["allow_cvas"])

    def test_un_tableau_de_dix_graphiques(self):
        (tableau,) = [v for k, v in self.fichiers.items() if k.startswith("dashboards/")]
        graphiques = [e for e in tableau["position"].values() if isinstance(e, dict) and e.get("type") == "CHART"]
        self.assertEqual(len(graphiques), 10)
        self.assertEqual(len({e["meta"]["chartId"] for e in graphiques}), 10)
        self.assertEqual({e["meta"]["uuid"] for e in graphiques},
                         {v["uuid"] for k, v in self.fichiers.items() if k.startswith("charts/")})
        for e in tableau["position"].values():
            if isinstance(e, dict) and "parents" in e:
                for parent in e["parents"]:
                    self.assertIn(parent, tableau["position"])

    def test_uuid_stables_et_zip_identique(self):
        self.assertEqual(paquet.ident("chart", "c01_dossiers"), paquet.ident("chart", "c01_dossiers"))
        z = paquet.zip_paquet(self.fichiers)
        self.assertEqual(z, paquet.zip_paquet(paquet.fichiers(paquet.charger())))
        with zipfile.ZipFile(io.BytesIO(z)) as archive:
            noms = archive.namelist()
            self.assertIn(f"{paquet.RACINE}/metadata.yaml", noms)
            self.assertTrue(all(n.startswith(f"{paquet.RACINE}/") for n in noms))
            self.assertEqual(yaml.safe_load(archive.read(f"{paquet.RACINE}/{paquet.FICHIER_BASE}"))["database_name"], "analytics")


class TestRoles(unittest.TestCase):
    def test_pilotage_sans_pseudonymes(self):
        definition = paquet.charger()
        roles = definition["roles"]
        self.assertNotIn("alertes", roles["vigie_pilotage"])
        graphiques = {g["cle"]: g for g in definition["graphiques"]}
        (tableau,) = definition["tableaux"]
        pilotage, examen = tableau["parties"]
        for ligne in pilotage["lignes"]:
            for c in ligne:
                self.assertIn(graphiques[c]["table"], roles["vigie_pilotage"], c)
        for partie in (pilotage, examen):
            for ligne in partie["lignes"]:
                for c in ligne:
                    self.assertIn(graphiques[c]["table"], roles["vigie_analyste"], c)
        self.assertEqual({j["table"] for j in definition["jeux"]}, set(roles["vigie_analyste"]))


class FauxRole:
    def __init__(self, nom: str):
        self.name = nom


class FauxUtilisateur:
    def __init__(self, nom: str, roles: list, mdp: str):
        self.id, self.username, self.roles, self.active, self.mdp = 7, nom, roles, False, mdp


class FauxGestionnaire:
    """Ce que compte_pilotage demande au gestionnaire de sécurité de Superset (Flask-AppBuilder 4) : add_user crée un
    compte actif et rend False en cas d'échec ; update_user rend None, ou False en cas d'échec."""

    def __init__(self, roles=("Admin", "Gamma", "vigie_pilotage", "vigie_analyste"), utilisateur=None,
                 enregistre=True):
        self.roles = {nom: FauxRole(nom) for nom in roles}
        self.utilisateur, self.courriels, self.enregistre = utilisateur, [], enregistre

    def find_role(self, nom):
        return self.roles.get(nom)

    def find_user(self, username):
        return self.utilisateur if self.utilisateur and self.utilisateur.username == username else None

    def add_user(self, username, first_name, last_name, email, role, password=""):
        self.utilisateur = FauxUtilisateur(username, role if isinstance(role, list) else [role], password)
        self.utilisateur.active = True
        self.courriels.append(email)
        return self.utilisateur

    def update_user(self, utilisateur):
        return None if self.enregistre else False

    def reset_password(self, ident, mdp):
        assert ident == self.utilisateur.id
        self.utilisateur.mdp = mdp


class TestComptePilotage(unittest.TestCase):
    def setUp(self):
        environnement = mock.patch.dict(os.environ, {"MDP_SUPERSET_WEB": MDP_ADMIN, "ADMIN_WEB": "admin"})
        environnement.start()
        self.addCleanup(environnement.stop)

    def test_mot_de_passe_derive(self):
        mdp = comptes.mot_de_passe_pilotage(MDP_ADMIN)
        self.assertRegex(mdp, r"^[0-9a-f]{64}$")
        self.assertEqual(mdp, comptes.mot_de_passe_pilotage(MDP_ADMIN), "même .env, même mot de passe")
        self.assertNotEqual(mdp, comptes.mot_de_passe_pilotage(MDP_ADMIN + "x"))
        self.assertNotIn(MDP_ADMIN, mdp)
        for vide in ("", None):
            with self.assertRaises(ValueError):
                comptes.mot_de_passe_pilotage(vide)

    def test_le_role_du_compte_ne_lit_pas_les_alertes(self):
        roles = paquet.charger()["roles"]
        self.assertIn(comptes.ROLE_PILOTAGE, roles)
        self.assertNotIn("alertes", roles[comptes.ROLE_PILOTAGE])

    def test_compte_cree_avec_le_seul_role_pilotage(self):
        sm = FauxGestionnaire()
        with mock.patch("builtins.print"):
            utilisateur = initialiser.compte_pilotage(sm)
        self.assertEqual(utilisateur.username, comptes.COMPTE_PILOTAGE)
        self.assertEqual([r.name for r in utilisateur.roles], ["vigie_pilotage"])
        self.assertEqual(utilisateur.mdp, comptes.mot_de_passe_pilotage(MDP_ADMIN))
        self.assertTrue(sm.courriels[0].endswith("@vigie.invalid"), "aucune vraie adresse")

    def test_compte_existant_remis_a_son_seul_role(self):
        """Un rôle ajouté à la main (Admin) et un ancien mot de passe ne survivent pas au démarrage."""
        ancien = FauxUtilisateur(comptes.COMPTE_PILOTAGE, [FauxRole("Admin"), FauxRole("vigie_analyste")], "ancien")
        sm = FauxGestionnaire(utilisateur=ancien)
        with mock.patch("builtins.print"):
            initialiser.compte_pilotage(sm)
        self.assertEqual([r.name for r in ancien.roles], ["vigie_pilotage"])
        self.assertTrue(ancien.active)
        self.assertEqual(ancien.mdp, comptes.mot_de_passe_pilotage(MDP_ADMIN))

    def test_role_absent(self):
        with self.assertRaisesRegex(RuntimeError, "vigie_pilotage absent"):
            initialiser.compte_pilotage(FauxGestionnaire(roles=("Admin", "Gamma")))

    def test_role_non_enregistre(self):
        """Le rôle n'a pas été écrit dans la base : le démarrage s'arrête, aucune capture ne passera par ce compte."""
        ancien = FauxUtilisateur(comptes.COMPTE_PILOTAGE, [FauxRole("Admin")], "ancien")
        with self.assertRaisesRegex(RuntimeError, "rôle non enregistré"):
            initialiser.compte_pilotage(FauxGestionnaire(utilisateur=ancien, enregistre=False))

    def test_administrateur_du_meme_nom_jamais_retrograde(self):
        """ADMIN_WEB=pilotage : le compte de l'administrateur perdrait son rôle Admin. Superset s'arrête avant."""
        admin = FauxUtilisateur(comptes.COMPTE_PILOTAGE, [FauxRole("Admin")], MDP_ADMIN)
        for nom in ("pilotage", "Pilotage"):
            with mock.patch.dict(os.environ, {"ADMIN_WEB": nom}), self.assertRaisesRegex(RuntimeError, "ADMIN_WEB"):
                initialiser.compte_pilotage(FauxGestionnaire(utilisateur=admin))
        self.assertEqual([r.name for r in admin.roles], ["Admin"])
        self.assertEqual(admin.mdp, MDP_ADMIN)


class TestControle(unittest.TestCase):
    def setUp(self):
        definition = paquet.charger()
        self.jeux = {j["table"]: j for j in definition["jeux"]}
        self.graphiques = {g["cle"]: g for g in definition["graphiques"]}

    def test_requete_sql(self):
        g = self.graphiques["c01_dossiers"]
        texte, valeurs = controler.requete_sql(self.jeux["alertes"], g["params"])
        self.assertEqual(texte, "SELECT COUNT(DISTINCT employe_pseudo) AS nb_dossiers FROM public.alertes "
                                "WHERE gravite = ANY(%s) AND statut = %s")
        self.assertEqual(valeurs, [["elevee", "critique"], "nouvelle"])
        texte, _ = controler.requete_sql(self.jeux["alertes"], self.graphiques["c06_file_examen"]["params"])
        self.assertTrue(texte.startswith("SELECT count(*) FROM public.alertes WHERE statut = ANY(%s)"))

    def test_requete_superset(self):
        contexte = controler.requete_superset(7, self.graphiques["c10_qualite"]["params"])
        requete = contexte["queries"][0]
        self.assertEqual(contexte["datasource"], {"id": 7, "type": "table"})
        self.assertEqual((requete["columns"], requete["metrics"]), (["regle", "source"], ["taux_rejet"]))
        brut = controler.requete_superset(7, self.graphiques["c06_file_examen"]["params"])["queries"][0]
        self.assertNotIn("metrics", brut)  # sans mesure, Superset rend les lignes telles quelles

    def test_comparaison(self):
        params = self.graphiques["c02_alertes_semaine"]["params"]
        sql = [("2010-05-31", "critique", 1), ("2010-05-31", "elevee", 2)]
        api = [{"semaine": 1, "gravite": "critique", "total_alertes": 1}, {"semaine": 1, "gravite": "elevee", "total_alertes": 2}]
        self.assertEqual(controler.comparer("c02", params, api, sql), [])
        api[1]["total_alertes"] = 5
        self.assertEqual(len(controler.comparer("c02", params, api, sql)), 1)
        self.assertEqual(len(controler.comparer("c02", params, api[:1], sql)), 2)


class TestImage(unittest.TestCase):
    def test_dockerfile_et_compose(self):
        dockerfile = (SUPERSET / "Dockerfile").read_text(encoding="utf-8")
        self.assertRegex(dockerfile, r"FROM apache/superset:4\.1\.2@sha256:[0-9a-f]{64}\n")
        self.assertIn("psycopg2-binary==2.9.10", dockerfile)
        copies = set()
        for fichier in re.findall(r"COPY [^\n]*", dockerfile):
            for nom in fichier.split()[2:-1]:
                self.assertTrue((SUPERSET / nom).exists(), nom)
                copies.add(nom)
        # chaque module du dossier importé par initialiser.py doit être dans l'image, à côté de lui
        importes = re.findall(r"^import (\w+)", (SUPERSET / "initialiser.py").read_text(encoding="utf-8"), flags=re.M)
        for nom in importes:
            if (SUPERSET / f"{nom}.py").exists():
                self.assertIn(f"{nom}.py", copies, nom)
        self.assertIn("comptes", importes)
        compose = (RACINE / "compose.yaml").read_text(encoding="utf-8")
        bloc = compose.split("\n  superset:\n")[1].split("\n  prometheus:\n")[0]
        for variable in ("ADMIN_WEB", "MDP_SUPERSET_WEB", "VIGIE_PG_LECTURE_MDP", "SUPERSET_SECRET_KEY"):
            self.assertIn(variable, bloc)


if __name__ == "__main__":
    unittest.main()
