"""outils/captures.py sans navigateur : compte de Superset selon le jeu, et index.json gardé d'un appel à l'autre."""
import itertools
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from outils import captures

comptes = captures.comptes  # infra/superset/comptes.py, le même que dans le conteneur Superset
ENV = {"ADMIN_WEB": "admin", "MDP_SUPERSET_WEB": "mdp-admin-des-essais-" + "z" * 24}  # fictif, pour les essais seulement


class FausseReponse:
    def __init__(self, statut: int, corps: dict):
        self.status, self.ok, self.corps = statut, 200 <= statut < 300, corps

    def json(self):
        return self.corps


class FaussePage:
    """Ce que captures.superset demande à une page de Playwright, face à un faux Superset qui n'accepte que les comptes
    `acceptes` (utilisateur -> mot de passe). Rien n'est affiché : les images sont seulement notées."""

    def __init__(self, acceptes: dict[str, str]):
        self.acceptes, self.saisies, self.remplis, self.visites, self.images = acceptes, {}, [], [], []
        self.request = self  # page.request.get(...)

    def goto(self, url, **_):
        self.visites.append(url)

    def fill(self, champ, valeur):
        self.saisies[champ] = valeur
        self.remplis.append((champ, valeur))

    def press(self, champ, touche):
        pass

    def get(self, url):
        utilisateur = self.saisies.get("input[name=username]")
        if utilisateur not in self.acceptes or self.acceptes[utilisateur] != self.saisies.get("input[name=password]"):
            return FausseReponse(401, {"msg": "Not authorized"})
        return FausseReponse(200, {"result": [{"url": "/superset/dashboard/vigie/", "dashboard_title": "VigieInterne"}]})

    def screenshot(self, path, full_page):
        self.images.append(Path(path).name)


class Compte(unittest.TestCase):
    def setUp(self):
        attente = mock.patch.object(captures, "attendre")  # aucune pause : rien ne se dessine
        attente.start()
        self.addCleanup(attente.stop)
        dossier = tempfile.TemporaryDirectory()
        self.addCleanup(dossier.cleanup)
        self.sortie = Path(dossier.name)
        self.pilotage = comptes.mot_de_passe_pilotage(ENV["MDP_SUPERSET_WEB"])

    def test_cert_par_le_compte_pilotage(self):
        """Les captures du jeu cert partent dans un artefact public : jamais par l'administrateur."""
        utilisateur, mdp = captures.compte_superset(ENV, "cert")
        self.assertEqual(utilisateur, comptes.COMPTE_PILOTAGE)
        self.assertNotEqual(utilisateur, ENV["ADMIN_WEB"])
        self.assertEqual(mdp, self.pilotage)
        self.assertNotEqual(mdp, ENV["MDP_SUPERSET_WEB"])

    def test_essai_par_l_administrateur(self):
        """Jeu fictif : la vue complète, partie « Examen des alertes » comprise."""
        self.assertEqual(captures.compte_superset(ENV, "essai"), ("admin", ENV["MDP_SUPERSET_WEB"]))

    def test_jeu_inconnu_traite_comme_cert(self):
        for jeu in ("", "CERT", "autre"):
            self.assertEqual(captures.compte_superset(ENV, jeu)[0], comptes.COMPTE_PILOTAGE, jeu)

    def test_sans_mot_de_passe_aucune_capture(self):
        with self.assertRaises(ValueError):
            captures.compte_superset({"ADMIN_WEB": "admin"}, "cert")

    def test_capture_cert_connectee_en_pilotage(self):
        page = FaussePage({"admin": ENV["MDP_SUPERSET_WEB"], comptes.COMPTE_PILOTAGE: self.pilotage})
        self.assertEqual(captures.superset(page, ENV, self.sortie, "cert"), ["superset-vigieinterne"])
        self.assertEqual(page.saisies["input[name=username]"], comptes.COMPTE_PILOTAGE)
        self.assertNotIn(ENV["MDP_SUPERSET_WEB"], [v for _, v in page.remplis], "mot de passe de l'administrateur jamais saisi")
        self.assertEqual(page.images, ["superset-vigieinterne.png"])

    def test_compte_pilotage_refuse_aucune_capture(self):
        """Compte pilotage absent ou refusé : aucune image, et jamais un repli sur l'administrateur."""
        page = FaussePage({"admin": ENV["MDP_SUPERSET_WEB"]})
        with self.assertRaisesRegex(RuntimeError, r"refuse le compte pilotage \(HTTP 401\)"):
            captures.superset(page, ENV, self.sortie, "cert")
        self.assertEqual(page.images, [])
        self.assertEqual([v for c, v in page.remplis if c == "input[name=username]"], [comptes.COMPTE_PILOTAGE],
                         "une seule connexion, celle du compte pilotage")
        self.assertNotIn(ENV["MDP_SUPERSET_WEB"], [v for _, v in page.remplis])

    def test_capture_essai_par_l_administrateur(self):
        page = FaussePage({"admin": ENV["MDP_SUPERSET_WEB"]})
        self.assertEqual(captures.superset(page, ENV, self.sortie, "essai"), ["superset-vigieinterne"])
        self.assertEqual(page.saisies["input[name=username]"], "admin")


class Index(unittest.TestCase):
    def setUp(self):
        dossier = tempfile.TemporaryDirectory()
        self.addCleanup(dossier.cleanup)
        self.sortie = Path(dossier.name)

    def relire(self) -> dict:
        return json.loads((self.sortie / "index.json").read_text(encoding="utf-8"))

    def test_trois_appels_de_la_chaine(self):
        """Temps réel (grafana,simples), Airflow, puis restitution (superset,simples) : rien n'est perdu."""
        captures.ecrire_index(self.sortie, {"grafana": {"captures": ["grafana-vigie-sante"]},
                                            "simples": {"captures": ["mlflow-experiences", "spark-flux"]}})
        captures.ecrire_index(self.sortie, {"airflow": {"captures": ["airflow-vigie_quotidien-grid"]}})
        index = captures.ecrire_index(self.sortie, {"superset": {"captures": ["superset-vigieinterne"]},
                                                    "simples": {"captures": ["mlflow-experiences", "prometheus-alertes"]}})
        self.assertEqual(self.relire(), index)
        self.assertEqual(sorted(index), ["airflow", "grafana", "simples", "superset"])
        self.assertEqual(index["grafana"], {"captures": ["grafana-vigie-sante"]})
        self.assertEqual(index["simples"]["captures"], ["mlflow-experiences", "spark-flux", "prometheus-alertes"],
                         "les images du premier appel restent dans le dossier, donc dans l'index")
        self.assertFalse((self.sortie / "index.tmp").exists())

    def test_erreur_de_l_appel_le_plus_recent(self):
        captures.ecrire_index(self.sortie, {"superset": {"erreur": "RuntimeError: arrêté"}})
        self.assertEqual(self.relire()["superset"], {"captures": [], "erreur": "RuntimeError: arrêté"})
        captures.ecrire_index(self.sortie, {"superset": {"captures": ["superset-vigieinterne"]}})
        self.assertEqual(self.relire()["superset"], {"captures": ["superset-vigieinterne"]}, "réussi ensuite : plus d'erreur")
        captures.ecrire_index(self.sortie, {"superset": {"erreur": "TimeoutError: délai"}})
        self.assertEqual(self.relire()["superset"], {"captures": ["superset-vigieinterne"], "erreur": "TimeoutError: délai"})

    def test_index_illisible_repart_de_zero(self):
        for contenu in ("{pas du json", "[1, 2]", '{"grafana": "texte"}'):
            (self.sortie / "index.json").write_text(contenu, encoding="utf-8")
            index = captures.ecrire_index(self.sortie, {"airflow": {"captures": ["airflow-vigie_quotidien-graph"]}})
            self.assertEqual(index, {"airflow": {"captures": ["airflow-vigie_quotidien-graph"]}}, contenu)

    def test_entree_abimee_ignoree(self):
        (self.sortie / "index.json").write_text('{"airflow": {"captures": "airflow-x"}, "grafana": {"captures": [1, "g"]}}',
                                                encoding="utf-8")
        index = captures.ecrire_index(self.sortie, {"airflow": {"captures": ["airflow-y"]}, "grafana": {"captures": []}})
        self.assertEqual(index, {"airflow": {"captures": ["airflow-y"]}, "grafana": {"captures": ["g"]}})

    def image(self, nom: str, contenu: bytes = b"png") -> None:
        (self.sortie / f"{nom}.png").write_bytes(contenu)

    def test_capture_de_la_panne_renommee_dans_l_index(self):
        """La chaîne renomme la page des alertes prise pendant la panne : l'index cite le nouveau nom, jamais un fichier
        disparu ; l'appel suivant peut refaire prometheus-alertes, et les deux restent."""
        self.image("prometheus-alertes", b"pendant la panne")
        captures.ecrire_index(self.sortie, {"simples": {"captures": ["mlflow-experiences", "prometheus-alertes"]}})
        self.assertEqual(captures.main(["--sortie", str(self.sortie), "--renommer", "prometheus-alertes",
                                        "prometheus-alertes-panne"]), 0)
        self.assertEqual(self.relire()["simples"]["captures"], ["mlflow-experiences", "prometheus-alertes-panne"])
        self.assertFalse((self.sortie / "prometheus-alertes.png").exists())
        self.assertEqual((self.sortie / "prometheus-alertes-panne.png").read_bytes(), b"pendant la panne")
        self.image("prometheus-alertes", b"restitution")
        index = captures.ecrire_index(self.sortie, {"simples": {"captures": ["prometheus-alertes"]}})
        self.assertEqual(index["simples"]["captures"],
                         ["mlflow-experiences", "prometheus-alertes-panne", "prometheus-alertes"])
        self.assertEqual(sorted(p.name for p in self.sortie.iterdir()),
                         ["index.json", "prometheus-alertes-panne.png", "prometheus-alertes.png"])

    def test_renommer_sans_index_ou_deux_fois(self):
        self.image("prometheus-alertes")
        self.assertEqual(captures.renommer(self.sortie, "prometheus-alertes", "prometheus-alertes-panne"),
                         {"simples": {"captures": ["prometheus-alertes-panne"]}}, "absente de l'index : ajoutée")
        self.image("prometheus-alertes")
        index = captures.renommer(self.sortie, "prometheus-alertes", "prometheus-alertes-panne")
        self.assertEqual(index, {"simples": {"captures": ["prometheus-alertes-panne"]}}, "jamais deux fois le même nom")
        with self.assertRaises(FileNotFoundError):  # rien à renommer : la chaîne le signale (capture incomplète)
            captures.renommer(self.sortie, "prometheus-alertes", "prometheus-alertes-panne")


if __name__ == "__main__":
    unittest.main()


class FauxContexte:
    """Contexte de Playwright : chaque onglet ouvert est noté ; les adresses `refusees` lèvent l'erreur de Chromium
    (service arrêté) ; la règle de l'alerte n'apparaît qu'après `regle_absente` attentes manquées."""

    def __init__(self, refusees=(), regle_absente=0, image_refusee=None, fenetre=False):
        self.refusees, self.regle_absente, self.image_refusee = tuple(refusees), regle_absente, image_refusee
        self.visites, self.images, self.ouverts, self.fermes, self.attentes, self.clics = [], [], 0, 0, 0, 0
        self.fenetre, self.croix, self.touches = fenetre, 0, []  # fenêtre d'annonce de MLflow ouverte sur la page

    def new_page(self):
        self.ouverts += 1
        return FauxOnglet(self)


class FauxOnglet:
    def __init__(self, contexte):
        self.contexte = contexte
        self.keyboard = mock.Mock(press=contexte.touches.append)

    def goto(self, url, **_):
        self.contexte.visites.append(url)
        if url.startswith(self.contexte.refusees):
            raise RuntimeError(f"page.goto: net::ERR_CONNECTION_REFUSED at {url}")

    def locator(self, selecteur):
        assert "visible=true" in selecteur, selecteur
        if 'role="dialog"' in selecteur:
            return FausseCroix(self.contexte)
        assert "VigieFluxMuet" in selecteur, selecteur
        return FausseRegle(self.contexte)

    def screenshot(self, path, full_page):
        if Path(path).stem == self.contexte.image_refusee:
            raise RuntimeError("Target page, context or browser has been closed")
        Path(path).write_bytes(b"png")
        self.contexte.images.append(Path(path).stem)

    def close(self):
        self.contexte.fermes += 1


class FausseCroix:
    """Bouton de fermeture de la fenêtre d'annonce de MLflow ; absent quand aucune fenêtre n'est ouverte."""

    def __init__(self, contexte):
        self.contexte = contexte

    @property
    def first(self):
        return self

    def count(self):
        return 1 if self.contexte.fenetre else 0

    def click(self, timeout):
        self.contexte.croix += 1
        self.contexte.fenetre = False


class FausseRegle:
    def __init__(self, contexte):
        self.contexte = contexte

    @property
    def first(self):
        return self

    def wait_for(self, timeout):
        self.contexte.attentes += 1
        if self.contexte.attentes <= self.contexte.regle_absente:
            raise TimeoutError("Timeout 30000ms exceeded.\nCall log:\n  - waiting for locator")

    def click(self, timeout):
        self.contexte.clics += 1


class PagesSansConnexion(unittest.TestCase):
    """Pages simples et alerte de la panne : un onglet neuf par chargement, jamais fermé deux fois."""

    def setUp(self):
        for cible, nom in ((captures, "attendre"), (captures.time, "sleep")):
            patron = mock.patch.object(cible, nom)
            patron.start()
            self.addCleanup(patron.stop)
        api = mock.patch.object(captures.requests, "get", side_effect=captures.requests.ConnectionError("refusé"))
        self.api = api.start()
        self.addCleanup(api.stop)
        dossier = tempfile.TemporaryDirectory()
        self.addCleanup(dossier.cleanup)
        self.sortie = Path(dossier.name)

    def page(self, contexte):
        return mock.Mock(context=contexte)

    def test_services_absents_sautes_un_onglet_par_page(self):
        """Groupe demo : MLflow et spark-lots absents. Les pages de Prometheus et de Spark sont prises quand même."""
        contexte = FauxContexte(refusees=("http://127.0.0.1:5000", "http://127.0.0.1:4041"))
        faites = captures.pages_simples(self.page(contexte), self.sortie)
        self.assertEqual(faites, ["prometheus-alertes", "prometheus-cibles", "spark-flux"])
        self.assertEqual((contexte.ouverts, contexte.fermes), (6, 6))
        self.assertEqual(len(contexte.visites), 6)

    def test_capture_en_echec_n_arrete_pas_les_suivantes(self):
        contexte = FauxContexte(image_refusee="prometheus-alertes")
        faites = captures.pages_simples(self.page(contexte), self.sortie)
        self.assertNotIn("prometheus-alertes", faites)
        self.assertEqual(faites[-3:], ["prometheus-cibles", "spark-flux", "spark-lots"])
        self.assertEqual(contexte.fermes, 6)

    def test_alerte_de_la_panne_au_deuxieme_essai(self):
        contexte = FauxContexte(regle_absente=1)
        self.assertEqual(captures.alerte_panne(self.page(contexte), self.sortie), ["prometheus-alertes-panne"])
        self.assertTrue((self.sortie / "prometheus-alertes-panne.png").exists())
        self.assertFalse((self.sortie / "prometheus-alertes.png").exists(), "prometheus-alertes reste à l'étape 9")
        self.assertEqual((contexte.ouverts, contexte.fermes, contexte.clics), (2, 2, 1))
        self.assertEqual(contexte.visites, ["http://127.0.0.1:9090/alerts"] * 2)

    def test_alerte_absente_erreur_apres_trois_essais(self):
        contexte = FauxContexte(regle_absente=99)
        with self.assertRaises(RuntimeError) as erreur:
            captures.alerte_panne(self.page(contexte), self.sortie)
        message = str(erreur.exception)
        self.assertIn("VigieFluxMuet", message)
        self.assertIn("3 essai(s)", message)
        self.assertIn("Timeout 30000ms exceeded.", message)
        self.assertNotIn("Call log", message, "une ligne seulement")
        self.assertEqual((contexte.ouverts, contexte.fermes), (3, 3))
        self.assertEqual(list(self.sortie.iterdir()), [])

    def test_prometheus_arrete(self):
        contexte = FauxContexte(refusees=("http://127.0.0.1:9090",))
        with self.assertRaisesRegex(RuntimeError, "ERR_CONNECTION_REFUSED"):
            captures.alerte_panne(self.page(contexte), self.sortie)
        self.assertEqual(contexte.attentes, 0)

    def test_fenetre_d_annonce_de_mlflow_fermee(self):
        """MLflow 3.1 ouvre une annonce au milieu de la page des modèles : elle est fermée avant la capture. Sans
        fenêtre, Échap seulement ; les pages de Prometheus et de Spark ne sont pas touchées."""
        contexte = FauxContexte(fenetre=True)
        captures.pages_simples(self.page(contexte), self.sortie)
        self.assertEqual(contexte.croix, 1)
        self.assertFalse(contexte.fenetre)
        self.assertEqual(contexte.touches, ["Escape"], "la deuxième page de MLflow n'a plus de fenêtre")

    def test_page_de_l_experience_du_projet(self):
        self.api.side_effect = None
        self.api.return_value = mock.Mock(json=lambda: {"experiment": {"experiment_id": "7", "name": "vigie-menaces"}})
        self.assertEqual(captures.page_experience(), "http://127.0.0.1:5000/#/experiments/7")
        self.assertEqual(self.api.call_args.kwargs["params"], {"experiment_name": "vigie-menaces"})
        contexte = FauxContexte()
        captures.pages_simples(self.page(contexte), self.sortie)
        self.assertEqual(contexte.visites[0], "http://127.0.0.1:5000/#/experiments/7")
        self.assertNotIn("http://127.0.0.1:5000/#/experiments", contexte.visites, "page absente de MLflow 3.1")

    def test_experience_introuvable_racine_de_mlflow(self):
        self.assertEqual(captures.page_experience(), "http://127.0.0.1:5000/#/")
        self.api.side_effect = None
        self.api.return_value = mock.Mock(json=lambda: {"error_code": "RESOURCE_DOES_NOT_EXIST"})
        self.assertEqual(captures.page_experience(), "http://127.0.0.1:5000/#/")

    def test_meme_experience_que_le_modele(self):
        """Le nom vient de vigie.modele.service (qui demande Spark) : il est relu dans le texte du module."""
        texte = (Path(captures.RACINE) / "src" / "vigie" / "modele" / "service.py").read_text(encoding="utf-8")
        self.assertIn(f'EXPERIENCE = "{captures.EXPERIENCE_MLFLOW}"', texte)


class FauxGrafana:
    """Page de Playwright face à un faux Grafana : le formulaire de connexion n'accepte que `mdp` ; tant que la
    connexion n'est pas faite, chaque page montre l'écran de connexion. Les panneaux ne se dessinent que dans les modes
    d'adresse de `dessine_en` (« &kiosk » ou « »)."""

    def __init__(self, mdp, dessine_en=("&kiosk", "")):
        self.mdp, self.saisies, self.connecte, self.visites, self.images = mdp, {}, False, [], []
        self.dessine_en, self.tailles, self.pleines_pages = dessine_en, [], []

    def goto(self, url, **_):
        self.visites.append(url)

    def fill(self, champ, valeur):
        self.saisies[champ] = valeur

    def press(self, champ, touche):
        self.connecte = touche == "Enter" and self.saisies.get("input[name=password]") == self.mdp

    def set_viewport_size(self, taille):
        self.tailles.append(taille)

    def evaluate(self, _script):
        return 1744

    def locator(self, selecteur):
        if "input[name=user]" in selecteur:
            return mock.Mock(count=lambda: 0 if self.connecte else 1)
        mode = "&kiosk" if "&kiosk" in self.visites[-1] else ""
        # comme Playwright : un titre entre guillemets n'est trouvé que s'il est écrit tel quel (accents compris)
        trouve = any(f'text="{titre}"' in selecteur for titre in TITRES_GRAFANA)
        return mock.Mock(count=lambda: 1 if trouve and self.connecte and mode in self.dessine_en else 0)

    def screenshot(self, path, full_page):
        self.images.append(Path(path).name)
        self.pleines_pages.append(full_page)


TITRES_GRAFANA = ("Flux attendus", "Dernière porte qualité")  # un titre accentué, comme dans vigie-sante


def reponse_grafana(url, **_):
    """API de Grafana : la recherche des tableaux, puis la définition du tableau (deux panneaux, bas de grille à 44)."""
    if "/api/search" in url:
        return mock.Mock(json=lambda: [{"uid": "vigie-sante", "url": "/d/vigie-sante/sante"}])
    panneaux = [{"title": TITRES_GRAFANA[0], "gridPos": {"x": 0, "y": 0, "w": 4, "h": 4}},
                {"title": TITRES_GRAFANA[1], "gridPos": {"x": 0, "y": 36, "w": 24, "h": 8}}]
    return mock.Mock(json=lambda: {"dashboard": {"uid": "vigie-sante", "panels": panneaux}})


class Grafana(unittest.TestCase):
    ENV = {"ADMIN_WEB": "admin", "MDP_GRAFANA_WEB": "mdp-grafana-des-essais-" + "g" * 20}  # fictif

    def setUp(self):
        for nom, patron in (("attendre", mock.patch.object(captures, "attendre")),
                            ("sommeil", mock.patch.object(captures.time, "sleep")),
                            ("montre", mock.patch.object(captures.time, "monotonic", side_effect=itertools.count(0, 10))),
                            ("api", mock.patch.object(captures.requests, "get", side_effect=reponse_grafana))):
            setattr(self, nom, patron.start())
            self.addCleanup(patron.stop)
        dossier = tempfile.TemporaryDirectory()
        self.addCleanup(dossier.cleanup)
        self.sortie = Path(dossier.name)

    def test_connexion_par_le_formulaire_avant_les_tableaux(self):
        page = FauxGrafana(self.ENV["MDP_GRAFANA_WEB"])
        self.assertEqual(captures.grafana(page, self.ENV, self.sortie), ["grafana-vigie-sante"])
        self.assertEqual(page.visites[0], "http://127.0.0.1:3000/login")
        self.assertEqual(page.saisies["input[name=user]"], "admin")
        self.assertTrue(page.visites[1].startswith("http://127.0.0.1:3000/d/vigie-sante/sante?orgId=1&kiosk"))
        self.assertEqual(page.images, ["grafana-vigie-sante.png"])

    def test_fenetre_haute_des_le_depart_et_capture_sans_agrandissement(self):
        page = FauxGrafana(self.ENV["MDP_GRAFANA_WEB"])
        captures.grafana(page, self.ENV, self.sortie)
        self.assertEqual(page.tailles[0], {"width": 1600, "height": 44 * 38 + 120})
        self.assertEqual(page.pleines_pages, [False])
        self.assertEqual(len(page.visites), 2, "panneaux dessinés au premier essai : une seule visite du tableau")

    def test_second_essai_sans_le_mode_kiosque(self):
        page = FauxGrafana(self.ENV["MDP_GRAFANA_WEB"], dessine_en=("",))
        self.assertEqual(captures.grafana(page, self.ENV, self.sortie), ["grafana-vigie-sante"])
        self.assertIn("&kiosk", page.visites[1])
        self.assertNotIn("kiosk", page.visites[2])

    def test_panneaux_jamais_dessines_aucune_image(self):
        page = FauxGrafana(self.ENV["MDP_GRAFANA_WEB"], dessine_en=())
        with self.assertRaisesRegex(RuntimeError, "2 panneau\\(x\\) de vigie-sante jamais dessiné"):
            captures.grafana(page, self.ENV, self.sortie)
        self.assertEqual(page.images, [])

    def test_hauteur_bornee(self):
        self.assertEqual(captures.hauteur_tableau({"panels": []}), 1000)
        self.assertEqual(captures.hauteur_tableau({"panels": [{"gridPos": {"y": 500, "h": 8}}]}), captures.HAUTEUR_MAX)

    def test_ecran_de_connexion_jamais_enregistre(self):
        page = FauxGrafana("un autre mot de passe")
        with self.assertRaisesRegex(RuntimeError, "écran de connexion"):
            captures.grafana(page, self.ENV, self.sortie)
        self.assertEqual(page.images, [])
