"""outils/captures.py sans navigateur : compte de Superset selon le jeu, et index.json gardé d'un appel à l'autre."""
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
