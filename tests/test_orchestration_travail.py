"""Client vigie.travail contre un vrai lanceur : code de sortie du travail, journal recopié, refus, coupures du réseau."""
import contextlib
import functools
import io
import os
import socket
import threading
import time
import unittest
from unittest import mock

from vigie import travail

import orchestration_lanceur_essai as essai
from orchestration_lanceur_essai import JETON, LanceurEssai


def port_ferme() -> int:
    """Un port où personne n'écoute."""
    with socket.socket() as prise:
        prise.bind(("127.0.0.1", 0))
        return prise.getsockname()[1]


class Codes(unittest.TestCase):
    def test_code_sortie(self):
        cas = {0: 0, 2: 2, 99: 99, 7: 7, -15: 143, -9: 137, 300: 2, None: 2}
        for code, attendu in cas.items():
            self.assertEqual(travail.code_sortie({"code_retour": code}), attendu, code)

    def test_parametres_du_travail(self):
        self.assertEqual(travail.parametres_du_travail(["--reglage", "v1", "--depuis=kafka", "derogation=a=b c"]),
                         {"reglage": "v1", "depuis": "kafka", "derogation": "a=b c"})
        self.assertEqual(travail.parametres_du_travail(["--texte", "--code=7"]), {"texte": "--code=7"})
        for faux in (["--reglage"], ["v1"], ["--reglage", "v1", "--reglage", "v2"], ["--Reglage=v1"], ["-r", "v1"]):
            with self.assertRaises(ValueError, msg=faux):
                travail.parametres_du_travail(faux)

    def test_resume_lisible(self):
        texte = travail.resume({"travail": "porte", "id": "0123456789ab", "etat": "echoue", "code_retour": 2,
                                "duree_s": 12.34, "cause": None})
        self.assertEqual(texte, "travail porte (0123456789ab) : en échec, code 2, 12,3 s")

    def test_cle_manuelle_unique(self):
        cles = {travail.cle_manuelle("silver") for _ in range(20)}
        self.assertEqual(len(cles), 20)
        self.assertTrue(all(c.startswith("manuel|silver|") for c in cles))

    def suivre_avec(self, etats: list[dict], marge_s: float) -> dict:
        """Suivi contre un faux lanceur qui rend ces états l'un après l'autre (le dernier ensuite) et un journal vide."""
        client = travail.Client("http://127.0.0.1:9", "j" * 40, pause=0.01, dire=lambda _: None)
        suite = iter(etats)
        dernier = {}

        def etat(_ident):
            dernier.update(next(suite, dernier))
            return dict(dernier)

        with mock.patch.object(client, "etat", etat), mock.patch.object(client, "morceau", return_value=(b"", 0, 0)):
            return client.suivre("0123456789ab", ecrire=lambda _: None, marge_s=marge_s)

    def test_suivi_borne_par_la_duree_maximale(self):
        """Un travail encore « en_cours » bien après sa durée maximale : lanceur bloqué, le suivi s'arrête."""
        bloque = {"id": "0123456789ab", "travail": "bronze", "etat": "en_cours", "limite_min": 0.001}
        debut = time.monotonic()
        with self.assertRaisesRegex(travail.Injoignable, r"bronze \(0123456789ab\) toujours en cours"):
            self.suivre_avec([bloque], marge_s=0.1)
        self.assertLess(time.monotonic() - debut, 10)

    def test_suivi_sans_duree_connue_attend_la_fin(self):
        etats = [{"id": "0123456789ab", "travail": "bronze", "etat": "en_cours"}] * 5
        etats.append({"id": "0123456789ab", "travail": "bronze", "etat": "reussi", "code_retour": 0})
        self.assertEqual(self.suivre_avec(etats, marge_s=0)["etat"], "reussi")


@unittest.skipUnless(essai.python_ok(), "Python introuvable pour lancer les faux travaux")
class Client(unittest.TestCase):
    def setUp(self):
        self.essai = LanceurEssai()
        self.addCleanup(self.essai.fermer)
        self.client = travail.Client(self.essai.url, JETON, pause=0.05, tolerance=5, dire=lambda _: None)
        environnement = mock.patch.dict(os.environ, {"URL_LANCEUR": self.essai.url, "JETON_LANCEUR": JETON})
        environnement.start()
        self.addCleanup(environnement.stop)
        rapide = mock.patch.object(travail, "Client", functools.partial(travail.Client, pause=0.05, tolerance=2))
        rapide.start()
        self.addCleanup(rapide.stop)

    def commande(self, *argv):
        """Lance `python -m vigie.travail argv` dans ce processus ; rend (code, sortie, erreurs)."""
        sortie, erreurs = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(sortie), contextlib.redirect_stderr(erreurs):
            code = travail.main(list(argv))
        return code, sortie.getvalue(), erreurs.getvalue()

    def test_code_du_travail_rendu(self):
        for valeur in ("0", "2", "7", "99"):
            code, sortie, erreurs = self.commande("bronze", "--code", valeur)
            self.assertEqual(code, int(valeur), erreurs)
            self.assertIn(f"faux travail : fin, code {valeur}", sortie, "journal recopié")
            self.assertIn("accepté par le lanceur", sortie.splitlines()[0])
            self.assertRegex(sortie.splitlines()[-1], rf"^== travail bronze \(\w+\) : .*code {valeur}", "résumé en dernier")
            self.assertEqual(erreurs, "", "la sortie d'erreur ne sert qu'aux erreurs")

    def test_formes_des_parametres(self):
        for argv in (["porte", "--reglage", "v2"], ["porte", "--reglage=v2"], ["porte", "reglage=v2"]):
            code, sortie, erreurs = self.commande(*argv)
            self.assertEqual(code, 0, erreurs)
            self.assertIn("réglage v2", sortie)
        code, sortie, _ = self.commande("porte", "--derogation", "écart connu, voir ticket 12")
        self.assertEqual(code, 0)
        self.assertIn("dérogation reçue : écart connu, voir ticket 12", sortie)

    def test_refus_rend_2_avec_un_message_clair(self):
        cas = [(["inconnu"], "travail inconnu"), (["bronze", "--code", "3"], "valeur refusée"),
               (["bronze", "--pirate", "1"], "paramètre non permis")]
        for argv, message in cas:
            code, _, erreurs = self.commande(*argv)
            self.assertEqual(code, 2, argv)
            self.assertIn("ERREUR : demande refusée", erreurs)
            self.assertIn(message, erreurs)
        with mock.patch.dict(os.environ, {"JETON_LANCEUR": "faux-jeton-" + "y" * 32}):
            code, _, erreurs = self.commande("bronze")
        self.assertEqual(code, 2)
        self.assertIn("jeton refusé", erreurs)
        with mock.patch.dict(os.environ, {"JETON_LANCEUR": ""}):
            self.assertEqual(self.commande("bronze")[0], 2)
        self.assertEqual(self.essai.lanceur.liste(), [], "aucun travail lancé")

    def test_arguments_incompris(self):
        for argv in (["bronze", "--code"], ["bronze", "valeur_seule"]):
            with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as fin:
                travail.main(argv)
            self.assertEqual(fin.exception.code, 2)

    def test_lanceur_injoignable(self):
        with mock.patch.dict(os.environ, {"URL_LANCEUR": f"http://127.0.0.1:{port_ferme()}"}):
            code, _, erreurs = self.commande("bronze")
        self.assertEqual(code, 2)
        self.assertIn("lanceur injoignable", erreurs)

    def test_liste_catalogue_suivre_annuler(self):
        fini = self.essai.attendre_fin(self.client.soumettre("bronze", {"code": "7"}).travail["id"])
        code, sortie, _ = self.commande("--liste")
        self.assertEqual(code, 0)
        self.assertIn(fini["id"], sortie)
        self.assertIn("--code=7", sortie)
        code, sortie, _ = self.commande("--catalogue")
        self.assertEqual(code, 0)
        self.assertIn("bronze", sortie)
        code, sortie, _ = self.commande("--suivre", fini["id"])
        self.assertEqual(code, 7, "suivre un travail fini rend son code")
        self.assertIn("faux travail : fin, code 7", sortie)
        en_cours = self.client.soumettre("bronze", {"attendre": "jamais"}).travail
        code, sortie, _ = self.commande("--annuler", en_cours["id"])
        self.assertEqual(code, 0)
        self.assertIn("arrêt demandé", sortie)
        self.assertEqual(self.essai.attendre_fin(en_cours["id"])["etat"], "annule")
        code, _, erreurs = self.commande("--suivre", "ffffffffffff")
        self.assertEqual(code, 2)
        self.assertIn("identifiant inconnu", erreurs)

    def test_reponse_perdue_ne_lance_qu_une_fois(self):
        """Le lanceur a lancé le travail, mais la réponse se perd : le client redemande avec la même clé."""
        vrai = travail.OUVREUR.open
        coupures = []

        def ouvrir(requete, *args, **kwargs):
            reponse = vrai(requete, *args, **kwargs)
            if requete.get_method() == "POST" and not coupures:
                coupures.append(requete.full_url)
                reponse.close()
                raise ConnectionResetError("connexion coupée pendant la réponse")
            return reponse

        with mock.patch.object(travail.OUVREUR, "open", ouvrir):
            demande = self.client.soumettre("bronze", {"code": "0"}, cle="essai|coupure")
            final = self.client.suivre(demande.travail["id"], ecrire=lambda _: None)
        self.assertEqual(len(coupures), 1)
        self.assertFalse(demande.nouveau, "la seconde demande retrouve le travail déjà lancé")
        self.assertEqual(final["etat"], "reussi")
        self.assertEqual(len(self.essai.lanceur.liste()), 1, "un seul travail lancé")

    def test_lanceur_occupe_puis_libre(self):
        premier = self.client.soumettre("bronze", {"attendre": "libre"}).travail
        with self.assertRaises(travail.Injoignable):
            self.client.soumettre("silver", attente_place=0)
        threading.Timer(0.5, self.essai.signaler, args=("libre",)).start()
        self.client.pause_place = 0.1
        second = self.client.soumettre("silver", attente_place=30)
        self.assertTrue(second.nouveau)
        self.assertEqual(self.essai.attendre_fin(premier["id"])["etat"], "reussi")
        self.assertEqual(self.essai.attendre_fin(second.travail["id"])["etat"], "reussi")

    def test_suivi_recopie_tout_le_journal(self):
        lignes = []
        demande = self.client.soumettre("porte", {"derogation": "écart connu, voir ticket 12", "dormir": "0.3"})
        final = self.client.suivre(demande.travail["id"], ecrire=lignes.append)
        self.assertEqual(final["etat"], "reussi")
        attendu = self.essai.lanceur.journal(final["id"], derniers=1000)[0].decode().splitlines()
        self.assertEqual(lignes, attendu, "chaque ligne une fois, dans l'ordre, accents compris")


if __name__ == "__main__":
    unittest.main()
