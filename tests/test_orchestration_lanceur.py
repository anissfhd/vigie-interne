"""Lanceur de travaux : jeton, liste fermée, un travail à la fois, durée maximale, historique après redémarrage, codes.

Un vrai serveur tourne dans un fil ; les travaux sont de vrais processus Python (tests/orchestration_faux_travail.py).
"""
import contextlib
import io
import json
import os
import re
import unittest
from pathlib import Path
from unittest import mock

from vigie import lanceur

import orchestration_lanceur_essai as essai
from orchestration_lanceur_essai import JETON, LanceurEssai


@unittest.skipUnless(essai.python_ok(), "Python introuvable pour lancer les faux travaux")
class Lanceur(unittest.TestCase):
    def setUp(self):
        self.essai = LanceurEssai()
        self.addCleanup(self.essai.fermer)

    def lancer(self, travail="bronze", parametres=None, cle=None, forcer=False, attendus=(201,)):
        code, corps = self.essai.json("POST", "/travaux", {"travail": travail, "parametres": parametres or {},
                                                           "cle": cle, "forcer": forcer})
        self.assertIn(code, attendus, corps)
        return corps

    def finir(self, travail="bronze", parametres=None, **reste):
        return self.essai.attendre_fin(self.lancer(travail, parametres, **reste)["id"])

    def journal(self, ident, requete="derniers=200"):
        code, entetes, octets = self.essai.appeler("GET", f"/travaux/{ident}/journal?{requete}")
        self.assertEqual(code, 200)
        return octets.decode("utf-8"), entetes

    # --- Jeton

    def test_sante_et_metriques_sans_jeton(self):
        code, corps = self.essai.json("GET", "/sante", jeton=None)
        self.assertEqual((code, corps), (200, {"etat": "ok", "travail_en_cours": None}))
        code, entetes, octets = self.essai.appeler("GET", "/metrics", jeton=None)
        self.assertEqual(code, 200)
        self.assertIn("vigie_lanceur_occupe 0", octets.decode())

    def test_refus_sans_jeton_ou_avec_un_faux(self):
        demande = {"travail": "bronze", "parametres": {}}
        for jeton in (None, "faux", JETON + "x", JETON[:-1], ""):
            code, entetes, octets = self.essai.appeler("POST", "/travaux", demande, jeton=jeton)
            self.assertEqual(code, 401, jeton)
            self.assertEqual(entetes.get("WWW-Authenticate"), "Bearer")
            self.assertIn("jeton", json.loads(octets)["erreur"])
        for chemin in ("/travaux", "/catalogue", "/travaux/0123456789ab", "/travaux/0123456789ab/journal"):
            self.assertEqual(self.essai.appeler("GET", chemin, jeton=None)[0], 401, chemin)
        self.assertEqual(self.essai.appeler("DELETE", "/travaux/0123456789ab", jeton=None)[0], 401)
        self.assertEqual(self.essai.lanceur.liste(), [], "aucun travail lancé sans jeton")

    def test_jeton_trop_court_refuse_au_demarrage(self):
        with self.assertRaises(ValueError):
            lanceur.creer_serveur(self.essai.lanceur, "court", 0, "127.0.0.1")
        with mock.patch.dict(os.environ, {"JETON_LANCEUR": "court"}), \
                contextlib.redirect_stderr(io.StringIO()) as erreurs:
            self.assertEqual(lanceur.main(["0", "--dossier", str(self.essai.dossier / "autre")]), 2)
        self.assertIn("JETON_LANCEUR absent ou trop court", erreurs.getvalue())

    # --- Liste fermée

    def test_travail_inconnu_refuse(self):
        for nom in ("inconnu", "../bronze", "bronze; ls", None, 3):
            code, corps = self.essai.json("POST", "/travaux", {"travail": nom})
            self.assertEqual(code, 404, nom)
            self.assertIn("bronze", corps["travaux"])

    def test_parametres_refuses(self):
        refus = [
            {"inconnu": "1"},                       # paramètre absent du catalogue
            {"code": "3"},                          # valeur hors de l'expression
            {"code": "0 "},                         # l'expression doit couvrir toute la valeur
            {"code": 0},                            # nombre au lieu d'une chaîne
            {"texte": "ligne\nsuivante"},           # caractère de contrôle
            {"texte": "a\x00b"},
            {"texte": 'guillemet "'},
            {"code": "0", "texte": "x" * 201},
        ]
        for parametres in refus:
            code, corps = self.essai.json("POST", "/travaux", {"travail": "bronze", "parametres": parametres})
            self.assertEqual(code, 400, parametres)
            self.assertTrue(corps["erreur"], parametres)
        for corps_brut in (b"{pas du json", b"[1, 2]", "é".encode("latin-1")):
            self.assertEqual(self.essai.appeler("POST", "/travaux", brut=corps_brut)[0], 400, corps_brut)
        code, corps = self.essai.json("POST", "/travaux", {"travail": "bronze", "parametres": ["code", "0"]})
        self.assertEqual(code, 400)
        code, corps = self.essai.json("POST", "/travaux", {"travail": "bronze", "cle": "espace interdite"})
        self.assertEqual(code, 400)
        code, _, _ = self.essai.appeler("POST", "/travaux", brut=b"x" * (lanceur.CORPS_MAX + 1))
        self.assertEqual(code, 413)
        self.assertEqual(self.essai.lanceur.liste(), [], "aucun travail lancé après un refus")

    def test_jamais_de_shell(self):
        """Les caractères du shell arrivent tels quels au travail : rien n'est interprété."""
        texte = "$(echo pirate) ; echo `id` && exit 7 | %PATH% > fichier"
        travail = self.finir("bronze", {"texte": texte})
        self.assertEqual((travail["etat"], travail["code_retour"]), ("reussi", 0))
        self.assertIn(f"texte reçu : {texte}", self.journal(travail["id"])[0])
        self.assertFalse((Path.cwd() / "fichier").exists())

    def test_valeur_qui_commence_par_un_tiret(self):
        travail = self.finir("bronze", {"texte": "--code=7"})
        self.assertEqual(travail["code_retour"], 0, "la valeur reste la valeur de --texte")
        self.assertIn("--texte=--code=7", travail["commande"])

    # --- Codes de sortie

    def test_codes_de_sortie(self):
        attendus = {"0": ("reussi", 0), "2": ("echoue", 2), "99": ("rien_de_nouveau", 99), "7": ("echoue", 7)}
        for valeur, (etat, code) in attendus.items():
            travail = self.finir("bronze", {"code": valeur})
            self.assertEqual((travail["etat"], travail["code_retour"]), (etat, code), valeur)
            self.assertIsNotNone(travail["duree_s"])
            texte = self.journal(travail["id"])[0]
            self.assertIn(f"faux travail : fin, code {code}", texte)
            self.assertRegex(texte, rf"\[lanceur\] .* fin du travail bronze : code {code}, état {etat}")

    def test_module_absent(self):
        travail = self.finir("effacement")
        self.assertEqual((travail["etat"], travail["code_retour"]), ("echoue", 1))
        self.assertIn("No module named", self.journal(travail["id"])[0])

    def test_journal_lisible_et_sans_jeton(self):
        travail = self.finir("porte", {"derogation": "écart connu, voir ticket 12", "reglage": "v2"})
        texte, entetes = self.journal(travail["id"])
        self.assertIn("dérogation reçue : écart connu, voir ticket 12", texte)
        self.assertIn("réglage v2", texte)
        self.assertIn("jeton visible : non", texte, "le travail ne reçoit jamais le jeton")
        self.assertNotIn(JETON, texte)
        self.assertEqual(travail["commande"],
                         "python -m orchestration_faux_travail '--derogation=écart connu, voir ticket 12' --reglage=v2")
        # fin du journal : les deux dernières lignes seulement
        fin, _ = self.journal(travail["id"], "derniers=2")
        self.assertEqual(len(fin.splitlines()), 2)
        self.assertTrue(fin.splitlines()[-1].startswith("[lanceur]"))
        # suite du journal à partir d'un octet : de quoi le recopier au fil de l'eau
        tout, entetes = self.journal(travail["id"], "depuis=0")
        taille = int(entetes["X-Taille"])
        self.assertEqual((int(entetes["X-Position"]), len(tout.encode())), (taille, taille))
        reste, entetes = self.journal(travail["id"], f"depuis={taille}")
        self.assertEqual((reste, int(entetes["X-Position"])), ("", taille))
        self.assertEqual(self.essai.appeler("GET", f"/travaux/{travail['id']}/journal?depuis=abc")[0], 400)

    # --- Un seul travail à la fois

    def test_un_seul_travail_a_la_fois(self):
        premier = self.lancer("bronze", {"attendre": "un"})
        code, corps = self.essai.json("POST", "/travaux", {"travail": "silver", "parametres": {}})
        self.assertEqual(code, 409)
        self.assertEqual(corps["travail_en_cours"]["id"], premier["id"])
        self.assertEqual(self.essai.json("GET", "/sante", jeton=None)[1]["travail_en_cours"]["id"], premier["id"])
        _, _, octets = self.essai.appeler("GET", "/metrics", jeton=None)
        self.assertIn("vigie_lanceur_occupe 1", octets.decode())
        self.essai.signaler("un")
        self.assertEqual(self.essai.attendre_fin(premier["id"])["etat"], "reussi")
        self.assertEqual(self.finir("silver")["etat"], "reussi")
        self.assertEqual(len(self.essai.lanceur.liste()), 2)

    def test_meme_cle_ne_lance_pas_deux_fois(self):
        cle = "vigie_quotidien|bronze|manual__2026-12-20T10:00:00_00:00"
        premier = self.lancer("bronze", {"attendre": "deux"}, cle=cle)
        code, deja = self.essai.json("POST", "/travaux", {"travail": "bronze", "parametres": {"attendre": "deux"},
                                                          "cle": cle})
        self.assertEqual((code, deja["id"]), (200, premier["id"]), "même demande en cours : le même travail")
        self.essai.signaler("deux")
        self.essai.attendre_fin(premier["id"])
        code, deja = self.essai.json("POST", "/travaux", {"travail": "bronze", "parametres": {"attendre": "deux"},
                                                          "cle": cle})
        self.assertEqual((code, deja["id"], deja["etat"]), (200, premier["id"], "reussi"), "déjà réussi : pas relancé")
        force = self.lancer("bronze", {"attendre": "deux"}, cle=cle, forcer=True)
        self.assertNotEqual(force["id"], premier["id"])
        self.essai.attendre_fin(force["id"])
        # après un échec, la même clé relance : c'est ainsi qu'Airflow reprend une tâche
        echec = self.finir("bronze", {"code": "7"}, cle="cle-echec")
        reprise = self.lancer("bronze", {"code": "7"}, cle="cle-echec")
        self.assertNotEqual(reprise["id"], echec["id"])
        self.essai.attendre_fin(reprise["id"])
        # même clé mais autres paramètres : autre demande
        autre = self.lancer("bronze", {"code": "0"}, cle=cle)
        self.assertNotEqual(autre["id"], premier["id"])
        self.essai.attendre_fin(autre["id"])

    # --- Durée maximale, arrêt

    def test_duree_maximale(self):
        travail = self.finir("gold", {"dormir": "30"})  # limite du catalogue d'essai : 0,02 min
        self.assertEqual(travail["etat"], "expire")
        self.assertIn("durée maximale dépassée", travail["cause"])
        self.assertLess(travail["duree_s"], 20)
        self.assertIn("état expire", self.journal(travail["id"])[0])
        self.assertEqual(self.finir("bronze")["etat"], "reussi", "le lanceur est libre ensuite")

    def test_annulation(self):
        travail = self.lancer("bronze", {"attendre": "jamais"})
        code, corps = self.essai.json("DELETE", f"/travaux/{travail['id']}")
        self.assertEqual((code, corps["etat"]), (202, "en_cours"))
        fini = self.essai.attendre_fin(travail["id"])
        self.assertEqual(fini["etat"], "annule")
        self.assertEqual(self.essai.json("DELETE", f"/travaux/{travail['id']}")[0], 200, "déjà fini : rien à faire")
        self.assertEqual(self.essai.json("DELETE", "/travaux/ffffffffffff")[0], 404)

    # --- Disque plein, lancement impossible

    def test_fin_du_journal_non_ecrite(self):
        """Disque plein à la fin du travail : il quitte quand même « en_cours », et le lanceur reste libre."""
        vrai = self.essai.lanceur._noter

        def noter(ident, texte):
            if texte.startswith("fin du travail"):
                raise OSError(28, "No space left on device")
            vrai(ident, texte)

        with mock.patch.object(self.essai.lanceur, "_noter", noter):
            travail = self.finir("bronze", {"code": "2"})
        self.assertEqual((travail["etat"], travail["code_retour"]), ("echoue", 2))
        self.assertIsNone(self.essai.lanceur.actif)
        self.assertTrue(any("fin du journal" in m and "non écrite" in m for m in self.essai.messages), self.essai.messages)
        relu = json.loads((self.essai.dossier / "etat" / f"{travail['id']}.json").read_text(encoding="utf-8"))
        self.assertEqual(relu["etat"], "echoue", "état final écrit malgré le journal incomplet")
        self.assertEqual(self.finir("silver")["etat"], "reussi", "le travail suivant est accepté")

    def test_etat_final_non_ecrit(self):
        """L'état final reste en mémoire ; après un redémarrage, le travail est noté « interrompu »."""
        vrai = self.essai.lanceur._ecrire

        def ecrire(travail):
            if travail["etat"] != "en_cours":
                raise OSError(28, "No space left on device")
            vrai(travail)

        with mock.patch.object(self.essai.lanceur, "_ecrire", ecrire):
            travail = self.finir("bronze")
        self.assertEqual(travail["etat"], "reussi")
        self.assertIsNone(self.essai.lanceur.actif)
        self.assertTrue(any("état final" in m and "non écrit" in m for m in self.essai.messages), self.essai.messages)
        self.assertEqual(self.finir("silver")["etat"], "reussi")
        relu = lanceur.Lanceur(essai.catalogue(), self.essai.dossier / "etat", dire=lambda _: None)
        self.assertEqual(relu.etat(travail["id"])["etat"], "interrompu")

    def test_etat_initial_non_ecrit(self):
        """Disque plein au lancement : le travail tourne déjà, son suivi commence quand même."""
        vrai = self.essai.lanceur._ecrire

        def ecrire(travail):
            if travail["etat"] == "en_cours":
                raise OSError(28, "No space left on device")
            vrai(travail)

        with mock.patch.object(self.essai.lanceur, "_ecrire", ecrire):
            travail = self.finir("bronze", {"code": "99"})
        self.assertEqual(travail["etat"], "rien_de_nouveau")
        self.assertIsNone(self.essai.lanceur.actif)

    def test_elagage_meme_si_la_fin_du_journal_echoue(self):
        """Disque plein : l'élagage libère quand même de la place (historique de un travail)."""
        petit = LanceurEssai(garder=1)
        self.addCleanup(petit.fermer)
        _, premier = petit.json("POST", "/travaux", {"travail": "bronze", "parametres": {}})
        petit.attendre_fin(premier["id"])
        vrai = petit.lanceur._noter

        def noter(ident, texte):
            if texte.startswith("fin du travail"):
                raise OSError(28, "No space left on device")
            vrai(ident, texte)

        with mock.patch.object(petit.lanceur, "_noter", noter):
            _, second = petit.json("POST", "/travaux", {"travail": "silver", "parametres": {}})
            self.assertEqual(petit.attendre_fin(second["id"])["etat"], "reussi")
        self.assertEqual(petit.json("GET", f"/travaux/{premier['id']}")[0], 404, "le plus ancien est élagué")
        self.assertEqual(sorted(p.name for p in (petit.dossier / "etat").iterdir()),
                         sorted(f"{second['id']}{extension}" for extension in (".json", ".log")))

    def test_redemarrage_sur_un_disque_plein(self):
        """Le lanceur redémarre même si l'état « interrompu » ne peut pas être écrit ; il le corrige en mémoire."""
        en_cours = self.lancer("bronze", {"attendre": "quatre"})
        messages = []
        with mock.patch.object(lanceur.Lanceur, "_ecrire", side_effect=OSError(28, "No space left on device")):
            relu = lanceur.Lanceur(essai.catalogue(), self.essai.dossier / "etat", dire=messages.append)
        self.assertEqual(relu.etat(en_cours["id"])["etat"], "interrompu")
        self.assertIsNone(relu.actif)
        self.assertTrue(any("non écrit sur le disque" in m for m in messages), messages)
        self.essai.signaler("quatre")
        self.assertEqual(self.essai.attendre_fin(en_cours["id"])["etat"], "reussi")

    def test_lancement_impossible_sans_journal_orphelin(self):
        dossier = self.essai.dossier / "casse"
        casse = lanceur.Lanceur(essai.catalogue(), dossier, commande=[str(dossier / "python-absent")],
                                dire=lambda _: None)
        with self.assertRaises(lanceur.Refus) as refus:
            casse.soumettre("bronze", {"code": "0"})
        self.assertEqual(refus.exception.code, 500)
        self.assertIn("lancement impossible", refus.exception.corps["erreur"])
        self.assertEqual(sorted(p.name for p in dossier.iterdir()), [], "ni état ni journal laissé dans le dossier")
        self.assertIsNone(casse.actif)
        self.assertEqual(casse.liste(), [])

    def test_arret_du_lanceur_interrompt_le_travail(self):
        travail = self.lancer("bronze", {"attendre": "jamais"})
        self.essai.lanceur.arreter()
        fini = self.essai.lanceur.etat(travail["id"])
        self.assertEqual(fini["etat"], "interrompu")
        self.assertEqual(self.essai.json("POST", "/travaux", {"travail": "bronze"})[0], 503)

    # --- Historique

    def test_redemarrage_garde_l_historique(self):
        fini = self.finir("bronze", {"code": "2"})
        en_cours = self.lancer("bronze", {"attendre": "trois"})
        # le conteneur redémarre : un nouveau lanceur relit le même dossier pendant que l'ancien travail tourne
        relu = lanceur.Lanceur(essai.catalogue(), self.essai.dossier / "etat", dire=lambda _: None)
        anciens = {t["id"]: t for t in relu.liste()}
        self.assertEqual((anciens[fini["id"]]["etat"], anciens[fini["id"]]["code_retour"]), ("echoue", 2))
        self.assertEqual(anciens[en_cours["id"]]["etat"], "interrompu")
        self.assertIn("redémarré", anciens[en_cours["id"]]["cause"])
        self.assertIsNone(relu.actif)
        octets, _, _ = relu.journal(en_cours["id"])
        self.assertIn("interrompu : redémarrage du lanceur", octets.decode())
        self.assertIn("faux travail : fin, code 2", relu.journal(fini["id"])[0].decode())
        self.essai.signaler("trois")
        self.essai.attendre_fin(en_cours["id"])

    def test_etat_illisible_ignore(self):
        (self.essai.dossier / "etat" / "abimé.json").write_text("{pas du json", encoding="utf-8")
        messages = []
        relu = lanceur.Lanceur(essai.catalogue(), self.essai.dossier / "etat", dire=messages.append)
        self.assertEqual(relu.liste(), [])
        self.assertEqual(messages, ["lanceur : état illisible ignoré : abimé.json"])

    def test_liste_etat_et_elagage(self):
        petit = LanceurEssai(garder=3)
        self.addCleanup(petit.fermer)
        idents = []
        for code in ("0", "2", "0", "99", "0"):
            _, travail = petit.json("POST", "/travaux", {"travail": "bronze", "parametres": {"code": code}})
            idents.append(petit.attendre_fin(travail["id"])["id"])
        code, corps = petit.json("GET", "/travaux?derniers=10")
        self.assertEqual([t["id"] for t in corps["travaux"]], idents[::-1][:3], "les plus récents d'abord")
        self.assertEqual(len(list((petit.dossier / "etat").glob("*.json"))), 3)
        self.assertEqual(len(list((petit.dossier / "etat").glob("*.log"))), 3)
        self.assertEqual(petit.json("GET", f"/travaux/{idents[0]}")[0], 404, "élagué")
        self.assertEqual(petit.json("GET", f"/travaux/{idents[-1]}")[1]["code_retour"], 0)
        self.assertEqual(petit.json("GET", "/travaux/pas-un-id")[0], 404)
        self.assertEqual(petit.json("GET", "/travaux?derniers=x")[0], 400)

    def test_metriques_apres_travaux(self):
        self.finir("bronze")
        self.finir("bronze", {"code": "2"})
        _, _, octets = self.essai.appeler("GET", "/metrics", jeton=None)
        texte = octets.decode()
        self.assertIn('vigie_lanceur_travaux_total{travail="bronze",etat="reussi"} 1', texte)
        self.assertIn('vigie_lanceur_travaux_total{travail="bronze",etat="echoue"} 1', texte)
        self.assertRegex(texte, r'vigie_lanceur_duree_secondes\{travail="bronze"\} [0-9.]+')

    def test_catalogue_par_http(self):
        code, corps = self.essai.json("GET", "/catalogue")
        self.assertEqual(code, 200)
        self.assertEqual(sorted(corps["travaux"]), sorted(essai.catalogue()))


class Catalogue(unittest.TestCase):
    def test_catalogue_du_projet(self):
        with mock.patch.dict(os.environ, {"VIGIE_CONF": str(Path(__file__).resolve().parent.parent / "conf")}):
            travaux = lanceur.lire_catalogue()
        self.assertIn("porte", travaux)
        for nom, definition in travaux.items():
            self.assertTrue(definition["module"].startswith("vigie."), nom)
            for motif in definition["parametres"].values():  # ni retour à la ligne ni guillemet, quel que soit le motif
                for valeur in ("v1\nv2 et plus de dix caractères", 'v1" et plus de dix caractères'):
                    self.assertIsNone(re.fullmatch(motif, valeur), (nom, motif))

    def test_catalogue_mal_forme(self):
        for faux in ({}, {"x": {"module": "a b", "minutes": 1}}, {"x": {"module": "m", "minutes": 0}},
                     {"X": {"module": "m", "minutes": 1}}, {"x": {"module": "m", "minutes": 1, "parametres": {"a": "("}}}):
            with self.assertRaises((ValueError, re.error)):
                lanceur.verifier_catalogue(faux)


if __name__ == "__main__":
    unittest.main()
