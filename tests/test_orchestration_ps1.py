"""vigie.ps1 et vigie.cmd sous Windows PowerShell 5.1, avec un faux docker : aide, refus, .env, demarrer, arguments.

Aucun vrai Docker : le PATH des essais ne contient que le faux docker et les dossiers de Windows. Ailleurs que sous
Windows, ces essais sont sautés (vigie.sh y sert). Le dernier essai, partout : Git ignore .env et ses fichiers
intermédiaires, mais pas le modèle .env.exemple.
"""
import base64
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
FAUX_DOCKER = Path(__file__).resolve().parent / "orchestration_faux_docker.py"
WINDOWS = Path(os.environ.get("SystemRoot", r"C:\Windows"))
POWERSHELL = WINDOWS / "System32" / "WindowsPowerShell" / "v1.0" / "powershell.exe"


@unittest.skipUnless(os.name == "nt" and POWERSHELL.exists(), "Windows PowerShell absent : essais de vigie.ps1 sautés")
class VigiePs1(unittest.TestCase):
    def setUp(self):
        temporaire = tempfile.TemporaryDirectory(prefix="vigie ps1 ")  # l'espace est voulu : les chemins en ont
        self.addCleanup(temporaire.cleanup)
        bac = Path(temporaire.name)
        self.projet = bac / "projet avec espace"
        (self.projet / "modes").mkdir(parents=True)
        for nom in ("vigie.ps1", "vigie.cmd", ".env.exemple", "modes/leger.env", "modes/complet.env"):
            shutil.copyfile(RACINE / nom, self.projet / nom)
        binaires = bac / "bin"
        binaires.mkdir()
        (binaires / "docker.cmd").write_text(f'@"{sys.executable}" "{FAUX_DOCKER}" %*\r\n', encoding="ascii")
        self.etat = bac / "etat.json"
        chemins = [binaires, WINDOWS / "System32", WINDOWS, POWERSHELL.parent]
        self.env = {**os.environ, "PATH": os.pathsep.join(map(str, chemins)), "FAUX_ETAT": str(self.etat),
                    "PYTHONDONTWRITEBYTECODE": "1"}
        self.ailleurs = bac  # les commandes partent d'un autre dossier que le projet

    def vigie(self, *args, par_cmd=False, **env):
        if par_cmd:
            commande = ["cmd", "/d", "/c", "call", str(self.projet / "vigie.cmd"), *args]
        else:
            commande = [str(POWERSHELL), "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                        str(self.projet / "vigie.ps1"), *args]
        fin = subprocess.run(commande, cwd=self.ailleurs, env={**self.env, **env}, capture_output=True, timeout=120)
        return fin.returncode, fin.stdout.decode("utf-8", "replace"), fin.stderr.decode("utf-8", "replace")

    def appels(self):
        if not self.etat.exists():
            return []
        return json.loads(self.etat.read_text(encoding="utf-8"))["appels"]

    def initialiser(self):
        code, sortie, erreurs = self.vigie("initialiser")
        self.assertEqual(code, 0, erreurs)
        return sortie

    def test_aide(self):
        for args in ((), ("aide",), ("inconnue",), ("AIDE",)):
            code, sortie, _ = self.vigie(*args)
            self.assertEqual(code, 0, args)
            self.assertIn("travail <nom> [param=val]", sortie)
            self.assertIn("demarrer <mode> <groupe>", sortie)
        self.assertEqual(self.appels(), [], "l'aide n'appelle jamais docker")

    def test_sans_env(self):
        for args in (("construire",), ("travail", "porte"), ("compose", "ps")):
            code, _, erreurs = self.vigie(*args)
            self.assertEqual(code, 1, args)
            self.assertIn("ERREUR : .env absent", erreurs)
        self.assertEqual(self.appels(), [])

    def test_initialiser(self):
        self.assertIn(".env cree", self.initialiser())
        brut = (self.projet / ".env").read_bytes()
        self.assertFalse(brut.startswith(b"\xef\xbb\xbf"), "pas de BOM")
        self.assertNotIn(b"\r", brut, "fins de ligne LF")
        self.assertTrue(brut.endswith(b"\n"))
        modele = (RACINE / ".env.exemple").read_text(encoding="utf-8").splitlines()
        lignes = brut.decode("utf-8").splitlines()
        self.assertEqual(len(lignes), len(modele))
        valeurs = {}
        for avant, apres in zip(modele, lignes):
            if avant.startswith("#") or not avant.endswith("="):
                self.assertEqual(apres, avant, "commentaires et valeurs données gardés, accents compris")
            else:
                self.assertTrue(apres.startswith(avant))
                valeurs[avant[:-1]] = apres[len(avant):]
        for nom, valeur in valeurs.items():
            if nom == "CLE_FERNET_AIRFLOW":
                self.assertRegex(valeur, r"^[A-Za-z0-9_-]{43}=$")
                self.assertEqual(len(base64.urlsafe_b64decode(valeur)), 32)
            elif nom in ("CLE_POSTES", "CLE_REGISTRE"):
                self.assertRegex(valeur, r"^[0-9a-f]{64}$", nom)
            else:
                self.assertRegex(valeur, r"^[0-9a-f]{48}$", nom)
        self.assertEqual(len(set(valeurs.values())), len(valeurs), "secrets tous différents")
        self.assertTrue((self.projet / "donnees").is_dir() and (self.projet / "preuves" / "mesures").is_dir())
        self.assertFalse((self.projet / ".env.nouveau").exists())
        self.assertIn("existe deja", self.initialiser())
        self.assertEqual((self.projet / ".env").read_bytes(), brut, "un .env existant n'est jamais remplacé")

    def test_initialiser_arrete_si_env_ne_peut_etre_cree(self):
        """.env.nouveau tenu ouvert : Move-Item échoue, le script s'arrête avec un message et n'annonce aucun .env."""
        nouveau = self.projet / ".env.nouveau"
        nouveau.write_bytes(b"")
        with open(nouveau, "rb"):  # sous Windows, un fichier ouvert ne peut être ni renommé ni effacé
            code, sortie, erreurs = self.vigie("initialiser")
        self.assertEqual(code, 1, sortie)
        self.assertIn("ERREUR : .env non cree", erreurs)
        self.assertNotIn(".env cree", sortie)
        self.assertFalse((self.projet / ".env").exists())
        self.assertIn(".env cree", self.initialiser(), "une fois le fichier libéré, initialiser réussit")
        self.assertFalse(nouveau.exists())

    def test_refus_de_demarrer(self):
        self.initialiser()
        cas = {("demarrer",): "mode attendu : leger ou complet",
               ("demarrer", "moyen", "lots"): "mode attendu : leger ou complet",
               ("demarrer", "leger"): "groupe attendu : collecte lots orchestration demo restitution complet",
               ("demarrer", "leger", "Lots"): "groupe attendu",
               ("demarrer", "leger", "complet"): "le groupe complet demande le mode complet"}
        for args, message in cas.items():
            code, _, erreurs = self.vigie(*args)
            self.assertEqual(code, 1, args)
            self.assertIn(f"ERREUR : {message}", erreurs, args)
        code, _, erreurs = self.vigie("demarrer", "leger", "lots", FAUX_MEM="3900000000")
        self.assertEqual(code, 1)
        self.assertIn("ERREUR : Docker a 3900 Mo de memoire ; le mode leger en demande 7000", erreurs)
        self.assertFalse((self.projet / ".vigie_mode").exists(), "un refus ne change pas le mode")
        self.assertEqual([a["args"][0] for a in self.appels()], ["info"])

    def test_demarrer_arrete_les_services_hors_du_groupe(self):
        self.initialiser()
        code, sortie, erreurs = self.vigie("demarrer", "leger", "lots", FAUX_SERVICES="postgres,minio,spark-lots,outils",
                                           FAUX_ACTIFS="kafka,postgres,connect")
        self.assertEqual(code, 0, erreurs)
        self.assertEqual((self.projet / ".vigie_mode").read_bytes(), b"leger\n")
        base = ["compose", "--env-file", ".env", "--env-file", "modes/leger.env"]
        self.assertEqual([a["args"] for a in self.appels()], [
            ["info", "--format", "{{.MemTotal}}"],
            base + ["--profile", "lots", "config", "--services"],
            base + ["--profile", "*", "ps", "--services"],
            base + ["--profile", "*", "stop", "kafka", "connect"],
            base + ["--profile", "lots", "up", "-d", "--wait"],
            base + ["--profile", "*", "exec", "-T", "outils", "python", "-m", "vigie.sources.amorcer"],
        ])
        self.assertTrue(all(Path(a["dossier"]) == self.projet for a in self.appels()), "docker part du projet")

    def test_travail_arguments_intacts_et_code_rendu(self):
        self.initialiser()
        (self.projet / ".vigie_mode").write_bytes(b"complet\n")
        args = ["travail", "porte", "--reglage", "v1", "--derogation", "format accepte, voir ticket 12", "-v",
                "--forcer", "reglage=v2", "-n", "3"]
        for par_cmd in (False, True):
            code, sortie, erreurs = self.vigie(*args, par_cmd=par_cmd, FAUX_CODE="99")
            self.assertEqual(code, 99, (par_cmd, erreurs))
            self.assertEqual(self.appels()[-1]["args"], [
                "compose", "--env-file", ".env", "--env-file", "modes/complet.env", "--profile", "*", "exec", "-T",
                "outils", "python", "-m", "vigie.travail", *args[1:]], par_cmd)
        for code_attendu in ("0", "2", "7"):
            self.assertEqual(self.vigie("travail", "bronze", FAUX_CODE=code_attendu)[0], int(code_attendu))

    def test_autres_commandes(self):
        self.initialiser()
        base = ["compose", "--env-file", ".env", "--env-file", "modes/leger.env", "--profile", "*"]
        attendus = {
            ("construire",): [base + ["build"]],
            ("arreter",): [base + ["stop"]],
            ("etat",): [base + ["ps", "-a"], ["stats", "--no-stream"]],
            ("journal", "spark-lots"): [base + ["logs", "--tail", "200", "spark-lots"]],
            ("compose", "up", "-d", "--wait", "postgres"): [base + ["up", "-d", "--wait", "postgres"]],
            ("outil", "vigie.sources.rejeu", "--vitesse", "deux mots"):
                [base + ["exec", "-T", "outils", "python", "-m", "vigie.sources.rejeu", "--vitesse", "deux mots"]],
        }
        for args, appels in attendus.items():
            self.etat.unlink(missing_ok=True)
            code, _, erreurs = self.vigie(*args)
            self.assertEqual(code, 0, (args, erreurs))
            self.assertEqual([a["args"] for a in self.appels()], appels, args)

    def test_docker_absent(self):
        self.initialiser()
        chemins = os.pathsep.join(map(str, [WINDOWS / "System32", WINDOWS, POWERSHELL.parent]))
        code, _, erreurs = self.vigie("construire", PATH=chemins)
        self.assertEqual(code, 1)
        self.assertIn("ERREUR : docker introuvable", erreurs)

    def test_script_en_ascii(self):
        """PowerShell 5.1 lirait un script UTF-8 sans BOM dans le code page de Windows."""
        texte = (RACINE / "vigie.ps1").read_bytes()
        self.assertIsNone(re.search(rb"[^\x00-\x7f]", texte))


@unittest.skipUnless(shutil.which("git") and (RACINE / ".git").exists(), "git ou dépôt absent")
class Gitignore(unittest.TestCase):
    """« initialiser » (vigie.ps1, vigie.sh) écrit d'abord .env.nouveau, qui porte déjà tous les secrets."""

    def ignore(self, chemin: str) -> bool:
        fin = subprocess.run(["git", "check-ignore", "-q", "--no-index", chemin], cwd=RACINE, capture_output=True,
                             timeout=60)
        self.assertIn(fin.returncode, (0, 1), fin.stderr.decode("utf-8", "replace"))
        return fin.returncode == 0

    def test_secrets_ignores_modele_suivi(self):
        for chemin in (".env", ".env.nouveau", ".env.tmp", ".env.local"):
            self.assertTrue(self.ignore(chemin), chemin)
        for chemin in (".env.exemple", "modes/leger.env", "modes/complet.env"):
            self.assertFalse(self.ignore(chemin), chemin)


if __name__ == "__main__":
    unittest.main()
