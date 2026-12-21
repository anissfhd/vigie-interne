"""Étiquettes : le corrigé préparé du jeu d'essai devient silver.etiquettes, égale à celle que calcule la fabrique.

Le coffre (base rh du workflow Essais) reçoit les clés de la fabrique ; silver.activites est la table de référence. On
abîme ensuite le corrigé de plusieurs façons : chaque écart bloque l'écriture et l'ancienne table reste en place.
"""
import csv
import json
import os
import shutil
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

os.environ["VIGIE_SUIVI"] = os.environ.get("VIGIE_SUIVI", "oui") if os.environ.get("VIGIE_PG_HOTE") else "non"

from commun import charger_silver, lac_temporaire, remplir_coffre, session  # noqa: E402

import fabrique  # noqa: E402
from vigie import config  # noqa: E402
from vigie.pseudo import empreinte_registre  # noqa: E402
from vigie.traitements import commun as c  # noqa: E402
from vigie.traitements import etiquettes  # noqa: E402

AVEC_PG = config.suivi_actif()
DEMANDE = "essai-gold-etiquettes"


def admin(requete: str, parametres=()) -> list[tuple]:
    return c.executer("rh", requete, parametres, role="vigie_admin", mdp=os.environ["VIGIE_PG_MDP_ADMIN"])


@unittest.skipUnless(AVEC_PG, "PostgreSQL du workflow Essais absent : le coffre y est")
class TestEtiquettes(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session()
        cls.lac = lac_temporaire()
        charger_silver("v1", tables=("activites",))
        remplir_coffre()
        os.environ["VIGIE_DONNEES"] = str(Path(tempfile.mkdtemp(prefix="vigie_donnees_")))
        cls.prepare = config.dossier_prepare()
        cls.prepare.mkdir(parents=True)
        cls.attendues = sorted((dict(e) for e in fabrique.silver_etiquettes()), key=lambda e: e["id_evenement"])

    @classmethod
    def tearDownClass(cls):
        admin("DELETE FROM coffre.effacements WHERE id_demande = %s", (DEMANDE,))
        os.environ.pop("VIGIE_DONNEES", None)

    def setUp(self):
        for nom in ("incidents.csv", "etiquettes.csv"):
            shutil.copy(fabrique.prepare() / nom, self.prepare / nom)

    def abimer(self, modifier) -> None:
        """Réécrit etiquettes.csv après modifier(lignes)."""
        with open(self.prepare / "etiquettes.csv", encoding="utf-8", newline="") as flux:
            lecteur = csv.DictReader(flux)
            colonnes, lignes = lecteur.fieldnames, list(lecteur)
        modifier(lignes)
        with open(self.prepare / "etiquettes.csv", "w", encoding="utf-8", newline="") as flux:
            ecrivain = csv.DictWriter(flux, colonnes)
            ecrivain.writeheader()
            ecrivain.writerows(lignes)

    def mesures(self) -> dict:
        return json.loads((self.lac / "preuves" / "mesures" / "etiquettes.json").read_text(encoding="utf-8"))

    def table(self) -> list[dict]:
        return sorted((r.asDict() for r in c.lire(self.spark, "silver", "etiquettes").collect()), key=lambda e: e["id_evenement"])

    def refusee(self, modifier, cle: str) -> None:
        version = c.version_actuelle(self.spark, "silver", "etiquettes")
        self.abimer(modifier)
        self.assertEqual(etiquettes.main([]), 2)
        self.assertEqual(c.version_actuelle(self.spark, "silver", "etiquettes"), version)
        fautes = {k: v for k, v in self.mesures().items() if k.removeprefix("etiquettes_") in etiquettes.BLOQUANTS and v}
        self.assertEqual(fautes, {f"etiquettes_{cle}": 1})

    def test_a_le_corrige_devient_silver_etiquettes(self):
        self.assertEqual(etiquettes.main([]), 0)
        self.assertEqual(self.table(), self.attendues)
        m = self.mesures()
        self.assertEqual((m["etiquettes_nb_ecrites"], m["etiquettes_nb_retrouvees"], m["etiquettes_nb_effacees"]),
                         (len(self.attendues), len(self.attendues), 0))
        self.assertEqual(m["etiquettes_nb_comptes_differents"],
                         sum(e["employe_pseudo"] != e["personne_pseudo"] for e in self.attendues))
        self.assertEqual(m["etiquettes_nb_personnes"], len({e["personne_pseudo"] for e in self.attendues}))
        self.assertTrue(all(m[f"etiquettes_{cle}"] == 0 for cle in etiquettes.BLOQUANTS))

    def test_b_une_heure_decalee_bloque(self):
        def decaler(lignes):
            lignes[0]["horodatage"] = (datetime.fromisoformat(lignes[0]["horodatage"]) + timedelta(minutes=1)).isoformat()
        self.refusee(decaler, "nb_heure_differente")

    def test_c_un_compte_inconnu_du_coffre_bloque(self):
        def inconnu(lignes):
            lignes[0]["id_employe_compte"] = "EMP9999"
        self.refusee(inconnu, "nb_inconnues_coffre")

    def test_d_un_evenement_absent_bloque(self):
        def absent(lignes):
            lignes[0]["id_evenement"] = lignes[0]["id_evenement"][:3] + "-absent-de-silver"
        self.refusee(absent, "nb_absentes")

    def test_e_une_personne_effacee_est_retiree(self):
        identifiants = {pseudo: i for i, (pseudo, _) in fabrique.coffre().items()}
        personne = sorted({e["personne_pseudo"] for e in self.attendues})[0]
        admin("INSERT INTO coffre.effacements (id_demande, employe_pseudo, empreinte_id) VALUES (%s, %s, %s)",
              (DEMANDE, personne, empreinte_registre(fabrique.CLE_REGISTRE, identifiants[personne])))
        try:
            self.assertEqual(etiquettes.main([]), 0)
        finally:
            admin("DELETE FROM coffre.effacements WHERE id_demande = %s", (DEMANDE,))
        gardees = [e for e in self.attendues if personne not in (e["employe_pseudo"], e["personne_pseudo"])]
        self.assertEqual(self.table(), gardees)
        self.assertEqual(self.mesures()["etiquettes_nb_effacees"], len(self.attendues) - len(gardees))


if __name__ == "__main__":
    unittest.main(verbosity=2)
