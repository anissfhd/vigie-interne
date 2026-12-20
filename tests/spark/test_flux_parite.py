"""Travail parite : tables du lot et du flux inventées ; une parité parfaite rend 0, chaque écart planté rend 2."""
import json
import unittest
from datetime import datetime

from commun import lac_temporaire, sans_postgres, session

from vigie import config
from vigie.traitements import commun as c
from vigie.traitements import parite, schemas

CALCULE = datetime(2026, 12, 20, 12, 0)


def evenement(employe: str, jour: int, numero: int, score: float, version: str = "7") -> dict:
    quand = datetime(2010, 5, jour, 9 + numero)
    return {"id_evenement": f"{employe}-{jour}-{numero}", "employe_pseudo": employe, "horodatage": quand,
            "mois": "2010-05", "score": score, "version_modele": version, "kafka_partition": 0,
            "kafka_offset": jour * 10 + numero, "recu_le": CALCULE, "calcule_le": CALCULE}


def signal(e: dict, motifs: list[str]) -> dict:
    return {**e, "id_alerte": f"alerte-{e['employe_pseudo']}-{e['horodatage'].day}", "type_evenement": "connexion",
            "poste": "P1", "motifs": motifs, "origine": "rejeu"}


def alerte(signaux: list[dict], gravite: str) -> dict:
    premier = signaux[0]
    return {"id_alerte": premier["id_alerte"], "employe_pseudo": premier["employe_pseudo"], "jour": premier["horodatage"].date(),
            "premier_signal_le": premier["horodatage"], "dernier_signal_le": signaux[-1]["horodatage"],
            "nb_signaux": len(signaux), "motifs": sorted({m for s in signaux for m in s["motifs"]}),
            "motif_principal": "score_modele", "score_max": max(s["score"] for s in signaux), "seuil": 0.8,
            "gravite": gravite, "id_evenement_declencheur": premier["id_evenement"], "explication": "[]",
            "version_modele": "7", "origine": "rejeu", "calcule_le": CALCULE, "gravite_publiee": gravite,
            "action": "ouverture", "recue_le": CALCULE, "emise_le": CALCULE}


class TestParite(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        sans_postgres()
        lac_temporaire()
        cls.spark = session()
        # Lot : E1 et E2, les 3 et 4 mai. Flux : tout sauf E2 le 3 mai (avant sa coupure), plus E1 le 5 mai (pas encore
        # noté par le lot). Journées comparables : E1 le 3, E1 le 4, E2 le 4.
        hauts = {("E1", 4, 3): 0.9, ("E2", 3, 2): 0.85, ("E2", 4, 1): 0.95}  # au-dessus du seuil : un signal
        cls.lot = [evenement(e, j, n, hauts.get((e, j, n), 0.1 * n)) for e in ("E1", "E2") for j in (3, 4) for n in range(4)]
        cls.flux = [x for x in cls.lot if (x["employe_pseudo"], x["horodatage"].day) != ("E2", 3)]
        cls.flux += [evenement("E1", 5, n, 0.9) for n in range(2)]
        signaux = [signal(x, ["score_modele"]) for x in cls.lot if x["score"] >= 0.8]
        cls.signaux_lot = signaux
        cls.signaux_flux = [s for s in signaux if s["id_evenement"] in {x["id_evenement"] for x in cls.flux}]
        cls.signaux_flux += [signal(x, ["score_modele"]) for x in cls.flux if x["horodatage"].day == 5]
        cls.alertes_lot = [alerte([s for s in signaux if s["id_alerte"] == a], "elevee") for a in sorted({s["id_alerte"] for s in signaux})]
        cls.alertes_flux = [alerte([s for s in cls.signaux_flux if s["id_alerte"] == a], "elevee")
                            for a in sorted({s["id_alerte"] for s in cls.signaux_flux})]

    def ecrire(self, table, lignes):
        colonnes = schemas.TABLES[("gold", table)][0]
        c.ecrire(self.spark.createDataFrame(lignes, colonnes), "gold", table)

    def tout_ecrire(self, **changes):
        donnees = {"scores": self.lot, "scores_flux": self.flux, "signaux": self.signaux_lot, "signaux_flux": self.signaux_flux,
                   "alertes": self.alertes_lot, "alertes_flux": self.alertes_flux}
        for table, lignes in {**donnees, **changes}.items():
            self.ecrire(table, lignes)

    def lancer(self):
        code = parite.main(["--reglage", "v1"])
        chemin = config.dossier_preuves() / "mesures" / "parite_v1.json"
        return code, json.loads(chemin.read_text(encoding="utf-8"))

    def test_parite_parfaite(self):
        self.tout_ecrire()
        code, m = self.lancer()
        self.assertEqual(code, 0)
        self.assertEqual((m["parite_v1_nb_evenements_lot"], m["parite_v1_nb_evenements_flux"]), (16, 14))
        self.assertEqual((m["parite_v1_nb_evenements_compares"], m["parite_v1_nb_journees_comparees"]), (12, 3))
        self.assertEqual((m["parite_v1_nb_signaux_compares"], m["parite_v1_nb_alertes_comparees"]), (2, 2))
        self.assertEqual((m["parite_v1_nb_ecarts"], m["parite_v1_ecart_score_max"]), (0, 0.0))

    def test_chaque_ecart_plante_est_vu(self):
        score_change = [dict(x, score=x["score"] + 0.01) if x["id_evenement"] == "E1-3-1" else x for x in self.flux]
        sans_signal = self.signaux_flux[1:]
        gravite_changee = [dict(a, gravite="critique") if a["id_alerte"] == "alerte-E1-4" else a for a in self.alertes_flux]
        doublon = self.signaux_flux + self.signaux_flux[:1]
        autre_version = [dict(x, version_modele="8") if x["id_evenement"] == "E2-4-0" else x for x in self.flux]
        cas = {
            "nb_ecarts_scores": {"scores_flux": score_change},
            "nb_ecarts_signaux": {"signaux_flux": sans_signal},
            "nb_ecarts_alertes": {"alertes_flux": gravite_changee},
            "nb_doublons_flux": {"signaux_flux": doublon},
        }
        for mesure, changes in cas.items():
            with self.subTest(mesure):
                self.tout_ecrire(**changes)
                code, m = self.lancer()
                self.assertEqual(code, 2)
                self.assertEqual(m["parite_v1_" + mesure], 1)
        # Une autre version du modèle n'est pas un écart : l'événement et sa journée sortent de la comparaison.
        self.tout_ecrire(scores_flux=autre_version)
        code, m = self.lancer()
        self.assertEqual((code, m["parite_v1_nb_versions_differentes"], m["parite_v1_nb_journees_comparees"],
                          m["parite_v1_nb_alertes_comparees"]), (0, 1, 2, 1))

    def test_rien_a_comparer(self):
        self.tout_ecrire(scores_flux=[x for x in self.flux if x["horodatage"].day == 5],
                         signaux_flux=[s for s in self.signaux_flux if s["horodatage"].day == 5])
        code, m = self.lancer()
        self.assertEqual((code, m["parite_v1_nb_evenements_compares"]), (2, 0))


if __name__ == "__main__":
    unittest.main(exit=True, verbosity=2)
