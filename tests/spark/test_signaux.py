"""Les expressions Spark des signaux et des alertes donnent exactement vigie.regles, sur des cas tirés au hasard et aux bornes."""
import json
import random
import unittest
from collections import defaultdict
from datetime import datetime, timedelta, timezone

from commun import session

from vigie import regles
from vigie.modele.service import EnService, regle
from vigie.traitements import signaux as s

TYPES = ("connexion", "deconnexion", "branchement_usb", "retrait_usb", "copie_fichier")
BORNES = (0.0, 0.79, 0.8, 0.8000001, 0.89, 0.9, 0.95, 1.0)


def tirer(h: random.Random, numero: int) -> dict:
    debut = datetime(2010, 3, 1, tzinfo=timezone.utc)
    horodatage = debut + timedelta(seconds=h.randrange(0, 6 * 86400))
    ligne = {
        "id_evenement": f"CNX-{numero:08d}", "employe_pseudo": f"E{h.randrange(4):020x}", "horodatage": horodatage.replace(tzinfo=None),
        "type_evenement": h.choice(TYPES), "relation_poste": h.choice(("personnel", "partage", "autrui", "inconnu")),
        "statut_employe": h.choice(("actif", "actif", "actif", "parti")), "usb_autorise": h.choice((True, False, None)),
        "origine": h.choice(("rejeu", "generateur")), "score": h.choice(BORNES + (h.random(),)),
        "jours_historique": h.choice((0, 19, 20, 60)), "est_admin": float(h.random() < 0.2),
        "hors_horaires_inhabituel": h.choice(BORNES), "rarete_poste": h.choice(BORNES),
        "exces_usb": h.choice((0.0, 1.9, 2.0, 3.5)), "usb_24h": h.randrange(6), "usb_habitude": h.random() * 3,
        "rarete_usb": h.choice(BORNES), "poste_autrui": float(h.random() < 0.5), "rarete_executable": h.choice(BORNES),
        "exces_copies": h.choice((0.0, 2.0, 4.2)), "copies_24h": h.randrange(30), "copies_habitude": h.random() * 10,
    }
    return ligne


SCHEMA = ("id_evenement STRING, employe_pseudo STRING, horodatage TIMESTAMP, type_evenement STRING, relation_poste STRING, "
          "statut_employe STRING, usb_autorise BOOLEAN, origine STRING, score DOUBLE, jours_historique INT, est_admin DOUBLE, "
          "hors_horaires_inhabituel DOUBLE, rarete_poste DOUBLE, exces_usb DOUBLE, usb_24h INT, usb_habitude DOUBLE, "
          "rarete_usb DOUBLE, poste_autrui DOUBLE, rarete_executable DOUBLE, exces_copies DOUBLE, copies_24h INT, copies_habitude DOUBLE")


class TestSignaux(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session()
        h = random.Random(7)
        cls.lignes = [tirer(h, n) for n in range(3000)]
        cls.df = cls.spark.createDataFrame([tuple(l.values()) for l in cls.lignes], SCHEMA)

    def verifier(self, en_service: EnService, reglage: str):
        obtenus = {r["id_evenement"]: r.asDict() for r in s.signaux(self.df, en_service, reglage).collect()}
        attendus, par_alerte = {}, defaultdict(list)
        for l in self.lignes:
            raisons = regles.motifs(l, l, l, l["score"], en_service.seuil)
            if raisons:
                ts = int(l["horodatage"].replace(tzinfo=timezone.utc).timestamp())
                attendus[l["id_evenement"]] = raisons
                par_alerte[l["employe_pseudo"], ts // regles.JOUR].append({**l, "ts": ts, "motifs": raisons})
        self.assertEqual({i: r["motifs"] for i, r in obtenus.items()}, attendus)
        for i, r in obtenus.items():
            l = next(x for x in self.lignes if x["id_evenement"] == i)
            self.assertEqual(json.loads(r["explication"]), regles.expliquer(l))
        alertes = {r["id_alerte"]: r.asDict() for r in s.alertes(s.signaux(self.df, en_service, reglage), en_service, reglage).collect()}
        self.assertEqual(len(alertes), len(par_alerte))
        for groupe in par_alerte.values():
            attendue = regles.construire_alerte(groupe, en_service.seuil_critique, reglage)
            obtenue = alertes[attendue["id_alerte"]]
            for cle in ("employe_pseudo", "nb_signaux", "motifs", "score_max", "gravite", "id_evenement_declencheur"):
                self.assertEqual(obtenue[cle], attendue[cle], cle)
            self.assertEqual((obtenue["jour"] - datetime(1970, 1, 1).date()).days, attendue["jour"])
            self.assertEqual(obtenue["motif_principal"], next(m for m in s.MOTIFS_LIBELLES if m in attendue["motifs"]))

    def test_avec_un_modele(self):
        self.verifier(EnService("3", "v1", 0.8, 0.95), "v1")

    def test_regle_simple_sans_score(self):
        self.verifier(regle("v2"), "v2")


if __name__ == "__main__":
    unittest.main(verbosity=2)
