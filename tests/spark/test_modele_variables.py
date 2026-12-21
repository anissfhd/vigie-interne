"""Variables par lot : égales au calcul de référence en Python pur, et gold.profils fait repartir le flux sans aucun écart.

Référence : profil.avancer appliqué dans l'ordre etat.cle_ordre (comme calculer_par_lot dans test_etat.py), avec l'état RH
valable à la date de chaque événement, sur les lignes Silver de la fabrique.
"""
import json
import os
import shutil
import tempfile
import time
import unittest
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from commun import charger_silver, lac_temporaire, sans_postgres, session  # en premier : il prépare sys.path

import fabrique
from vigie.profil import CONTROLES, REGLAGES, VARIABLES, VERSION_PROFIL, avancer
from vigie.traitements import commun as lac
from vigie.traitements import etat, variables

COUPURE = datetime(2010, 5, 1)  # avant : calcul par lot ; après : flux amorcé avec gold.profils
COMPAREES = (*VARIABLES, *CONTROLES)


def contexte(lignes) -> list[dict]:
    """Événements au format etat.CONTEXTE, avec est_admin à la date de l'événement (version RH valide à cet instant)."""
    versions = defaultdict(list)
    for v in fabrique.silver_employes():
        versions[v["employe_pseudo"]].append((v["valide_du"], v["valide_au"], v["fonction"] == "ITAdmin"))
    return [{
        "employe_pseudo": l["employe_pseudo"], "id_evenement": l["id_evenement"],
        "ts": int(l["horodatage"].replace(tzinfo=timezone.utc).timestamp()), "type_evenement": l["type_evenement"],
        "poste": l["poste"], "relation_poste": l["relation_poste"], "extension": l["extension"],
        "est_admin": any(du <= l["horodatage"] < au and admin for du, au, admin in versions[l["employe_pseudo"]]),
        "origine": l["origine"], "kafka_partition": l["kafka_partition"], "kafka_offset": l["kafka_offset"], "recu_ms": 0,
    } for l in lignes]


def reference(evenements, reglage: str = "v1"):
    """Variables de chaque événement, profils finaux et identifiants vus, en Python pur."""
    profils, sorties, vus = {}, {}, defaultdict(list)
    for e in sorted(evenements, key=etat.cle_ordre):
        employe = e["employe_pseudo"]
        profils[employe], sorties[e["id_evenement"]] = avancer(profils.get(employe), e, REGLAGES[reglage])
        vus[employe].append(e["id_evenement"])
    return profils, sorties, vus


def positions(lignes) -> dict[str, int]:
    fins = defaultdict(int)
    for l in lignes:
        cle = f"{variables.TOPIC}|{l['kafka_partition']}"
        fins[cle] = max(fins[cle], l["kafka_offset"] + 1)
    return dict(fins)


def ecarts(obtenu: dict, attendu: dict) -> list:
    return [(i, nom, obtenu[i][nom], attendu[i][nom]) for i in attendu for nom in COMPAREES if obtenu[i][nom] != attendu[i][nom]]


class TestVariables(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        sans_postgres()
        cls.spark = session()
        cls.lignes = fabrique.silver_activites("v1")

    def setUp(self):
        self.dossier = lac_temporaire()
        self.addCleanup(shutil.rmtree, self.dossier, True)
        charger_silver("v1", tables=("employes", "habilitations"))

    def lire(self, table: str, reglage: str = "v1") -> dict:
        return {l["id_evenement"] if "id_evenement" in l else l["employe_pseudo"]: l.asDict()
                for l in lac.lire(self.spark, "gold", table, reglage).collect()}

    def test_egalite_exacte_avec_la_reference(self):
        charger_silver("v1", tables=("activites",))
        debut = time.monotonic()
        self.assertEqual(variables.main(["--reglage", "v1"]), 0)
        duree = time.monotonic() - debut
        profils, attendu, vus = reference(contexte(self.lignes))
        obtenu = self.lire("variables")
        self.assertEqual(set(obtenu), set(attendu))
        self.assertEqual(ecarts(obtenu, attendu), [])
        une = obtenu[self.lignes[0]["id_evenement"]]
        self.assertEqual((une["kafka_offset"], une["origine"], une["mois"]),
                         (self.lignes[0]["kafka_offset"], self.lignes[0]["origine"], self.lignes[0]["mois"]))

        lignes_profils = self.lire("profils")
        self.assertEqual(set(lignes_profils), set(profils))
        for employe, ligne in lignes_profils.items():
            self.assertEqual(ligne["version"], VERSION_PROFIL)
            self.assertEqual(ligne["profil_json"], etat.ecrire_json(profils[employe]))
            self.assertEqual(ligne["derniers_ids"], etat.ecrire_json(vus[employe][-etat.IDENTIFIANTS_GARDES:]))
            self.assertEqual(json.loads(ligne["coupure"]), positions(self.lignes))

        mesures = json.loads((self.dossier / "preuves" / "mesures" / "variables_v1.json").read_text(encoding="utf-8"))
        self.assertEqual(mesures["variables_v1_nb_evenements"], len(self.lignes))
        self.assertEqual(mesures["variables_v1_nb_employes"], len(profils))
        self.assertEqual(mesures["variables_v1_nb_en_retard"], 0)
        print(f"\nvariables v1 : {len(self.lignes)} événements en {duree:.0f} s")

    def test_reglage_v2_dans_ses_propres_tables(self):
        charger_silver("v2", tables=("activites",))
        self.assertEqual(variables.main(["--reglage", "v2"]), 0)
        self.assertFalse(lac.existe(self.spark, "gold", "variables", "v1"))
        _, attendu, _ = reference(contexte(fabrique.silver_activites("v2")), "v2")
        obtenu = self.lire("variables", "v2")
        self.assertEqual(ecarts(obtenu, attendu), [])
        _, en_v1, _ = reference(contexte(self.lignes), "v1")
        self.assertTrue(any(en_v1[i]["hors_horaires"] != attendu[i]["hors_horaires"] for i in attendu))
        self.assertEqual(len(self.lire("profils", "v2")), len({l["employe_pseudo"] for l in self.lignes}))

    def test_silver_absente(self):
        self.assertEqual(variables.main(["--reglage", "v1"]), 2)

    def test_le_flux_reprend_ou_le_lot_s_arrete(self):
        """Lot sur les messages d'avant la coupure, puis flux amorcé par gold.profils sur la suite, à partir de la coupure,
        avec 40 messages renvoyés en double : les variables sont celles du calcul d'un seul tenant."""
        n = next(i for i, l in enumerate(self.lignes) if l["horodatage"] >= COUPURE)
        avant, apres = self.lignes[:n], self.lignes[n:]
        schema_silver = lac.schemas.TABLES[("silver", "activites")][0]
        lac.ecrire(self.spark.createDataFrame(list(avant), schema_silver), "silver", "activites")
        self.assertEqual(variables.main(["--reglage", "v1"]), 0)

        profils = lac.lire(self.spark, "gold", "profils")
        coupure = json.loads(profils.first()["coupure"])
        self.assertEqual(coupure, positions(avant))
        suite = {l["id_evenement"] for l in self.lignes
                 if l["kafka_offset"] >= coupure.get(f"{variables.TOPIC}|{l['kafka_partition']}", 0)}
        self.assertEqual(suite, {l["id_evenement"] for l in apres})  # la coupure désigne exactement la suite

        tous = contexte(self.lignes)
        _, attendu, _ = reference(tous)
        a_lire = [e for e in tous if e["id_evenement"] in suite]
        dossier = Path(tempfile.mkdtemp(prefix="flux_modele_"))
        self.addCleanup(shutil.rmtree, dossier, True)
        (dossier / "entree").mkdir()
        taille = len(a_lire) // 3 + 1
        for numero, debut in enumerate(range(0, len(a_lire), taille)):
            lot = a_lire[debut:debut + taille] + (tous[n - 40:n] if numero == 0 else [])  # renvoi par le producteur
            chemin = dossier / "entree" / f"lot_{numero:02d}.json"
            chemin.write_text("\n".join(json.dumps(e) for e in lot), encoding="utf-8")
            os.utime(chemin, (1_700_000_000 + numero, 1_700_000_000 + numero))
        schema = ", ".join(f"{nom} {genre}" for nom, genre in etat.CONTEXTE.items())
        flux = self.spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(str(dossier / "entree"))
        amorce = profils.select("employe_pseudo", "version", "profil_json", "derniers_ids")
        requete = (etat.calculer_variables(flux, "v1", amorce).writeStream.format("delta").outputMode("append")
                   .option("checkpointLocation", str(dossier / "reprise")).trigger(availableNow=True)
                   .start(str(dossier / "sortie")))
        requete.awaitTermination()
        self.assertIsNone(requete.exception())
        sortie = {l["id_evenement"]: l.asDict() for l in self.spark.read.format("delta").load(str(dossier / "sortie")).collect()}
        self.assertEqual(set(sortie), suite)  # aucun doublon ne ressort
        self.assertEqual(ecarts(sortie, {i: attendu[i] for i in suite}), [])


if __name__ == "__main__":
    unittest.main(exit=True, verbosity=2)
