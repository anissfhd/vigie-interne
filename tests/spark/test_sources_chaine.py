"""Chaîne des sources sur le vrai PostgreSQL et le vrai Kafka du job « spark » de GitHub Actions, sans Spark.

Amorçage, rejeu partiel puis repris, générateur avec une menace, anomalies et effacement, dans cet ordre, sur des topics
au nom unique. Kafka Connect ne tourne pas dans ce job : une barrière d'essai remplace la lecture du CDC et vérifie, à
chaque changement RH, la ligne dans PostgreSQL et le nombre exact d'activités déjà dans Kafka (garantie G1).
Lancer depuis tests/spark : python test_sources_chaine.py
"""
import contextlib
import io
import json
import os
import re
import shutil
import sys
import tempfile
import unittest
import uuid
from collections import defaultdict
from datetime import datetime
from pathlib import Path

RACINE = Path(__file__).resolve().parents[2]
for dossier in (RACINE / "src", RACINE / "tests"):
    if str(dossier) not in sys.path:
        sys.path.insert(0, str(dossier))

import fabrique  # noqa: E402
from vigie import config, pseudo  # noqa: E402
from vigie.sources import amorcer, anomalies, contrat, effacer, generateur, rejeu  # noqa: E402
from vigie.sources import topics as kafka  # noqa: E402
from vigie.sources.base_rh import INCONNU, BaseRh  # noqa: E402
from vigie.sources.dossier import Dossier  # noqa: E402

COUPURE = "2010-03-17T10:00:00"
IDENTIFIANT_SILVER = re.compile(r"((CNX|USB|FIC)-[A-Z0-9]{4}-[A-Z0-9]{8}-[A-Z0-9]{8}|GEN-[0-9A-F]{20})")


def admin():
    return config.pg("rh", role="vigie_admin", mdp=os.environ["VIGIE_PG_MDP_ADMIN"])


def requete(sql, parametres=()):
    """Une connexion par requête, fermée aussitôt : elle ne voit que ce que les programmes ont validé."""
    cx = admin()
    try:
        with cx, cx.cursor() as cur:
            cur.execute(sql, parametres)
            return cur.fetchall() if cur.description else None
    finally:
        cx.close()


def vider_la_base():
    requete("DELETE FROM coffre.effacements; DELETE FROM coffre.identites; DELETE FROM public.habilitations; "
            "DELETE FROM public.employes; DELETE FROM technique.avancement")


class BarriereEssai:
    """À chaque changement RH validé : la ligne est lue dans PostgreSQL par une autre connexion, et les activités déjà
    dans Kafka sont comptées après un vidage du producteur. Rien d'autre ne doit être parti."""

    def __init__(self, emetteur, topic):
        self.emetteur, self.topic, self.releves = emetteur, topic, []

    def au_depart(self):
        pass

    def noter(self):
        pass

    def attendre(self, modifies):
        modifies = list(modifies)
        if not modifies:
            return
        self.emetteur.vider()
        for m in modifies:
            table = f"public.{m.table}"
            condition = " AND ".join(f"{c} = %s" for c in ("id_employe", "type_habilitation")[:len(m.cle)])
            date_effet, = requete(f"SELECT date_effet FROM {table} WHERE {condition}", m.cle)[0]
            assert date_effet.isoformat() == m.date_effet, (m, date_effet)
        self.releves.append((modifies[0].date_effet, sum(kafka.fins(self.topic).values())))

    def fermer(self):
        pass


class TestChaineDesSources(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.update({
            "VIGIE_PG_ROLE": "vigie_rh", "VIGIE_PG_MDP": "essai",  # dans ce job, chaque rôle a le mot de passe « essai »
            "VIGIE_JEU": "essai", "VIGIE_CLE_REGISTRE": fabrique.CLE_REGISTRE.hex(),
            "VIGIE_CONNECT": "http://connect.invalid:8083",  # pas de Kafka Connect dans ce job
        })
        racine = Path(tempfile.mkdtemp(prefix="vigie_sources_"))
        shutil.copytree(fabrique.prepare(), racine / "essai" / "prepare")
        os.environ["VIGIE_DONNEES"] = str(racine)
        os.environ["VIGIE_PREUVES"] = str(racine / "preuves")
        cls.prepare = racine / "essai" / "prepare"
        cls.dossier = Dossier(cls.prepare)
        cls.topics = kafka.Topics.avec_prefixe(f"essai-sources-{uuid.uuid4().hex[:8]}.")
        cls.messages = list(fabrique.messages())
        vider_la_base()

    @classmethod
    def tearDownClass(cls):
        from confluent_kafka.admin import AdminClient

        futurs = AdminClient({"bootstrap.servers": config.kafka()}).delete_topics(list(cls.topics.reglages()), operation_timeout=30)
        for futur in futurs.values():
            try:
                futur.result()
            except Exception:  # noqa: BLE001 - un topic jamais créé
                pass
        vider_la_base()

    # --- Outils ----------------------------------------------------------------------------------------------------------

    def coffre(self):
        base = BaseRh()
        try:
            return base.coffre()
        finally:
            base.fermer()

    def activites(self):
        """Messages d'activité du topic, ouverts avec le coffre, avec leur partition et leur clé Kafka."""
        cles = {nom: cle for nom, cle in self.coffre().values()}
        sortie = []
        for lu in kafka.lire(self.topics.activites):
            nom = lu.cle.decode()
            sortie.append((lu.partition, nom, json.loads(pseudo.ouvrir(lu.valeur, cles[nom], nom))))
        return sortie

    def verifier_ordre_par_employe(self, lus, attendus):
        """Garantie G2 : un employé est toujours dans la même partition, et ses messages y sont dans l'ordre du rejeu."""
        par_employe, partition_de = defaultdict(list), {}
        for partition, nom, message in lus:
            self.assertEqual(partition_de.setdefault(message["id_employe"], partition), partition)
            par_employe[message["id_employe"]].append(message)
        voulu = defaultdict(list)
        for message in attendus:
            voulu[message["id_employe"]].append(message)
        self.assertEqual(dict(par_employe), dict(voulu))

    def rejouer(self, *options):
        emetteur = kafka.Emetteur()
        barriere = BarriereEssai(emetteur, self.topics.activites)
        code = rejeu.main(["--dossier", str(self.prepare), *options], topics=self.topics, barriere=barriere, emetteur=emetteur)
        return code, barriere

    # --- Étapes, dans l'ordre ----------------------------------------------------------------------------------------------

    def test_1_amorcer_puis_relancer(self):
        self.assertEqual(amorcer.main(["--dossier", str(self.prepare), "--attente", "60"], topics=self.topics), 0)
        from confluent_kafka.admin import AdminClient, ConfigResource, ResourceType

        client = AdminClient({"bootstrap.servers": config.kafka()})
        existants = client.list_topics(timeout=10).topics
        for nom, (partitions, reglages) in self.topics.reglages().items():
            self.assertEqual(len(existants[nom].partitions), partitions, nom)
            lus = next(iter(client.describe_configs([ConfigResource(ResourceType.TOPIC, nom)]).values())).result()
            self.assertEqual({c: lus[c].value for c in reglages}, reglages, nom)

        coffre = self.coffre()
        ids = {c["valeurs"]["id_employe"] for c in fabrique.changements() if c["table"] == "employes"}
        self.assertEqual(set(coffre), ids | {INCONNU})
        self.assertEqual(coffre[INCONNU][0], pseudo.PSEUDO_INCONNU)
        self.assertTrue(all(nom == pseudo.pseudo_employe(cle, i) for i, (nom, cle) in coffre.items() if i != INCONNU))
        debut = self.dossier.reperes["debut_donnees"]
        initiaux = [c for c in fabrique.changements() if c["date_effet"] <= debut and c["table"] == "employes"]
        self.assertEqual(requete("SELECT count(*) FROM public.employes")[0][0], len(initiaux))
        self.assertEqual(requete("SELECT count(*) FROM public.employes WHERE date_effet = %s", (debut,))[0][0], len(initiaux))

        # Un réglage abîmé est remis au contrat, et rien d'autre ne change.
        from confluent_kafka.admin import AlterConfigOpType, ConfigEntry
        abime = ConfigResource(ResourceType.TOPIC, self.topics.activites, incremental_configs=[
            ConfigEntry("retention.ms", "1000", incremental_operation=AlterConfigOpType.SET)])
        for futur in client.incremental_alter_configs([abime]).values():
            futur.result()
        self.assertEqual(amorcer.main(["--dossier", str(self.prepare), "--attente", "60"], topics=self.topics), 0)
        lus = next(iter(client.describe_configs([ConfigResource(ResourceType.TOPIC, self.topics.activites)]).values())).result()
        self.assertEqual(lus["retention.ms"].value, str(365 * 86_400_000))
        self.assertEqual(self.coffre(), coffre)

    def test_2_rejeu_jusqu_a_une_date(self):
        code, barriere = self.rejouer("--jusqu-au", COUPURE)
        self.assertEqual(code, 0)
        avant = [m for m in self.messages if m["horodatage"] < COUPURE]
        lus = self.activites()
        self.assertEqual(len(lus), len(avant))
        self.verifier_ordre_par_employe(lus, avant)
        coffre = self.coffre()
        self.assertTrue(all(nom == coffre[m["id_employe"]][0] for _, nom, m in lus))
        # G1 : au moment où chaque changement RH est validé, exactement les activités antérieures sont dans Kafka.
        self.assertTrue(barriere.releves)
        for date_effet, dans_kafka in barriere.releves:
            self.assertEqual(dans_kafka, sum(m["horodatage"] < date_effet for m in self.messages), date_effet)
        # État RH : chaque ligne porte la dernière version de date d'effet <= date d'arrêt.
        attendu = {}
        for c in fabrique.changements():
            if c["table"] == "employes" and c["date_effet"] <= COUPURE:
                attendu[c["valeurs"]["id_employe"]] = (c["valeurs"]["statut"], c["valeurs"]["fonction"], c["date_effet"])
        lu = {i: (s, f, d.isoformat()) for i, s, f, d in requete("SELECT id_employe, statut, fonction, date_effet FROM public.employes")}
        self.assertEqual(lu, attendu)
        avancement = {m: (n, t is not None) for m, n, t in requete("SELECT mois, lignes_confirmees, termine_le FROM technique.avancement")}
        self.assertEqual(avancement["2010-01"], (sum(m["horodatage"][:7] == "2010-01" for m in self.messages), True))
        self.assertEqual(avancement["2010-03"], (sum("2010-03" <= m["horodatage"] < COUPURE for m in self.messages), False))
        self.assertEqual(len(kafka.lire(self.topics.postes)), len(fabrique.postes()))

    def test_3_reprise_sans_doublon(self):
        code, barriere = self.rejouer()
        self.assertEqual(code, 0)
        lus = self.activites()
        self.assertEqual(len(lus), len(self.messages))
        self.verifier_ordre_par_employe(lus, self.messages)
        for date_effet, dans_kafka in barriere.releves:
            self.assertEqual(dans_kafka, sum(m["horodatage"] < date_effet for m in self.messages), date_effet)
        fins = kafka.fins(self.topics.activites)
        self.assertEqual(self.rejouer()[0], 0)  # tout est confirmé : rien ne repart
        self.assertEqual(kafka.fins(self.topics.activites), fins)
        self.assertEqual(len(kafka.lire(self.topics.postes)), len(fabrique.postes()))  # postes inchangés, jamais republiés
        nb_mois = requete("SELECT count(*) FROM technique.avancement WHERE termine_le IS NOT NULL")[0][0]
        self.assertEqual(nb_mois, len(self.dossier.mois()))

    def test_4_un_seul_producteur_a_la_fois(self):
        tenant = BaseRh()
        try:
            self.assertTrue(tenant.verrouiller())
            self.assertEqual(self.rejouer()[0], 2)
            self.assertEqual(generateur.main(["--dossier", str(self.prepare), "--facteur", "0", "--heures", "1"], topics=self.topics), 2)
            # L'amorçage ne touche alors ni au coffre ni à l'état RH (un effacement en cours serait défait), sans échouer.
            coffre = self.coffre()
            sortie = io.StringIO()
            with contextlib.redirect_stdout(sortie):
                code = amorcer.main(["--dossier", str(self.prepare), "--attente", "60"], topics=self.topics)
            print(sortie.getvalue(), end="")
            self.assertEqual(code, 0)
            self.assertIn("coffre et état RH non rechargés", sortie.getvalue())
            self.assertEqual(self.coffre(), coffre)
        finally:
            tenant.fermer()

    def test_5_generateur_et_menace(self):
        options = ["--dossier", str(self.prepare), "--facteur", "0", "--heures", "48", "--menace", "fuite_usb",
                   "--menace-a", "2010-07-01T22:30:00"]
        self.assertEqual(generateur.main(options, topics=self.topics), 0)
        simules = [m for _, _, m in self.activites() if m["origine"] == "generateur"]
        self.assertGreater(len(simules), 100)
        connus = set(self.coffre())
        self.assertEqual([m for m in simules if contrat.controler(contrat.encoder(m), connus)], [])
        self.assertTrue(all("2010-07-01T00:00:00" <= m["horodatage"] < "2010-07-03T00:00:00" for m in simules))
        verite = generateur.outils.lire_csv(self.dossier.journaux / "verite_demo.csv")
        self.assertEqual(len(verite), 22)
        par_id = {m["id_evenement"]: m for m in simules}
        self.assertTrue(all(v["id_evenement"] in par_id and par_id[v["id_evenement"]]["id_employe"] == v["id_employe"] for v in verite))
        dernier = max(m["horodatage"] for m in simules)
        # Relancer reprend après le temps métier atteint : rien ne remonte le temps.
        self.assertEqual(generateur.main(["--dossier", str(self.prepare), "--facteur", "0", "--heures", "72"], topics=self.topics), 0)
        nouveaux = [m for _, _, m in self.activites() if m["origine"] == "generateur" and m["id_evenement"] not in par_id]
        self.assertTrue(nouveaux)
        self.assertGreater(min(m["horodatage"] for m in nouveaux), dernier)

    def test_6_anomalies_chacune_a_sa_place(self):
        self.assertEqual(anomalies.main(["--dossier", str(self.prepare), "--types", "tout"], topics=self.topics), 0)
        journal = generateur.outils.lire_csv(self.dossier.journaux / "anomalies_injectees.csv")
        self.assertEqual(len(journal), len(anomalies.TYPES) + 3)  # doublon, conflit et retard partent en deux messages
        cles = {nom: cle for nom, cle in self.coffre().values()}
        connus = set(self.coffre()) - {INCONNU}
        par_position = {(lu.partition, lu.position): lu for lu in kafka.lire(self.topics.activites)}
        vus = set()
        for ligne in journal:
            lu = par_position[int(ligne["kafka_partition"]), int(ligne["kafka_offset"])]
            self.assertEqual(lu.cle.decode(), ligne["kafka_cle"])
            vus.add(ligne["type_anomalie"])
            code = ligne["code_attendu"]
            if code == "cle_absente":
                self.assertNotIn(ligne["kafka_cle"], cles)
            elif code == "dechiffrement_impossible":
                with self.assertRaises(Exception):
                    pseudo.ouvrir(lu.valeur, cles[ligne["kafka_cle"]], ligne["kafka_cle"])
            else:
                clair = pseudo.ouvrir(lu.valeur, cles[ligne["kafka_cle"]], ligne["kafka_cle"])
                if code == "identifiant_invalide":
                    self.assertIsNone(IDENTIFIANT_SILVER.fullmatch(json.loads(clair)["id_evenement"]))
                elif code in ("", "conflit_identifiant", "evenement_tardif"):
                    self.assertEqual(contrat.controler(clair, connus), [], ligne)
                else:
                    self.assertEqual(contrat.controler(clair, connus), [code], ligne)
        self.assertEqual(vus, set(anomalies.TYPES))

    def test_7_effacement(self):
        titulaire = fabrique.postes()["PC-0001"]["id_employe_attribue"]
        nom = self.coffre()[titulaire][0]
        self.assertEqual(effacer.main(["--employe", titulaire, "--demande", "DEM-ESSAI-1"], topics=self.topics), 0)
        self.assertEqual(requete("SELECT count(*) FROM coffre.identites WHERE id_employe = %s", (titulaire,))[0][0], 0)
        registre = requete("SELECT id_demande, employe_pseudo, empreinte_id FROM coffre.effacements")
        self.assertEqual(registre, [("DEM-ESSAI-1", nom, pseudo.empreinte_registre(fabrique.CLE_REGISTRE, titulaire))])
        for table in ("public.employes", "public.habilitations"):
            self.assertEqual(requete(f"SELECT count(*) FROM {table} WHERE id_employe = %s", (titulaire,))[0][0], 0)
        self.assertEqual(requete("SELECT count(*) FROM public.employes WHERE id_responsable = %s", (titulaire,))[0][0], 0)
        etat = {i: json.loads(v) for i, v in kafka.etat_compacte(self.topics.postes).items()}
        siens = [i for i, p in fabrique.postes().items() if p["id_employe_attribue"] == titulaire]
        self.assertTrue(siens)
        self.assertTrue(all(etat[i]["id_employe_attribue"] is None and etat[i]["part_titulaire"] is None for i in siens))
        self.assertNotIn(titulaire, {p["id_employe_attribue"] for p in etat.values()})

        # Relancer ne refait rien ; l'amorçage ne recrée pas la clé ; un inconnu est refusé.
        postes = sum(kafka.fins(self.topics.postes).values())
        self.assertEqual(effacer.main(["--employe", titulaire, "--demande", "DEM-ESSAI-2"], topics=self.topics), 0)
        self.assertEqual(sum(kafka.fins(self.topics.postes).values()), postes)
        self.assertEqual(len(requete("SELECT * FROM coffre.effacements")), 1)
        self.assertEqual(amorcer.main(["--dossier", str(self.prepare), "--attente", "60"], topics=self.topics), 0)
        self.assertNotIn(titulaire, self.coffre())
        self.assertEqual(effacer.main(["--employe", "ZZZ9999", "--demande", "DEM-ESSAI-3"], topics=self.topics), 2)
        # Ses messages déjà dans Kafka ne s'ouvrent plus : sa clé n'existe plus nulle part.
        self.assertNotIn(nom, {n for n, _ in self.coffre().values()})


if __name__ == "__main__":
    print(f"début : {datetime.now():%H:%M:%S}")
    unittest.main(verbosity=2)
