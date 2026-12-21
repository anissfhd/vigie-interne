"""Suite exacte des messages d'une alerte : ouverture, aggravation dans un lot suivant du même jour, silence de la règle
seule pendant 7 jours, nouvelle ouverture ensuite ; rechargement du modèle quand supervision.versions_actives change,
même pour la même version ; démarrage muet d'un nouveau point de reprise. Vrai Kafka et vrai PostgreSQL du workflow."""
import json
import shutil
import unittest
from datetime import datetime, timedelta
from pathlib import Path

from commun import lac_temporaire, session

from flux_essais import FauxModele, employe, habilitation, ligne_silver, lire_topic, nouveau_topic, supprimer_topic
from pyspark.sql import functions as F

from vigie.modele import service
from vigie.traitements import commun as c
from vigie.traitements import schemas, score

A, B = "E-essai-flux-A", "E-essai-flux-B"   # A n'a aucun droit USB ; B en a, ce qui date la première décision sur les droits
RECU = datetime(2026, 12, 20, 9, 30, 0)
J1 = datetime(2010, 4, 6)                  # mardi ; 25 journées ouvrées d'historique avant
MOTIF = "essai test_flux_messages"


def historique() -> list[tuple]:
    """(employé, moment, type) : 25 jours ouvrés ordinaires pour A et B, B branchant une clé USB autorisée."""
    jours = [datetime(2010, 3, 1) + timedelta(days=n) for n in range(40)]
    jours = [j for j in jours if j.isoweekday() <= 5][:25]
    lignes = []
    for j in jours:
        lignes += [(A, j.replace(hour=9), "connexion"), (B, j.replace(hour=9, minute=30), "connexion"),
                   (B, j.replace(hour=10), "branchement_usb"), (B, j.replace(hour=10, minute=20), "retrait_usb"),
                   (A, j.replace(hour=17), "deconnexion"), (B, j.replace(hour=17, minute=30), "deconnexion")]
    return lignes


class TestMessages(unittest.TestCase):
    def setUp(self):
        self.dossier = lac_temporaire()
        self.spark = session()
        self.topic = nouveau_topic("essai.flux.messages")
        self.addCleanup(supprimer_topic, self.topic)
        self.addCleanup(c.executer, "analytics", "DELETE FROM supervision.versions_actives WHERE motif = %s", (MOTIF,))
        self.numero = 0
        self.appels = []
        modele = FauxModele(lambda: F.when(F.col("id_evenement").startswith("HAUT"), 0.95).otherwise(0.05))

        def charger(reglage="v1", version=None):
            self.appels.append(version)
            return service.EnService("8" if version == "8" else "7", reglage, 0.8, 0.9, modele)

        d_origine, service.charger = service.charger, charger
        self.addCleanup(setattr, service, "charger", d_origine)
        employes = [employe(A, datetime(2009, 1, 1)), employe(B, datetime(2009, 1, 1))]
        c.ecrire(self.spark.createDataFrame(employes, schemas.TABLES[("silver", "employes")][0]), "silver", "employes")
        droits = [habilitation(B, datetime(2010, 2, 1))]
        c.ecrire(self.spark.createDataFrame(droits, schemas.TABLES[("silver", "habilitations")][0]), "silver", "habilitations")

    def ajouter(self, evenements, identifiant=None):
        lignes = []
        for qui, quand, genre in evenements:
            self.numero += 1
            ligne = ligne_silver(self.numero, qui, quand, genre, RECU)
            if identifiant:
                ligne["id_evenement"] = identifiant
            lignes.append(ligne)
        df = self.spark.createDataFrame(lignes, schemas.TABLES[("silver", "activites")][0]).repartition(1)
        c.ecrire(df, "silver", "activites", mode="append")

    def rattraper(self, muet=None):
        requete = score.requete(self.spark, "v1", declencheur={"availableNow": True}, topic=self.topic, muet=muet or {})
        requete.awaitTermination()
        self.assertIsNone(requete.exception())

    def actions(self):
        return [(m["valeur"]["action"], m["valeur"]["gravite"], m["valeur"]["jour"]) for m in lire_topic(self.topic)]

    def alertes(self):
        return {l["jour"].isoformat(): l for l in c.lire(self.spark, "gold", "alertes_flux").collect()}

    def test_ouverture_aggravation_silence_rechargement_et_demarrage_muet(self):
        # Lot 1 : l'historique, puis une clé USB sans droit le 6 avril à 10 h : ouverture, gravité moyenne.
        self.ajouter([*historique(), (A, J1.replace(hour=10), "branchement_usb")])
        self.rattraper()
        self.assertEqual(self.actions(), [("ouverture", "moyenne", "2010-04-06")])
        premier = lire_topic(self.topic)[0]["valeur"]
        self.assertEqual(premier["motifs"], ["usb_sans_habilitation"])
        self.assertEqual(premier["evenement"]["type_evenement"], "branchement_usb")
        self.assertEqual((premier["horodatage_premier_signal"], premier["nb_signaux"], premier["score_max"], premier["seuil"]),
                         ("2010-04-06T10:00:00", 1, 0.05, 0.8))
        self.assertEqual((premier["recue_le"], premier["origine"], premier["version_variables"]),
                         ("2026-12-20T09:30:00.000Z", "generateur", "v1"))
        self.assertRegex(premier["emise_le"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")

        # Lot 2, même jour à 14 h : score élevé ; deux motifs et un score critique, l'alerte s'aggrave.
        self.ajouter([(A, J1.replace(hour=14), "connexion")], identifiant="HAUT-1")
        self.rattraper()
        self.assertEqual(self.actions()[1:], [("aggravation", "critique", "2010-04-06")])
        second = lire_topic(self.topic)[1]["valeur"]
        self.assertEqual((second["motifs"], second["nb_signaux"], second["score_max"]),
                         (["score_modele", "usb_sans_habilitation"], 2, 0.95))
        self.assertEqual((second["evenement"], second["horodatage_dernier_signal"]), (premier["evenement"], "2010-04-06T14:00:00"))

        # Flux continu : deux jours plus tard, la règle seule se tait ; puis le modèle change ; neuf jours plus tard, la
        # même règle seule rouvre une alerte, notée par le nouveau modèle.
        en_cours = score.requete(self.spark, "v1", declencheur={"processingTime": "1 second"}, topic=self.topic)
        try:
            self.ajouter([(A, (J1 + timedelta(days=2)).replace(hour=10), "branchement_usb")])
            en_cours.processAllAvailable()
            self.assertEqual(len(self.actions()), 2)
            c.executer("analytics", "INSERT INTO supervision.versions_actives (domaine, version, motif) VALUES ('modele', '8', %s)",
                       (MOTIF,))
            self.ajouter([(A, (J1 + timedelta(days=9)).replace(hour=10), "branchement_usb")])
            en_cours.processAllAvailable()
        finally:
            en_cours.stop()
        self.assertIsNone(en_cours.exception())
        self.assertEqual(self.actions()[2:], [("ouverture", "moyenne", "2010-04-15")])
        self.assertEqual(lire_topic(self.topic)[2]["valeur"]["version_modele"], "8")
        self.assertEqual(self.appels[-2:], ["regle", "8"], "modèle rechargé au lot qui suit le changement")
        versions = {l["kafka_offset"]: l["version_modele"] for l in c.lire(self.spark, "gold", "scores_flux").collect()}
        self.assertEqual((versions[self.numero - 1], versions[self.numero]), ("7", "8"))

        alertes = self.alertes()
        self.assertEqual({j: (a["gravite"], a["gravite_publiee"], a["action"]) for j, a in alertes.items()}, {
            "2010-04-06": ("critique", "critique", "aggravation"),
            "2010-04-08": ("moyenne", None, None),
            "2010-04-15": ("moyenne", "moyenne", "ouverture"),
        })
        self.assertIsNotNone(alertes["2010-04-06"]["emise_le"])

        # Nouveau point de reprise, alertes oubliées, démarrage muet jusqu'aux positions déjà traitées : tout est
        # recalculé et noté publié, mais aucun message ne repart.
        point = Path(c.point_reprise("score"))
        positions = json.loads((point / score.POSITIONS).read_text())
        shutil.rmtree(point)
        vide = self.spark.createDataFrame([], schemas.TABLES[("gold", "alertes_flux")][0])
        c.ecrire(vide, "gold", "alertes_flux")  # table vidée, pas supprimée : Delta garde en mémoire le journal de la table
        self.rattraper(muet=positions)
        self.assertEqual(len(self.actions()), 3)
        alertes = self.alertes()
        self.assertEqual({j: (a["gravite_publiee"], a["action"], a["emise_le"]) for j, a in alertes.items()}, {
            "2010-04-06": ("critique", None, None),
            "2010-04-08": (None, None, None),
            "2010-04-15": ("moyenne", None, None),
        })
        scores = c.lire(self.spark, "gold", "scores_flux")
        self.assertEqual((scores.count(), scores.select("id_evenement").distinct().count()), (self.numero, self.numero))

    def test_nouvelle_ligne_de_la_meme_version_rechargee(self):
        """Une décision qui garde la règle simple écrit de nouveau ('modele', 'regle') : la règle prend alors les seuils
        de la session décidée, et le flux doit la relire comme la notation par lot, sans que la version change."""
        lot = score.Lot("v1", score.Amorce("essai", {}, {}, "2026-12-21T00:00:00"), self.topic, self.dossier)
        version = c.version_active("modele")
        lot._modele()
        lot._modele()
        self.assertEqual(self.appels, [version], "relu une seule fois tant que la ligne ne change pas")
        c.executer("analytics", "INSERT INTO supervision.versions_actives (domaine, version, motif) VALUES ('modele', %s, %s)",
                   (version, MOTIF))
        lot._modele()
        lot._modele()
        self.assertEqual(self.appels, [version, version], "relu au lot qui suit la nouvelle ligne")


if __name__ == "__main__":
    unittest.main(exit=True, verbosity=2)
