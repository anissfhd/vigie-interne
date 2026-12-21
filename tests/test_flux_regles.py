"""Règles du flux continu qui se testent sans Spark : publication des alertes, positions Kafka, relance après un échec."""
import json
import re
import unittest
from datetime import datetime, timezone
from pathlib import Path

from vigie.traitements import flux

CONTRAT = Path(__file__).resolve().parents[1] / "docs" / "CONTRAT.md"
MOMENT = datetime(2026, 12, 20, 17, 40, 12, 480000, tzinfo=timezone.utc)


def alerte(jour, gravite, motifs, publiee=None, employe="E1", hors_muet=True, numero=None):
    """Ligne de score.recalculer(), dates déjà en texte. `jour` : numéro du jour depuis 1970."""
    return {
        "id_alerte": numero or f"a{employe}{jour}", "employe_pseudo": employe, "jour": "2010-05-03", "numero_jour": jour,
        "premier_signal_le": "2010-05-03T22:14:05", "dernier_signal_le": "2010-05-03T23:01:00", "gravite": gravite,
        "motifs": motifs, "score_max": 0.94, "seuil": 0.81, "nb_signaux": 2, "id_evenement_declencheur": "GEN-1",
        "type_declencheur": "branchement_usb", "poste_declencheur": "Pa41c",
        "explication": json.dumps([{"variable": "rarete_usb", "valeur": 0.98, "texte": "clé USB presque jamais utilisée"}]),
        "version_modele": "3", "origine": "generateur", "recue_le": "2026-12-20T17:40:05.120Z",
        "gravite_publiee": publiee, "hors_muet": hors_muet,
    }


def exemple_du_contrat() -> dict:
    texte = CONTRAT.read_text(encoding="utf-8")
    bloc = re.search(r"Message `alertes.menaces`.*?```json\n(.*?)```", texte, re.S).group(1)
    return json.loads(bloc)


class TestPublication(unittest.TestCase):
    def decider(self, alertes, publiees=None):
        return flux.decider(alertes, publiees if publiees is not None else {}, "v1", horloge=lambda: MOMENT)

    def test_message_aux_champs_du_contrat_dans_le_meme_ordre(self):
        decisions, messages = self.decider([alerte(14732, "elevee", ["score_modele"])])
        self.assertEqual(list(messages[0]), list(exemple_du_contrat()))
        m = messages[0]
        self.assertEqual((m["action"], m["version_variables"], m["emise_le"]), ("ouverture", "v1", "2026-12-20T17:40:12.480Z"))
        self.assertEqual(m["evenement"], {"id_evenement": "GEN-1", "type_evenement": "branchement_usb", "poste": "Pa41c"})
        self.assertEqual(m["explications"][0]["variable"], "rarete_usb")
        self.assertEqual(decisions["aE114732"], {"gravite_publiee": "elevee", "action": "ouverture",
                                                 "emise_ms": int(MOMENT.timestamp() * 1000), "envoye": True})

    def test_ouverture_puis_aggravation_puis_rien(self):
        _, messages = self.decider([alerte(14732, "moyenne", ["usb_sans_habilitation"])])
        self.assertEqual(messages[0]["action"], "ouverture")
        _, messages = self.decider([alerte(14732, "critique", ["score_modele", "usb_sans_habilitation"], publiee="moyenne")])
        self.assertEqual([(m["action"], m["gravite"]) for m in messages], [("aggravation", "critique")])
        decisions, messages = self.decider([alerte(14732, "critique", ["score_modele"], publiee="critique")])
        self.assertEqual((decisions, messages), ({}, []))

    def test_silence_de_sept_jours_compte_aussi_les_alertes_du_meme_lot(self):
        usb = ["usb_sans_habilitation"]
        decisions, messages = self.decider([alerte(100, "moyenne", usb), alerte(102, "moyenne", usb), alerte(109, "moyenne", usb)])
        self.assertEqual([m["id_alerte"] for m in messages], ["aE1100", "aE1109"])  # le 102 se tait : publié le 100
        self.assertNotIn("aE1102", decisions)

    def test_silence_d_apres_les_jours_deja_publies(self):
        usb = ["usb_sans_habilitation"]
        _, messages = self.decider([alerte(105, "moyenne", usb)], {"E1": {"usb_sans_habilitation": [100]}})
        self.assertEqual(messages, [])
        _, messages = self.decider([alerte(107, "moyenne", usb)], {"E1": {"usb_sans_habilitation": [100]}})
        self.assertEqual(len(messages), 1)
        _, messages = self.decider([alerte(105, "elevee", ["score_modele"])], {"E1": {"score_modele": [104]}})
        self.assertEqual(len(messages), 1, "le score du modèle n'est jamais réduit au silence")
        _, messages = self.decider([alerte(105, "moyenne", usb, employe="E2")], {"E1": {"usb_sans_habilitation": [104]}})
        self.assertEqual(len(messages), 1, "le silence est propre à chaque compte")

    def test_demarrage_muet_note_la_publication_sans_envoyer(self):
        decisions, messages = self.decider([alerte(100, "elevee", ["score_modele"], hors_muet=False)])
        self.assertEqual(messages, [])
        self.assertEqual(decisions["aE1100"], {"gravite_publiee": "elevee", "action": None, "emise_ms": None, "envoye": False})
        # Une alerte muette compte pour le silence des jours suivants, comme si elle avait été envoyée.
        usb = ["usb_sans_habilitation"]
        _, messages = self.decider([alerte(100, "moyenne", usb, hors_muet=False), alerte(103, "moyenne", usb)])
        self.assertEqual(messages, [])

    def test_regle_seule_sans_seuil(self):
        a = alerte(100, "moyenne", ["usb_sans_habilitation"])
        a.update(seuil=None, score_max=0.0, explication=None, version_modele="regle")
        _, messages = self.decider([a])
        self.assertEqual((messages[0]["seuil"], messages[0]["explications"], messages[0]["version_modele"]), (None, [], "regle"))

    def test_derniers_jours_avant_le_jour_de_l_alerte(self):
        self.assertEqual(flux.derniers_jours({"a": [3, 9, 12], "b": [12]}, 12), {"a": 9})


class TestPositions(unittest.TestCase):
    def test_aller_retour(self):
        self.assertEqual(flux.partitions({"activites.brutes|2": 7, "activites.brutes|0": 11}), {0: 11, 2: 7})
        self.assertEqual(flux.en_cles({2: 7, 0: 11}), {"activites.brutes|0": 11, "activites.brutes|2": 7})
        self.assertEqual(flux.partitions(None), {})
        with self.assertRaises(ValueError):
            flux.partitions({"activites.brutes|0": 1, "autre|1": 2})

    def test_positions_des_sources_kafka_seulement(self):
        sources = [
            {"description": "KafkaV2[Subscribe[activites.brutes]]", "endOffset": {"activites.brutes": {"1": 40, "0": 12}}},
            {"description": "DeltaSource[s3a://lac/bronze/activites]",
             "endOffset": {"sourceVersion": 1, "reservoirVersion": 5, "index": -1, "isStartingVersion": False}},
            {"description": "KafkaV2[Subscribe[cdc.public.employes]]", "endOffset": json.dumps({"cdc.public.employes": {"0": 3}})},
        ]
        self.assertEqual(flux.positions_kafka(sources),
                         {"activites.brutes|1": 40, "activites.brutes|0": 12, "cdc.public.employes|0": 3})
        self.assertIsNone(flux.positions_kafka(sources[1:2]))
        taux = {"description": "RateStreamV2[numPartitions=2, rowsPerSecond=20]",
                "endOffset": {"0": {"value": 39, "runTimeMs": 1766232000000}}}
        self.assertIsNone(flux.positions_kafka([taux]))

    def test_millisecondes_comme_le_texte(self):
        for micro in (0, 999, 479_999, 480_500, 999_999):
            moment = datetime(2026, 12, 20, 17, 40, 12, micro, tzinfo=timezone.utc)
            texte = flux.texte_reel(moment)
            self.assertEqual(flux.millisecondes(moment) % 1000, int(texte[-4:-1]))
            self.assertEqual(datetime.fromtimestamp(flux.millisecondes(moment) // 1000, timezone.utc), moment.replace(microsecond=0))

    def test_positions_retenues_apres_une_bascule(self):
        lots = {}
        for numero in range(950, 1000):  # ancienne requête « score »
            flux.retenir(lots, numero, {"activites.brutes|0": numero}, 50)
        flux.retenir(lots, 0, {"activites.brutes|0": 2000}, 50)  # nouvelle requête, après la bascule
        flux.retenir(lots, 1, {"activites.brutes|0": 2010}, 50)
        self.assertEqual(len(lots), 50)
        self.assertEqual((lots[0], lots[1]), ({"activites.brutes|0": 2000}, {"activites.brutes|0": 2010}))
        self.assertNotIn(950, lots)
        self.assertIn(999, lots)
        flux.retenir(lots, 999, {"activites.brutes|0": 1}, 50)  # numéro réutilisé : gardé, comme le plus récent
        self.assertEqual(list(lots)[-1], 999)

    def test_message_borne(self):
        self.assertIsNone(flux.court(None))
        self.assertEqual(flux.court("court"), "court")
        long = "debut " + "x" * 10_000 + " cause finale"
        borne = flux.court(long)
        self.assertLessEqual(len(borne), flux.LONGUEUR_MESSAGE)
        self.assertTrue(borne.startswith("debut ") and borne.endswith(" cause finale") and " [...] " in borne)

    def test_ligne_de_lots_flux(self):
        progression = {"id": "q1", "name": "bronze_activites", "batchId": 4, "timestamp": "2026-12-20T17:40:05.120Z",
                       "batchDuration": 812, "numInputRows": 250,
                       "sources": [{"endOffset": {"activites.brutes": {"0": 120}}}]}
        self.assertEqual(flux.ligne_lot(progression, None),
                         ("q1", 4, "bronze_activites", "2026-12-20T17:40:05.120Z", 812, 250, '{"activites.brutes|0": 120}'))
        score = {**progression, "name": "score", "sources": [{"endOffset": {"reservoirVersion": 3}}]}
        suivi = {"positions": {4: {"activites.brutes|0": 99}}}
        self.assertEqual(flux.ligne_lot(score, suivi)[-1], '{"activites.brutes|0": 99}')
        self.assertIsNone(flux.ligne_lot(score, {"positions": {}})[-1])
        self.assertIsNone(flux.ligne_lot({**progression, "name": None}, None))


class TestRelance(unittest.TestCase):
    def test_attente_doublee_et_plafonnee(self):
        self.assertEqual([flux.delai_relance(n) for n in (1, 2, 3, 4, 7, 20)], [5, 10, 20, 40, 300, 300])

    def test_le_compte_repart_apres_un_long_calme(self):
        relance = flux.Relance()
        self.assertEqual(relance.echec(0.0), 5.0)
        self.assertEqual(relance.echec(10.0), 20.0)
        self.assertEqual(relance.echec(30.0), 50.0)
        self.assertEqual(relance.echec(30.0 + flux.CALME_S + 1), 30.0 + flux.CALME_S + 1 + 5.0)

    def test_requetes_en_liste(self):
        self.assertEqual(flux.en_liste(None), [])
        self.assertEqual(flux.en_liste("q"), ["q"])
        self.assertEqual(flux.en_liste(("a", "b")), ["a", "b"])
        self.assertEqual(flux.en_liste({"x": "a"}), ["a"])

    def test_groupes_et_reglage(self):
        self.assertEqual(flux.REQUETES["score"], ("score",))
        self.assertEqual([g for g in flux.GROUPES if flux.Groupe(g).selon_reglage], ["silver", "score"])


if __name__ == "__main__":
    unittest.main()
