"""Exportateur Prometheus : calcul des métriques avec une fausse base et un faux Kafka (sans réseau ni conteneur)."""
import json
import unittest
from datetime import datetime, timezone

from vigie.restitution import exportateur as ex

try:
    import prometheus_client
except ImportError:  # absent du job « python » de la CI : seule l'exposition texte est alors sautée
    prometheus_client = None

T0 = 1_766_000_000.0  # une date quelconque, en secondes


def lignes_pg(**changees):
    """Résultats de REQUETES_PG pour un petit état de la plateforme."""
    lignes = {
        "flux_etat": [("score", "actif", T0), ("bronze_activites", "arrete", T0 - 3600), ("bronze_cdc", "erreur", None)],
        "lignes_flux": [("score", 120.0), ("bronze_activites", 400.0)],
        "dernier_lot": [("score", 1500), ("bronze_activites", None)],
        "positions": [("score", {"activites.brutes|0": 100, "activites.brutes|1": 5}),
                      ("bronze_cdc", '{"cdc.public.employes|0": 7}')],
        "bilans": [("activites", "v1", 980.0, 15.0, 5.0, 0.0)],
        "rejets": [("activites", "employe_connu", "majeure", "v1", 12.0)],
        "verdicts": [("v1", "conforme"), ("v2", "code_futur")],
        "ecritures": [("gold", "fait_alertes", T0 - 60), ("silver", "activites", None)],
        "publications": [("alertes", T0 - 120)],
    }
    lignes.update(changees)
    return lignes


class FauxCurseur:
    def __init__(self, connexion):
        self.connexion, self.resultat = connexion, None

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def execute(self, sql, parametres=None):
        self.connexion.requetes.append(sql)
        if self.connexion.panne:
            raise RuntimeError("connexion perdue")
        if sql == ex.REQUETE_CDC:
            self.resultat = self.connexion.cdc
        else:
            nom = next(n for n, texte in ex.REQUETES_PG.items() if texte == sql)
            self.resultat = self.connexion.lignes[nom]

    def fetchall(self):
        return self.resultat


class FausseConnexion:
    def __init__(self, lignes=None, cdc=(("debezium_rh", 2048.0),), panne=False):
        self.lignes, self.cdc, self.panne = lignes or lignes_pg(), list(cdc), panne
        self.requetes, self.closed = [], 0

    def cursor(self):
        return FauxCurseur(self)

    def close(self):
        self.closed = 1


class FauxKafka:
    """Mêmes méthodes que SourceKafka ; les messages d'alerte sont donnés tels que confluent_kafka les rendrait."""
    topic_alertes = ex.TOPIC_ALERTES

    def __init__(self, bornes=None, messages=(), present=True, panne=False):
        self._bornes = bornes if bornes is not None else {"activites.brutes": {0: (0, 130), 1: (0, 5)},
                                                          ex.TOPIC_ALERTES: {0: (0, len(messages))}}
        self.messages, self._present, self.panne = list(messages), present, panne

    def present(self):
        return self._present

    def bornes(self, topics=None):
        if self.panne:
            raise RuntimeError("courtier injoignable")
        return self._bornes

    def avancer(self, lecteur, budget, bornes=None):
        debut = lecteur.positions.get(0, 0)
        for valeur, horodatage in self.messages[debut:]:
            lecteur.lire(valeur, horodatage)
        lecteur.positions[0] = len(self.messages)
        return True


def alerte(gravite="critique", action="ouverture", origine="generateur", recue_le="2026-12-20T17:40:05.120Z"):
    return json.dumps({"version_schema": 1, "id_alerte": "a1", "action": action, "gravite": gravite, "origine": origine,
                       "recue_le": recue_le, "employe_pseudo": "p" * 64}).encode()


def ms(texte):
    return int(datetime.fromisoformat(texte.replace("Z", "+00:00")).timestamp() * 1000)


def valeurs(familles, nom):
    return {etiquettes: valeur for f in familles if f.nom == nom for etiquettes, valeur in f.echantillons}


class TestFamillesPostgres(unittest.TestCase):
    def test_flux(self):
        familles = ex.familles_postgres(lignes_pg())
        self.assertEqual(valeurs(familles, "vigie_flux_attendu"),
                         {("score",): 1.0, ("bronze_activites",): 0.0, ("bronze_cdc",): 1.0})  # erreur : toujours attendu
        self.assertEqual(valeurs(familles, "vigie_flux_battement_timestamp_seconds"),
                         {("score",): T0, ("bronze_activites",): T0 - 3600})  # battement NULL : pas d'échantillon
        self.assertEqual(valeurs(familles, "vigie_flux_lignes_total"), {("score",): 120.0, ("bronze_activites",): 400.0})
        self.assertEqual(valeurs(familles, "vigie_flux_duree_lot_seconds"), {("score",): 1.5})

    def test_qualite_et_porte(self):
        familles = ex.familles_postgres(lignes_pg())
        self.assertEqual(valeurs(familles, "vigie_qualite_lignes_total"), {
            ("activites", "valide", "v1"): 980.0, ("activites", "quarantaine", "v1"): 15.0,
            ("activites", "doublon", "v1"): 5.0, ("activites", "efface", "v1"): 0.0})
        self.assertEqual(valeurs(familles, "vigie_qualite_rejets_total"),
                         {("activites", "employe_connu", "majeure", "v1"): 12.0})
        verdicts = valeurs(familles, "vigie_porte_qualite_verdict")
        self.assertEqual(sum(v for (reglage, _), v in verdicts.items() if reglage == "v1"), 1.0)
        self.assertEqual(verdicts[("v1", "conforme")], 1.0)
        self.assertEqual(len([1 for reglage, _ in verdicts if reglage == "v1"]), len(ex.CODES_VERDICT))
        self.assertEqual(verdicts[("v2", "code_futur")], 1.0)  # un code inconnu reste visible, il n'est pas perdu

    def test_fraicheur(self):
        familles = ex.familles_postgres(lignes_pg())
        self.assertEqual(valeurs(familles, "vigie_table_ecriture_timestamp_seconds"), {("gold", "fait_alertes"): T0 - 60})
        self.assertEqual(valeurs(familles, "vigie_publication_timestamp_seconds"), {("alertes",): T0 - 120})
        self.assertEqual(valeurs(ex.familles_cdc([("debezium_rh", 2048.0)]), "vigie_cdc_retard_bytes"),
                         {("debezium_rh",): 2048.0})


class TestRetard(unittest.TestCase):
    def test_positions(self):
        positions = ex.positions_des_flux(lignes_pg()["positions"])
        self.assertEqual(positions["score"], {("activites.brutes", 0): 100, ("activites.brutes", 1): 5})
        self.assertEqual(positions["bronze_cdc"], {("cdc.public.employes", 0): 7})  # JSON en texte accepté

    def test_somme_par_partition(self):
        bornes = {"activites.brutes": {0: (0, 130), 1: (0, 5), 2: (10, 30)}, "cdc.public.employes": {0: (0, 9)}}
        positions = {"score": {("activites.brutes", 0): 100, ("activites.brutes", 1): 9},
                     "bronze_cdc": {("cdc.public.employes", 0): 7}}
        retard = valeurs([ex.retards(bornes, positions, {"score", "bronze_cdc", "silver_rh"})], "vigie_flux_retard_messages")
        # partition 0 : 30 ; partition 1 déjà lue au-delà de la fin : 0 ; partition 2 jamais lue : depuis le premier offset
        self.assertEqual(retard[("score", "activites.brutes")], 30 + 0 + 20)
        self.assertEqual(retard[("bronze_cdc", "cdc.public.employes")], 2)
        self.assertNotIn(("bronze_cdc", "cdc.public.habilitations"), retard)  # topic absent : retard inconnu
        self.assertFalse([cle for cle in retard if cle[0] == "silver_rh"])     # flux qui lit Delta : pas de retard Kafka

    def test_flux_inconnu_suit_ses_positions(self):
        retard = ex.retards({"autre.topic": {0: (0, 8)}}, {"nouveau": {("autre.topic", 0): 3}}, {"nouveau"})
        self.assertEqual(valeurs([retard], "vigie_flux_retard_messages"), {("nouveau", "autre.topic"): 5.0})

    def test_messages_total(self):
        self.assertEqual(valeurs(ex.familles_kafka({"activites.brutes": {0: (0, 130), 1: (2, 5)}}),
                                 "vigie_kafka_messages_total"), {("activites.brutes",): 135.0})


class TestAlertes(unittest.TestCase):
    def test_compteurs_et_latence(self):
        lecteur = ex.LecteurAlertes()
        recue = "2026-12-20T17:40:05.120Z"
        lecteur.lire(alerte(recue_le=recue), (2, ms(recue) + 3500))
        lecteur.lire(alerte(action="aggravation", recue_le=recue), (2, ms(recue) + 45000))
        lecteur.lire(alerte(gravite="moyenne", origine="rejeu", recue_le=recue), (1, ms(recue) - 1000))  # horloge en avance
        lecteur.lire(alerte(recue_le=recue), (0, -1))  # pas de date Kafka : comptée, sans latence
        familles = lecteur.familles()
        self.assertEqual(valeurs(familles, "vigie_alertes_total"), {
            ("critique", "ouverture", "generateur"): 2.0, ("critique", "aggravation", "generateur"): 1.0,
            ("moyenne", "ouverture", "rejeu"): 1.0})
        latences = valeurs(familles, "vigie_latence_alerte_seconds")
        generateur, rejeu = latences[("generateur",)], latences[("rejeu",)]
        self.assertEqual(generateur.nombre, 2)
        self.assertAlmostEqual(generateur.somme, 48.5, places=3)
        self.assertEqual(dict(generateur.seaux_cumules())["5.0"], 1)
        self.assertEqual(dict(generateur.seaux_cumules())["60.0"], 2)
        self.assertEqual(rejeu.somme, 0.0)  # jamais de latence négative

    def test_messages_illisibles(self):
        lecteur = ex.LecteurAlertes()
        for valeur in (b"{pas du json", b"[]", json.dumps({"gravite": "critique"}).encode(), alerte(gravite="extreme"),
                       alerte(recue_le="hier"), None):
            lecteur.lire(valeur, (2, 1))
        self.assertEqual(valeurs(lecteur.familles(), "vigie_alertes_illisibles_total"), {(): 6.0})
        self.assertFalse(valeurs(lecteur.familles(), "vigie_alertes_total"))

    def test_date_sans_fuseau_en_utc(self):
        self.assertEqual(ex.instant("2026-12-20T17:40:05"), datetime(2026, 12, 20, 17, 40, 5, tzinfo=timezone.utc).timestamp())

    def test_histogramme_cumule(self):
        h = ex.Histogramme()
        for v in (0.5, 1.0, 7.0, 400.0, 9000.0):
            h.observer(v)
        seaux = dict(h.seaux_cumules())
        self.assertEqual((seaux["1.0"], seaux["5.0"], seaux["10.0"], seaux["300.0"], seaux["600.0"], seaux["+Inf"]),
                         (2, 2, 3, 3, 4, 5))
        self.assertEqual(seaux["7200.0"], 4)  # dernier seau fini : au-delà de 2 h, seulement +Inf


class TestCollecte(unittest.TestCase):
    def exportateur(self, connexion=None, kafka=None):
        self.connexions = []

        def connecter():
            c = connexion if connexion is not None else FausseConnexion()
            self.connexions.append(c)
            return c

        return ex.Exportateur(ex.SourcePostgres(connecter), kafka)

    def test_tout_va_bien(self):
        recue = "2026-12-20T17:40:05.120Z"
        e = self.exportateur(kafka=FauxKafka(messages=[(alerte(recue_le=recue), (2, ms(recue) + 2000))]))
        familles = e.collecter()
        self.assertEqual(valeurs(familles, "vigie_collecte_ok"),
                         {("postgres",): 1.0, ("cdc",): 1.0, ("kafka",): 1.0, ("alertes",): 1.0})
        # bronze_activites n'a encore noté aucune position : tout le topic compte comme retard (135 messages)
        self.assertEqual(valeurs(familles, "vigie_flux_retard_messages"),
                         {("score", "activites.brutes"): 30.0, ("bronze_activites", "activites.brutes"): 135.0})
        self.assertEqual(valeurs(familles, "vigie_alertes_total"), {("critique", "ouverture", "generateur"): 1.0})
        self.assertTrue(all(f.nom in ex.METRIQUES for f in familles))
        self.assertTrue(all(f.echantillons for f in familles))  # aucune famille vide n'est publiée
        self.assertEqual(len(e.collecter()), len(familles))      # une seconde collecte ne recompte pas les alertes
        self.assertEqual(valeurs(e.collecter(), "vigie_alertes_total"), {("critique", "ouverture", "generateur"): 1.0})

    def test_base_en_panne(self):
        e = self.exportateur(connexion=FausseConnexion(panne=True), kafka=FauxKafka())
        familles = e.collecter()
        noms = {f.nom for f in familles}
        self.assertEqual(valeurs(familles, "vigie_collecte_ok"),
                         {("postgres",): 0.0, ("cdc",): 0.0, ("kafka",): 1.0, ("alertes",): 1.0})
        self.assertFalse(noms & {"vigie_flux_attendu", "vigie_flux_retard_messages", "vigie_cdc_retard_bytes"})
        self.assertIn("vigie_kafka_messages_total", noms)
        self.assertEqual(self.connexions[0].closed, 1)  # connexion fermée, refaite à la collecte suivante
        e.collecter()
        self.assertEqual(len(self.connexions), 2)

    def test_kafka_absent_du_groupe(self):
        familles = self.exportateur(kafka=FauxKafka(present=False)).collecter()
        self.assertEqual(valeurs(familles, "vigie_collecte_ok"), {("postgres",): 1.0, ("cdc",): 1.0})
        self.assertNotIn("vigie_kafka_messages_total", {f.nom for f in familles})

    def test_kafka_en_panne(self):
        familles = self.exportateur(kafka=FauxKafka(panne=True)).collecter()
        self.assertEqual(valeurs(familles, "vigie_collecte_ok")[("kafka",)], 0.0)
        self.assertEqual(valeurs(familles, "vigie_collecte_ok")[("alertes",)], 0.0)
        self.assertIn("vigie_flux_attendu", {f.nom for f in familles})  # PostgreSQL reste publié

    def test_requete_de_retard_cdc_refusee(self):
        class SansDroit(FausseConnexion):
            def cursor(self):
                curseur = FauxCurseur(self)
                origine = curseur.execute

                def execute(sql, parametres=None):
                    if sql == ex.REQUETE_CDC:
                        raise PermissionError("droit refusé")
                    origine(sql, parametres)

                curseur.execute = execute
                return curseur

        familles = self.exportateur(connexion=SansDroit()).collecter()
        self.assertEqual(valeurs(familles, "vigie_collecte_ok"), {("postgres",): 1.0, ("cdc",): 0.0})


class TestCatalogue(unittest.TestCase):
    def test_noms(self):
        for nom, (genre, etiquettes, aide) in ex.METRIQUES.items():
            self.assertRegex(nom, r"^vigie_[a-z0-9_]+$")
            self.assertIn(genre, ("gauge", "counter", "histogram"))
            self.assertEqual(nom.endswith("_total"), genre == "counter", nom)
            self.assertTrue(aide)
            self.assertNotIn("le", etiquettes)

    def test_hote_resolu(self):
        self.assertFalse(ex.hote_resolu("service-qui-n-existe-pas.invalid:9092"))
        self.assertTrue(ex.hote_resolu("127.0.0.1:9092"))


@unittest.skipIf(prometheus_client is None, "prometheus_client absent")
class TestExposition(unittest.TestCase):
    def test_texte(self):
        from prometheus_client import CollectorRegistry, generate_latest

        recue = "2026-12-20T17:40:05.120Z"
        registre = CollectorRegistry()
        exportateur = ex.Exportateur(ex.SourcePostgres(FausseConnexion),
                                     FauxKafka(messages=[(alerte(recue_le=recue), (2, ms(recue) + 2000))]))
        registre.register(ex.Collecteur(exportateur))
        texte = generate_latest(registre).decode()
        self.assertIn('vigie_flux_attendu{flux="score"} 1.0', texte)
        self.assertIn('vigie_qualite_lignes_total{issue="quarantaine",reglage="v1",source="activites"} 15.0', texte)
        self.assertIn('vigie_latence_alerte_seconds_bucket{le="2.0",origine="generateur"} 1.0', texte)
        self.assertIn('vigie_latence_alerte_seconds_count{origine="generateur"} 1.0', texte)
        self.assertIn('vigie_alertes_illisibles_total 0.0', texte)
        self.assertIn('vigie_collecte_ok{source="alertes"} 1.0', texte)
        self.assertIn("# TYPE vigie_kafka_messages_total counter", texte)


if __name__ == "__main__":
    unittest.main()
