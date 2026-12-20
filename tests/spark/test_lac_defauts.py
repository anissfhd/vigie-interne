"""Silver face aux messages défectueux : motifs de quarantaine, avertissements, retard, bilan, employé effacé, second
passage, et panne entre l'écriture des tables et le point de reprise (le lot rejoué ne crée aucun doublon)."""
import datetime as d
import hashlib
import json
import os
import shutil
import unittest
from collections import Counter
from unittest import mock

from commun import fabrique, lac_temporaire, remplir_coffre, session
from test_lac_commun import (CLE_INCONNU, ID_INCONNU, IGNORER_ACTIVITES, IGNORER_POSTES, ajouter_inconnu, bilans, comparer,
                             ecrire_bronze, effacer, executer, maintenant_pg, messages_activites, messages_cdc, messages_postes,
                             nettoyer_supervision, reference, restaurer_coffre, sceller, suppressions_de)

from vigie import pseudo
from vigie.sources import contrat
from vigie.traitements import commun, silver

N = 400                       # premiers messages du jeu d'essai, suivis des lignes défectueuses
CLE_ABSENTE = "E" + "f" * 20  # pseudonyme bien formé, absent du coffre comme du registre
GARDEES = ("evenement_tardif", "extension_inconnue")


def decaler(horodatage: str, secondes: int) -> str:
    return (d.datetime.fromisoformat(horodatage) + d.timedelta(seconds=secondes)).strftime("%Y-%m-%dT%H:%M:%S")


def scenario():
    """Messages de Bronze et résultat attendu de chaque ligne ajoutée. X : employé effacé ; base : dernier message de Y."""
    premiers = list(fabrique.messages()[:N])
    compte = Counter(m["id_employe"] for m in premiers)
    x = min((n, e) for e, n in compte.items() if n >= 2 and e != premiers[-1]["id_employe"])[1]
    base = next(m for m in reversed(premiers) if m["id_employe"] != x)
    y = base["id_employe"]
    autre_cle = hashlib.sha256(b"vigie-essai|mauvaise-cle").digest()
    pseudo_y = fabrique.pseudo_de(y)

    def variante(**champs):
        m = dict(base, **champs)
        return {k: v for k, v in m.items() if v is not ...}

    connexion = dict(base, journal="connexions", type_evenement="connexion", fichier=None)
    copie = dict(base, journal="fichiers", type_evenement="copie_fichier",
                 fichier={"extension": "txt", "type_reel": "texte", "extension_coherente": True, "nb_mots": 3})
    horloge = base["horodatage"]  # plus grande date valide de la partition de Y avant les lignes ajoutées
    # (libellé, clé Kafka et valeur, attendu) ; attendu : motifs de quarantaine, "doublon" ou avertissements gardés
    lignes = [
        ("cle_absente", (CLE_ABSENTE, pseudo.sceller(contrat.encoder(base), autre_cle, CLE_ABSENTE)), ["cle_absente"]),
        ("mauvaise_cle", (pseudo_y, pseudo.sceller(contrat.encoder(base), autre_cle, pseudo_y)), ["dechiffrement_impossible"]),
        ("octets_abimes", (pseudo_y, hashlib.sha512(b"abime").digest()), ["dechiffrement_impossible"]),
        ("json_tronque", sceller(contrat.encoder(base)[:60], y), ["json_illisible"]),
        ("sans_identifiant", sceller(variante(id_evenement=...), y), ["champ_absent"]),
        ("identifiant_invalide", sceller(variante(id_evenement="BAD-0001"), y), ["identifiant_invalide"]),
        ("employe_invalide", sceller(variante(id_evenement="GEN-" + "1" * 20, id_employe="?12"), ID_INCONNU), ["employe_invalide"]),
        ("employe_inconnu", sceller(variante(id_evenement="GEN-" + "2" * 20, id_employe="ZZZ9999"), ID_INCONNU), ["employe_inconnu"]),
        ("poste_invalide", sceller(variante(id_evenement="GEN-" + "3" * 20, id_poste="POSTE-12"), y), ["poste_invalide"]),
        ("horodatage_invalide", sceller(dict(connexion, id_evenement="GEN-" + "4" * 20, horodatage="2011-02-30T25:61:00"), y),
         ["horodatage_invalide"]),
        ("hors_periode", sceller(variante(id_evenement="GEN-" + "5" * 20, horodatage="2099-01-01T00:00:00"), y),
         ["horodatage_hors_periode"]),
        ("type_inconnu", sceller(variante(id_evenement="GEN-" + "6" * 20, type_evenement="teleportation"), y), ["type_inconnu"]),
        ("journal_incoherent", sceller(dict(connexion, id_evenement="GEN-" + "7" * 20, journal="usb"), y), ["journal_incoherent"]),
        ("fichier_absent", sceller(dict(copie, id_evenement="GEN-" + "8" * 20, fichier=None), y), ["fichier_incoherent"]),
        ("doublon", sceller(base, y), "doublon"),
        ("conflit", sceller(variante(horodatage=decaler(base["horodatage"], 1)), y), ["conflit_identifiant"]),
        ("tardif", sceller(dict(connexion, id_evenement="GEN-" + "9" * 20, horodatage=decaler(horloge, -7200)), y), ["evenement_tardif"]),
        ("extension_inconnue", sceller(dict(copie, id_evenement="GEN-" + "A" * 20, horodatage=horloge,
                                            fichier={"extension": "xyz", "type_reel": "texte", "extension_coherente": False,
                                                     "nb_mots": 3}), y), ["extension_inconnue"]),
    ]
    scelles = [sceller(m, m["id_employe"]) for m in premiers] + [cle_valeur for _, cle_valeur, _ in lignes]
    activites = messages_activites(scelles)
    ajoutees = {libelle: (m, attendu) for (libelle, _, attendu), m in zip(lignes, activites[N:])}
    return {"x": x, "y": y, "base": base, "premiers": premiers, "activites": activites, "ajoutees": ajoutees,
            "cdc": messages_cdc(suppressions=suppressions_de(x)), "postes": messages_postes()}


def construire(spark, s) -> None:
    remplir_coffre()
    ajouter_inconnu()
    effacer(s["x"])
    ecrire_bronze(spark, "activites", s["activites"])
    ecrire_bronze(spark, "cdc_rh", s["cdc"])
    ecrire_bronze(spark, "postes", s["postes"])


class TestDefauts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = session()
        cls.debut = maintenant_pg()
        cls.addClassCleanup(nettoyer_supervision, cls.debut)
        cls.addClassCleanup(restaurer_coffre)
        cls.s = scenario()
        cls.pseudo_x = fabrique.pseudo_de(cls.s["x"])
        cls.dossier = lac_temporaire()
        cls.addClassCleanup(shutil.rmtree, cls.dossier, True)
        construire(cls.spark, cls.s)
        cls.sortie = silver.main(["--reglage", "v1"])
        cls.lignes = {(r["kafka_partition"], r["kafka_offset"]): r.asDict()
                      for r in commun.lire(cls.spark, "silver", "activites").collect()}
        cls.quarantaine = {(r["kafka_partition"], r["kafka_offset"]): r.asDict()
                           for r in commun.lire(cls.spark, "silver", "quarantaine").collect()}

    def position(self, libelle):
        m, attendu = self.s["ajoutees"][libelle]
        return (m["kafka_partition"], m["kafka_offset"]), attendu

    def nb_effaces(self):
        return sum(m["id_employe"] == self.s["x"] for m in self.s["premiers"])

    def test_a_sortie(self):
        self.assertEqual(self.sortie, 0)

    def test_motifs_de_quarantaine(self):
        attendus = {libelle: attendu for libelle, (_, attendu) in self.s["ajoutees"].items()
                    if attendu != "doublon" and attendu[0] not in GARDEES}
        self.assertEqual(len(attendus), 15)
        for libelle, motifs in attendus.items():
            with self.subTest(libelle=libelle):
                position, _ = self.position(libelle)
                self.assertIn(position, self.quarantaine)
                self.assertEqual(self.quarantaine[position]["motifs"], motifs)
                self.assertEqual(self.quarantaine[position]["source"], "activites")
                self.assertNotIn(position, self.lignes)
        self.assertEqual(len(self.quarantaine), 15)
        self.assertNotIn(self.position("doublon")[0], self.quarantaine)  # même identifiant, même contenu : ignoré sans bruit
        self.assertNotIn(self.position("doublon")[0], self.lignes)

    def test_contenu_de_la_quarantaine(self):
        q = self.quarantaine
        date_fausse = q[self.position("horodatage_invalide")[0]]
        self.assertEqual(date_fausse["valeurs_fautives"], {"version": "1", "journal": "connexions", "type_evenement": "connexion",
                                                           "horodatage": "2011-02-30T25:61:00"})
        self.assertEqual(date_fausse["id_evenement"], "GEN-" + "4" * 20)
        self.assertEqual(date_fausse["employe_pseudo"], fabrique.pseudo_de(self.s["y"]))
        for illisible in ("cle_absente", "mauvaise_cle", "octets_abimes", "json_tronque"):
            with self.subTest(libelle=illisible):  # rien du message en clair quand il n'a pas pu être lu
                ligne = q[self.position(illisible)[0]]
                self.assertEqual((ligne["valeurs_fautives"], ligne["id_evenement"], ligne["journal"]), (None, None, None))
        self.assertEqual(q[self.position("cle_absente")[0]]["employe_pseudo"], CLE_ABSENTE)
        inconnu = q[self.position("employe_inconnu")[0]]
        self.assertEqual(inconnu["employe_pseudo"], pseudo.PSEUDO_INCONNU)
        texte = json.dumps([sorted(map(str, ligne.values())) for ligne in q.values()])
        for clair in ("ZZZ9999", self.s["y"], self.s["base"]["id_poste"]):
            self.assertNotIn(clair, texte)  # jamais d'identifiant d'employé ou de poste en clair

    def test_memes_codes_que_le_controle_des_sources(self):
        """Pour chaque message lisible, Silver et contrat.controler rendent les mêmes codes. Seul identifiant_invalide est
        propre à Silver : le contrôle des sources ne lit pas le format de l'identifiant."""
        connus = set(fabrique.coffre())
        for libelle in ("json_tronque", "sans_identifiant", "identifiant_invalide", "employe_invalide", "employe_inconnu",
                        "poste_invalide", "horodatage_invalide", "hors_periode", "type_inconnu", "journal_incoherent",
                        "fichier_absent"):
            with self.subTest(libelle=libelle):
                m, _ = self.s["ajoutees"][libelle]
                cle = next((k for p, k in fabrique.coffre().values() if p == m["kafka_cle"]), CLE_INCONNU)
                clair = pseudo.ouvrir(m["valeur"], cle, m["kafka_cle"])
                codes = contrat.controler(clair, connus)
                motifs = self.quarantaine[(m["kafka_partition"], m["kafka_offset"])]["motifs"]
                if libelle == "identifiant_invalide":
                    self.assertEqual((codes, motifs), ([], ["identifiant_invalide"]))
                else:
                    self.assertEqual(motifs, codes)

    def test_lignes_gardees_avec_avertissement(self):
        tardif = self.lignes[self.position("tardif")[0]]
        self.assertEqual((tardif["avertissements"], tardif["retard_s"]), (["evenement_tardif"], 7200))
        extension = self.lignes[self.position("extension_inconnue")[0]]
        self.assertEqual((extension["avertissements"], extension["retard_s"], extension["extension"]), (["extension_inconnue"], 0, "xyz"))
        self.assertEqual(sum(1 for r in self.lignes.values() if r["avertissements"]), 2)

    def test_lignes_valides_identiques_a_la_reference(self):
        gardees = {self.s["ajoutees"][l][0]["kafka_offset"] for l in ("tardif", "extension_inconnue")}
        partition_y = fabrique.partition(fabrique.pseudo_de(self.s["y"]))
        obtenu = commun.lire(self.spark, "silver", "activites").where(
            f"NOT (kafka_partition = {partition_y} AND kafka_offset IN ({', '.join(map(str, sorted(gardees)))}))")
        attendu = [r for r in fabrique.silver_activites("v1")[:N] if r["employe_pseudo"] != self.pseudo_x]
        comparer(self, obtenu, reference(self.spark, "activites", lignes=attendu), IGNORER_ACTIVITES, "silver.activites")

    def test_employe_efface_partout(self):
        for table in ("activites", "employes", "habilitations"):
            self.assertEqual(commun.lire(self.spark, "silver", table).where(f"employe_pseudo = '{self.pseudo_x}'").count(), 0, table)
        for table in ("employes", "habilitations"):
            attendu = [r for r in fabrique.SILVER[table]() if r["employe_pseudo"] != self.pseudo_x]
            comparer(self, commun.lire(self.spark, "silver", table), reference(self.spark, table, lignes=attendu), nom=table)
        postes = [dict(p, titulaire_pseudo=None) if p["titulaire_pseudo"] == self.pseudo_x else p for p in fabrique.silver_postes()]
        comparer(self, commun.lire(self.spark, "silver", "postes"), reference(self.spark, "postes", lignes=postes), IGNORER_POSTES, "postes")

    def test_bilans(self):
        lots = {b["source"]: b for b in bilans(self.debut, "v1") if b["id_lot"] == 0}
        e = self.nb_effaces()
        a = lots["activites"]
        self.assertEqual((a["nb_lus"], a["nb_valides"], a["nb_quarantaine"], a["nb_doublons"], a["nb_effaces"], a["nb_tardifs"]),
                         (N + 18, N - e + 2, 15, 1, e, 1))
        self.assertEqual(a["nb_lus"], a["nb_valides"] + a["nb_quarantaine"] + a["nb_doublons"] + a["nb_effaces"])
        suppressions = Counter(t for t, _ in suppressions_de(self.s["x"]))
        for source in ("employes", "habilitations"):
            with self.subTest(source=source):
                changements = [c for c in fabrique.changements() if c["table"] == source]
                du_x = sum(c["valeurs"]["id_employe"] == self.s["x"] for c in changements) + suppressions[source]
                b = lots[source]
                self.assertEqual((b["nb_lus"], b["nb_valides"], b["nb_quarantaine"], b["nb_doublons"], b["nb_effaces"]),
                                 (len(changements) + suppressions[source], len(changements) - du_x + suppressions[source], 0, 0, du_x))
        controles = dict(((regle, (n, rejets)) for regle, n, rejets in executer(
            "analytics", "SELECT c.regle, c.nb_controles, c.nb_rejets FROM supervision.controles_qualite c "
                         "JOIN supervision.bilans_lots b USING (id_requete, id_lot, source) "
                         "WHERE b.ecrit_le >= %s AND b.source = 'activites' AND b.id_lot = 0", (self.debut,))))
        self.assertEqual(controles["cle_absente"], (N + 18 - e, 1))  # toujours : toutes les lignes non effacées
        self.assertEqual(controles["dechiffrement_impossible"], (N + 18 - e - 1, 2))
        self.assertEqual(controles["conflit_identifiant"][1], 1)
        self.assertEqual(controles["evenement_tardif"], (N - e + 2, 1))

    def test_b_second_passage_sans_ecriture(self):
        tables = ("activites", "quarantaine", "employes", "habilitations", "postes")
        avant = {t: commun.version_actuelle(self.spark, "silver", t) for t in tables}
        self.assertEqual(silver.main(["--reglage", "v1"]), 0)
        self.assertEqual({t: commun.version_actuelle(self.spark, "silver", t) for t in tables}, avant)
        self.assertEqual(sorted(b["source"] for b in bilans(self.debut, "v1") if b["id_lot"] == -1),
                         ["activites", "employes", "habilitations", "postes"])

    def test_z_panne_entre_ecriture_et_point_de_reprise(self):
        """La panne survient après l'écriture de la quarantaine et des activités, avant le bilan et le point de reprise :
        Spark rejoue le lot au démarrage suivant. Aucune ligne ne doit être écrite deux fois. Essai lancé en dernier."""
        anciens = {nom: os.environ[nom] for nom in ("VIGIE_LAC", "VIGIE_POINTS", "VIGIE_PREUVES")}
        self.addCleanup(os.environ.update, anciens)
        dossier = lac_temporaire()  # nouveau lac et nouveaux points de reprise, mêmes messages
        self.addCleanup(shutil.rmtree, dossier, True)
        debut = maintenant_pg()
        for table in ("activites", "cdc_rh", "postes"):
            ecrire_bronze(self.spark, table, self.s[{"activites": "activites", "cdc_rh": "cdc", "postes": "postes"}[table]])
        vrai, appels = silver.enregistrer_lot, []

        def en_panne(id_requete, id_lot, reglage, bilans_lot, controles):
            if any(b["source"] == "activites" for b in bilans_lot):
                appels.append(id_lot)
                raise RuntimeError("panne simulée avant le point de reprise")
            return vrai(id_requete, id_lot, reglage, bilans_lot, controles)

        with mock.patch.object(silver, "enregistrer_lot", en_panne):
            self.assertEqual(silver.main(["--reglage", "v1"]), 2)
        self.assertEqual(appels, [0])
        e = self.nb_effaces()
        self.assertEqual(commun.lire(self.spark, "silver", "activites").count(), N - e + 2)  # déjà écrites avant la panne
        self.assertEqual(silver.main(["--reglage", "v1"]), 0)
        activites = commun.lire(self.spark, "silver", "activites")
        self.assertEqual(activites.count(), N - e + 2)
        self.assertEqual(activites.select("kafka_partition", "kafka_offset").distinct().count(), N - e + 2)
        self.assertEqual(activites.select("id_evenement").distinct().count(), N - e + 2)
        self.assertEqual(commun.lire(self.spark, "silver", "quarantaine").count(), 15)
        lot = [b for b in bilans(debut, "v1", "activites") if b["id_lot"] == 0]
        self.assertEqual(len(lot), 1)
        self.assertEqual((lot[0]["nb_lus"], lot[0]["nb_valides"], lot[0]["nb_quarantaine"], lot[0]["nb_doublons"], lot[0]["nb_effaces"]),
                         (N + 18, N - e + 2, 15, 1, e))
        comparer(self, activites.where("size(avertissements) = 0"),
                 reference(self.spark, "activites", lignes=[r for r in fabrique.silver_activites("v1")[:N] if r["employe_pseudo"] != self.pseudo_x]),
                 IGNORER_ACTIVITES, "après reprise")


if __name__ == "__main__":
    unittest.main(verbosity=2)
