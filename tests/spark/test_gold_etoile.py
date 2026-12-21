"""Gold (étoile, cube, indicateurs) puis publication dans analytics, sur les tables Silver de référence de la fabrique.

Signaux et alertes sont inventés ici (le travail « notation » du module modèle n'est pas lancé) : un événement sur 40, et
les alertes calculées par vigie.traitements.signaux.alertes, le seul code d'alerte du projet. Un employé change de
département le 1er mars, vers un département où il est seul : l'historique des versions, le regroupement des petits
départements et le masquage du cube sont ainsi exercés. Les valeurs attendues sont recalculées ici en Python pur.
Sur GitHub Actions, PostgreSQL tourne à côté : la publication est essayée dans la vraie base analytics.
"""
import contextlib
import io
import json
import os
import unittest
import uuid
import zlib
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime, timedelta
from itertools import product
from statistics import median

os.environ["VIGIE_SUIVI"] = os.environ.get("VIGIE_SUIVI", "oui") if os.environ.get("VIGIE_PG_HOTE") else "non"

from commun import charger_silver, lac_temporaire, session  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import fabrique  # noqa: E402
from vigie import config  # noqa: E402
from vigie.modele.service import regle  # noqa: E402
from vigie.traitements import commun as c  # noqa: E402
from vigie.traitements import gold, publication  # noqa: E402
from vigie.traitements import signaux as s  # noqa: E402
from vigie.traitements.schemas import MOTIFS_LIBELLES, SCENARIOS_LIBELLES, TABLES  # noqa: E402

AVEC_PG = config.suivi_actif()
CHANGEMENT = datetime(2010, 3, 1)
RARE = "9 - Service rare"
CALCULE_LE = datetime(2026, 12, 20, 12, 0)
EXPLICATION = json.dumps([{"variable": "exces_usb", "valeur": 3.0, "texte": "3 branchements USB en 24 h"},
                          {"variable": "rarete_usb", "valeur": 0.9, "texte": "clé USB presque jamais utilisée auparavant"}],
                         ensure_ascii=False)
SIGNAL = ("id_evenement STRING, employe_pseudo STRING, horodatage TIMESTAMP, type_evenement STRING, poste STRING, score DOUBLE, "
          "motifs ARRAY<STRING>, version_modele STRING, origine STRING, calcule_le TIMESTAMP, explication STRING")
PUBLIQUES = ("alertes", "alertes_semaine", "cube_activite", "activite_heure", "indicateurs_jour", "detection_scenarios",
             "courbe_charge", "departs_alertes", "qualite_jour")
PERSONNES = sorted({(e["personne_pseudo"], e["scenario"]) for e in fabrique.silver_etiquettes()})[:6]
RETROUVEES = {("gbt", 5): 4, ("gbt", 1): 2, ("regle", 5): 1, ("regle", 1): 0}  # personnes de PERSONNES retrouvées
VERSIONS = {"regle": "regle", "gbt": "7"}


def motif(ligne: dict) -> str:
    return {"branchement_usb": "usb_sans_habilitation", "connexion": "poste_autrui_hors_horaires"}.get(ligne["type_evenement"],
                                                                                                         "score_modele")


def employes_modifies() -> list[dict]:
    """silver.employes de la fabrique ; le premier employé jamais parti change de département le 1er mars."""
    lignes = [dict(e) for e in fabrique.silver_employes()]
    nb_versions = Counter(e["employe_pseudo"] for e in lignes)
    cible = next(e for e in lignes if nb_versions[e["employe_pseudo"]] == 1)
    lignes.remove(cible)
    lignes += [{**cible, "valide_au": CHANGEMENT, "est_courant": False}, {**cible, "departement": RARE, "valide_du": CHANGEMENT}]
    return lignes


def generaliser(employes: list[dict], colonne: str, petit: str) -> dict:
    personnes = defaultdict(set)
    for e in employes:
        personnes[e[colonne] or "NON_RENSEIGNE"].add(e["employe_pseudo"])
    return {valeur: (valeur if len(p) >= gold.PETIT_GROUPE else petit) for valeur, p in personnes.items()}


def version_a(versions: dict, pseudo: str, instant: datetime) -> dict | None:
    return next((v for v in versions.get(pseudo, ()) if v["valide_du"] <= instant < v["valide_au"]), None)


def ecrire_evaluation(spark) -> None:
    """Tables du module modèle : une ancienne session (ignorée) et la session « s-essai », règle et modèle « 7 »."""
    mesures, detections = [], []
    for session_, quand in (("s-ancienne", datetime(2026, 1, 1)), ("s-essai", datetime(2026, 6, 1))):
        for algorithme, version in VERSIONS.items():
            for periode, budget in product(("validation", "test"), (1, 5)):
                mesures.append((session_, "v1", algorithme, version, periode, "precision_journee", budget, None, 0.04 * budget,
                                None, None, quand))
                for rang, (personne, scenario) in enumerate(PERSONNES):
                    trouvee = rang < RETROUVEES[algorithme, budget]
                    detections.append((session_, "v1", periode, algorithme, budget, personne, scenario, 3, datetime(2010, 3, 1),
                                       datetime(2010, 3, 1) + timedelta(hours=10 * (rang + 1)) if trouvee else None,
                                       10.0 * (rang + 1) if trouvee else None, 0.5 if trouvee else None))
    c.ecrire(spark.createDataFrame(mesures, TABLES[("gold", "mesures_modeles")][0]), "gold", "mesures_modeles")
    c.ecrire(spark.createDataFrame(detections, TABLES[("gold", "detection_personnes")][0]), "gold", "detection_personnes")


def preparer_postgres(alertes: list[dict]) -> str:
    """Un verdict favorable, une décision d'analyste et deux lots contrôlés ; rend l'alerte décidée."""
    decidee = min(a["id_alerte"] for a in alertes)
    c.executer("analytics", "INSERT INTO enquete.decisions (id_alerte, statut, motif, decide_par) VALUES (%s, 'en_examen', %s, %s)",
               (decidee, "vérification en cours pendant l'essai", "essai-gold"))
    for lot, (controles, rejets) in enumerate(((10, 1), (5, 0)), 1):
        c.executer("analytics", "INSERT INTO supervision.bilans_lots (id_requete, id_lot, source, reglage, nb_lus, nb_valides, "
                                "nb_quarantaine, nb_doublons, nb_effaces, nb_tardifs, offsets_fin, ecrit_le) VALUES "
                                "('essai-gold', %s, 'activites', 'v1', 10, 9, 1, 0, 0, 0, '{}', '2026-12-01 10:00+00')", (lot,))
        c.executer("analytics", "INSERT INTO supervision.controles_qualite (id_requete, id_lot, source, regle, criticite, "
                                "nb_controles, nb_rejets) VALUES ('essai-gold', %s, 'activites', 'essai_gold', 'majeure', %s, %s)",
                   (lot, controles, rejets))
    return decidee


def lire_pg(requete: str, parametres=()) -> list[tuple]:
    return c.executer("analytics", requete, parametres)


class TestGoldEtPublication(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = spark = session()
        cls.lac = lac_temporaire()
        charger_silver("v1", tables=("activites", "habilitations", "postes"))
        cls.employes = employes_modifies()
        c.ecrire(spark.createDataFrame(cls.employes, TABLES[("silver", "employes")][0]), "silver", "employes")
        cls.generees = [{**ligne, "id_evenement": f"GEN-{n:05d}", "origine": "generateur"}
                        for n, ligne in enumerate(fabrique.silver_activites("v1")[:30])]
        c.ecrire(spark.createDataFrame(cls.generees, TABLES[("silver", "activites")][0]), "silver", "activites", "v1", mode="append")
        cls.activites = list(fabrique.silver_activites("v1")) + cls.generees
        cls.rejeu = [ligne for ligne in cls.activites if ligne["origine"] == "rejeu"]
        retenues = [ligne for ligne in cls.activites if zlib.crc32(ligne["id_evenement"].encode()) % 40 == 0]
        cls.signales = {ligne["id_evenement"] for ligne in retenues}
        lignes = [(ligne["id_evenement"], ligne["employe_pseudo"], ligne["horodatage"], ligne["type_evenement"], ligne["poste"],
                   0.9 if motif(ligne) == "score_modele" else 0.0, [motif(ligne)], "regle", ligne["origine"], CALCULE_LE, EXPLICATION)
                  for ligne in retenues]
        signaux = spark.createDataFrame(lignes, SIGNAL).withColumn(
            "id_alerte", s.id_alerte(F.col("employe_pseudo"), F.to_date("horodatage"), "v1"))
        c.ecrire(signaux, "gold", "signaux", "v1")
        c.ecrire(s.alertes(signaux, regle("v1"), "v1").withColumn("calcule_le", F.lit(CALCULE_LE)), "gold", "alertes", "v1")
        cls.alertes = [ligne.asDict() for ligne in c.lire(spark, "gold", "alertes").collect()]
        ecrire_evaluation(spark)
        cls.decidee = None
        if AVEC_PG:
            version = c.version_actuelle(spark, "silver", "activites", "v1")
            c.executer("analytics", "INSERT INTO supervision.verdicts_qualite (id_verdict, reglage, code, motifs, nb_lus, version_silver) "
                                    "VALUES (%s, 'v1', 'conforme', '[]', %s, %s)",
                       (f"essai-gold-{uuid.uuid4().hex[:8]}", len(cls.activites), version))
            cls.decidee = preparer_postgres(cls.alertes)
        cls.code = gold.main(["--reglage", "v1"])

    @classmethod
    def tearDownClass(cls):
        if AVEC_PG:
            lire_pg("DELETE FROM supervision.verdicts_qualite WHERE id_verdict LIKE %s", ("essai-gold-%",))
            lire_pg("DELETE FROM enquete.decisions WHERE decide_par = 'essai-gold'")
            lire_pg("DELETE FROM supervision.bilans_lots WHERE id_requete = 'essai-gold'")
            for table in PUBLIQUES + ("publications",):
                lire_pg(f"DELETE FROM public.{table}")

    # --- valeurs attendues, en Python pur ---

    def versions(self) -> dict:
        versions = defaultdict(list)
        for e in self.employes:
            versions[e["employe_pseudo"]].append(e)
        return versions

    def departement(self, pseudo: str, instant: datetime) -> str:
        v = version_a(self.versions(), pseudo, instant)
        return generaliser(self.employes, "departement", "AUTRES")[v["departement"] or "NON_RENSEIGNE"] if v else "INCONNU"

    def cube_attendu(self) -> dict:
        versions, general = self.versions(), generaliser(self.employes, "departement", "AUTRES")
        groupes = {}
        for ligne in self.rejeu:
            v = version_a(versions, ligne["employe_pseudo"], ligne["horodatage"])
            axes = (ligne["horodatage"].date().replace(day=1), general[v["departement"]] if v else "INCONNU", ligne["type_evenement"])
            for masque in product((0, 1), repeat=3):
                cle = tuple(None if m else x for m, x in zip(masque, axes))
                g = groupes.setdefault(cle, {"niveau_agregat": 4 * masque[0] + 2 * masque[1] + masque[2], "employes": set(),
                                             "signales": set(), "nb_evenements": 0, "nb_hors_horaires": 0, "nb_signaux": 0})
                g["employes"].add(ligne["employe_pseudo"])
                g["nb_evenements"] += 1
                g["nb_hors_horaires"] += ligne["hors_horaires"]
                if ligne["id_evenement"] in self.signales:
                    g["nb_signaux"] += 1
                    g["signales"].add(ligne["employe_pseudo"])
        for g in groupes.values():
            g["nb_employes"], g["nb_employes_signales"] = len(g.pop("employes")), len(g.pop("signales"))
        return groupes

    def indicateurs_attendus(self) -> dict:
        jours = {}
        for ligne in self.rejeu:
            j = jours.setdefault(ligne["jour"], {"jour": ligne["jour"], "employes": set(), "nb_evenements": 0, "nb_hors_horaires": 0,
                                                 "nb_branchements_usb": 0, "nb_copies": 0, "nb_connexions_autrui": 0,
                                                 "nb_signaux": 0, "nb_alertes": 0})
            j["employes"].add(ligne["employe_pseudo"])
            j["nb_evenements"] += 1
            j["nb_hors_horaires"] += ligne["hors_horaires"]
            j["nb_branchements_usb"] += ligne["type_evenement"] == "branchement_usb"
            j["nb_copies"] += ligne["type_evenement"] == "copie_fichier"
            j["nb_connexions_autrui"] += ligne["type_evenement"] == "connexion" and ligne["relation_poste"] == "autrui"
            j["nb_signaux"] += ligne["id_evenement"] in self.signales
        for alerte in self.alertes:
            if alerte["origine"] == "rejeu":
                jours[alerte["jour"]]["nb_alertes"] += 1
        for j in jours.values():
            j["nb_employes_actifs"] = len(j.pop("employes"))
        return jours

    # --- Gold ---

    def test_a_gold_reussit(self):
        self.assertEqual(self.code, 0)

    def test_b_dimensions(self):
        self.assertEqual(sorted(tuple(r) for r in c.lire(self.spark, "gold", "dim_activite").collect()), sorted(gold.ACTIVITES))
        temps = c.lire(self.spark, "gold", "dim_temps")
        self.assertEqual((temps.count(), temps.select("temps_id").distinct().count()), (365 * 24, 365 * 24))
        self.assertEqual(temps.where("temps_id = 2010030809").first().asDict(), {
            "temps_id": 2010030809, "jour": date(2010, 3, 8), "heure": 9, "jour_semaine": 1, "jour_libelle": "1 lundi",
            "semaine": date(2010, 3, 8), "mois": date(2010, 3, 1), "trimestre": "2010-T1", "annee": 2010, "week_end": False,
            "est_ouvree": True})
        samedi = temps.where("temps_id = 2010031310").first()
        self.assertEqual((samedi["jour_libelle"], samedi["week_end"], samedi["est_ouvree"], samedi["semaine"]),
                         ("6 samedi", True, False, date(2010, 3, 8)))
        employes = c.lire(self.spark, "gold", "dim_employe")
        self.assertEqual(employes.count(), len(self.employes) + 1)
        connus = employes.where(F.col("employe_sk") != gold.INCONNU).collect()
        roles, departements = {r["role_metier"] for r in connus}, {r["departement"] for r in connus}
        self.assertIn("AUTRE", roles)
        self.assertFalse({"President", "Manager"} & roles)  # moins de 5 titulaires
        self.assertIn("AUTRES", departements)
        self.assertNotIn(RARE, departements)
        inconnu = employes.where(F.col("employe_sk") == gold.INCONNU).first()
        self.assertEqual((inconnu["employe_pseudo"], inconnu["departement"]), (gold.PSEUDO_INCONNU, "INCONNU"))
        postes = c.lire(self.spark, "gold", "dim_poste")
        self.assertEqual(postes.count(), len({p["poste"] for p in fabrique.silver_postes()}) + 1)
        self.assertNotIn("titulaire_pseudo", postes.columns)

    def test_c_faits_et_versions(self):
        faits = c.lire(self.spark, "gold", "fait_activites")
        self.assertEqual((faits.count(), faits.select("id_evenement").distinct().count()), (len(self.activites),) * 2)
        for cle, table in (("temps_id", "dim_temps"), ("employe_sk", "dim_employe"), ("poste_sk", "dim_poste"),
                           ("activite_id", "dim_activite")):
            self.assertEqual(faits.join(c.lire(self.spark, "gold", table).select(cle), cle, "left_anti").count(), 0, cle)
        dim = c.lire(self.spark, "gold", "dim_employe")
        silver = c.lire(self.spark, "silver", "activites").select("id_evenement", F.col("employe_pseudo").alias("_p"))
        jointes = faits.join(dim, "employe_sk").join(silver, "id_evenement")
        self.assertEqual(jointes.count(), len(self.activites))
        hors_version = (F.col("_p") != F.col("employe_pseudo")) | (F.col("horodatage") < F.col("valide_du")) \
            | (F.col("horodatage") >= F.col("valide_au"))
        self.assertEqual(jointes.where(hors_version).count(), 0)
        cible = next(e for e in self.employes if e["departement"] == RARE)["employe_pseudo"]
        obtenus = {r["departement"]: r["n"] for r in jointes.where(F.col("employe_pseudo") == cible)
                   .groupBy("departement").agg(F.count("*").alias("n")).collect()}
        attendus = Counter(self.departement(cible, ligne["horodatage"]) for ligne in self.activites if ligne["employe_pseudo"] == cible)
        self.assertEqual(obtenus, dict(attendus))
        self.assertEqual(len(attendus), 2)  # avant et après le changement de département
        self.assertEqual(faits.where("est_signale").count(), len(self.signales))
        self.assertEqual(faits.where("origine = 'generateur'").count(), len(self.generees))
        alertes = c.lire(self.spark, "gold", "fait_alertes")
        self.assertEqual(alertes.count(), len(self.alertes))
        self.assertEqual(alertes.where(F.col("temps_id") != F.date_format("premier_signal_le", "yyyyMMddHH").cast("int")).count(), 0)
        self.assertEqual(alertes.join(dim.select("employe_sk"), "employe_sk", "left_anti").count(), 0)

    def test_d_cube_et_masquage(self):
        attendu = self.cube_attendu()
        obtenu = {(r["mois"], r["departement"], r["type_evenement"]): r.asDict()
                  for r in c.lire(self.spark, "gold", "cube_activite").collect()}
        self.assertEqual(set(obtenu), set(attendu))
        for cle, cellule in obtenu.items():
            a = attendu[cle]
            self.assertEqual(cellule["niveau_agregat"], a["niveau_agregat"], cle)
            if a["nb_employes"] < gold.PETIT_GROUPE:
                self.assertTrue(cellule["masque"], cle)
            if cellule["masque"]:
                self.assertTrue(all(cellule[m] is None for m in gold.MESURES_CUBE), cle)
            else:
                self.assertEqual({m: cellule[m] for m in gold.MESURES_CUBE}, {m: a[m] for m in gold.MESURES_CUBE}, cle)
        total = obtenu[None, None, None]
        self.assertEqual((total["masque"], total["nb_evenements"]), (False, len(self.rejeu)))
        self.assertTrue(any(cle[1] == "AUTRES" and cellule["masque"] for cle, cellule in obtenu.items()))
        lignes = defaultdict(list)  # (total, axe) -> masques des cellules qui composent ce total le long de cet axe
        for cle in obtenu:
            for rang in range(3):
                if cle[rang] is not None:
                    lignes[cle[:rang] + (None,) + cle[rang + 1:], rang].append(obtenu[cle]["masque"])
        for (total_cle, rang), masques in lignes.items():
            if not obtenu[total_cle]["masque"]:
                self.assertNotEqual(sum(masques), 1, (total_cle, rang))

    def test_e_indicateurs(self):
        obtenus = {r["jour"]: r.asDict() for r in c.lire(self.spark, "gold", "indicateurs_jour").collect()}
        self.assertEqual(obtenus, self.indicateurs_attendus())

    def test_f_mesures(self):
        mesures = json.loads((self.lac / "preuves" / "mesures" / "gold_v1.json").read_text(encoding="utf-8"))
        self.assertEqual(mesures["gold_v1_nb_faits_activites"], len(self.activites))
        self.assertEqual(mesures["gold_v1_nb_faits_rejeu"], len(self.rejeu))
        self.assertEqual((mesures["gold_v1_nb_controles_faux"], mesures["gold_v1_nb_employe_inconnu"]), (0, 0))
        self.assertGreater(mesures["gold_v1_cube_nb_masquees_complement"], 0)
        self.assertTrue(all(k.startswith("gold_v1_") for k in mesures))

    # --- Publication ---

    @unittest.skipUnless(AVEC_PG, "PostgreSQL du workflow Essais absent")
    def test_p1_publication_en_une_transaction(self):
        ancienne = ("ancienne-alerte", date(2010, 1, 4), "2010-01-04 09:00:00", "2010-01-04 09:00:00", gold.PSEUDO_INCONNU,
                    "AUTRES", "AUTRE", 1, 0.5, "faible", 0, "poste_autrui_hors_horaires", "x", None, "regle", "nouvelle")
        with closing(config.pg("analytics")) as connexion, connexion, connexion.cursor() as curseur:
            for table in PUBLIQUES:
                curseur.execute(f"DELETE FROM public.{table}")
            curseur.execute(f"INSERT INTO public.alertes ({', '.join(publication.COLONNES['alertes'])}) VALUES "
                            f"({', '.join(['%s'] * 16)})", ancienne)
        vus = []

        def pendant(curseur):
            curseur.execute("SELECT count(*) FROM public.alertes")
            vus.append(curseur.fetchone()[0])
            with closing(config.pg("analytics")) as autre, autre.cursor() as lecteur:
                lecteur.execute("SELECT id_alerte FROM public.alertes")
                vus.append(sorted(r[0] for r in lecteur.fetchall()))

        self.assertEqual(publication.publier(self.spark, "v1", pendant), 0)
        self.assertEqual(vus, [len(self.alertes), ["ancienne-alerte"]])  # un autre lecteur voit l'ancienne version jusqu'au COMMIT
        nombres = {t: lire_pg(f"SELECT count(*) FROM public.{t}")[0][0] for t in PUBLIQUES}
        self.assertEqual(nombres["alertes"], len(self.alertes))
        self.assertEqual(nombres["cube_activite"], c.lire(self.spark, "gold", "cube_activite").count())
        self.assertEqual(nombres["indicateurs_jour"], c.lire(self.spark, "gold", "indicateurs_jour").count())
        journal = dict(lire_pg("SELECT table_publiee, nb_lignes FROM public.publications "
                               "WHERE publiee_le = (SELECT max(publiee_le) FROM public.publications)"))
        self.assertEqual(journal, nombres)
        self.assertEqual(lire_pg("SELECT statut FROM public.alertes WHERE id_alerte = %s", (self.decidee,)), [("en_examen",)])
        self.assertEqual(lire_pg("SELECT count(*) FROM public.alertes WHERE statut = 'nouvelle'")[0][0], len(self.alertes) - 1)
        self.verifier_alerte()
        self.verifier_agregats()
        self.verifier_evaluation()
        self.assertEqual(lire_pg("SELECT criticite, nb_controles, nb_rejets FROM public.qualite_jour "
                                 "WHERE traite_le = '2026-12-01' AND source = 'activites' AND regle = 'essai_gold'"),
                         [("majeure", 15, 1)])

    def verifier_alerte(self):
        alerte = next(a for a in self.alertes if a["id_alerte"] == self.decidee)
        ligne = dict(zip(publication.COLONNES["alertes"], lire_pg(
            f"SELECT {', '.join(publication.COLONNES['alertes'])} FROM public.alertes WHERE id_alerte = %s", (self.decidee,))[0]))
        versions = self.versions()
        v = version_a(versions, alerte["employe_pseudo"], alerte["premier_signal_le"])
        role = generaliser(self.employes, "fonction", "AUTRE")[v["fonction"] or "NON_RENSEIGNE"]
        self.assertEqual(ligne["employe_pseudo"], alerte["employe_pseudo"])
        self.assertEqual((ligne["departement"], ligne["role_metier"]), (self.departement(alerte["employe_pseudo"], alerte["premier_signal_le"]), role))
        self.assertEqual((ligne["premier_signal_le"], ligne["dernier_signal_le"]), (alerte["premier_signal_le"], alerte["dernier_signal_le"]))
        self.assertEqual(ligne["rang_gravite"], publication.RANG_GRAVITE[alerte["gravite"]])
        self.assertEqual(ligne["motifs_libelles"], " ; ".join(t for m, t in MOTIFS_LIBELLES.items() if m in alerte["motifs"]))
        self.assertEqual(ligne["explication"], "3 branchements USB en 24 h ; clé USB presque jamais utilisée auparavant")

    def verifier_agregats(self):
        attendus = defaultdict(lambda: [0, 0])
        for ligne in self.rejeu:
            cle = (ligne["horodatage"].isoweekday(), ligne["horodatage"].hour, ligne["type_evenement"])
            attendus[cle][0] += 1
            attendus[cle][1] += ligne["id_evenement"] in self.signales
        obtenus = {(j, h, t): [n, sig] for j, libelle, h, t, n, sig in lire_pg(
            "SELECT jour_semaine, jour_libelle, heure, type_evenement, nb_evenements, nb_signaux FROM public.activite_heure")}
        self.assertEqual(obtenus, dict(attendus))
        semaines = Counter((a["jour"] - timedelta(days=a["jour"].weekday()), a["gravite"], a["motif_principal"]) for a in self.alertes)
        self.assertEqual(dict(((s_, g, m), n) for s_, g, m, n in lire_pg(
            "SELECT semaine, gravite, motif_principal, nb_alertes FROM public.alertes_semaine")), dict(semaines))
        departs = {}
        for e in self.employes:
            if e["statut"] == "parti":
                departs[e["employe_pseudo"]] = min(departs.get(e["employe_pseudo"], e["valide_du"].date()), e["valide_du"].date())
        debut, fin = min(l["jour"] for l in self.rejeu), max(l["jour"] for l in self.rejeu)
        rejeu = [a for a in self.alertes if a["origine"] == "rejeu"]
        attendus = {}
        for semaine in range(13):
            exposes = {p for p, d in departs.items() if d - timedelta(days=7 * semaine + 6) >= debut and d - timedelta(days=7 * semaine) <= fin}
            nb = sum(1 for a in rejeu if a["employe_pseudo"] in exposes and (departs[a["employe_pseudo"]] - a["jour"]).days // 7 == semaine)
            if len(exposes) >= 5:
                attendus[semaine] = (len(exposes), nb)
        sans_depart = {e["employe_pseudo"] for e in self.employes} - set(departs)
        reference = 100 * sum(a["employe_pseudo"] in sans_depart for a in rejeu) / (len(sans_depart) * ((fin - debut).days + 1) / 7)
        obtenus = lire_pg("SELECT semaines_avant_depart, nb_employes, nb_alertes, reference_pour_100 FROM public.departs_alertes")
        self.assertEqual({s_: (n, a) for s_, n, a, _ in obtenus}, attendus)
        for *_, valeur in obtenus:
            self.assertAlmostEqual(valeur, reference, places=9)

    def verifier_evaluation(self):
        attendus = {}
        for algorithme, version in VERSIONS.items():
            for periode in ("validation", "test"):
                for scenario in sorted({sc for _, sc in PERSONNES}):
                    rangs = [r for r, (_, sc) in enumerate(PERSONNES) if sc == scenario]
                    trouves = [r for r in rangs if r < RETROUVEES[algorithme, 5]]
                    attendus[version, periode, scenario] = (SCENARIOS_LIBELLES[scenario], len(rangs), len(trouves),
                                                            median(10.0 * (r + 1) for r in trouves) if trouves else None,
                                                            version == "regle")
        obtenus = {(v, p, sc): (lib, n, d, delai, service) for v, p, sc, lib, n, d, delai, service in lire_pg(
            "SELECT version_modele, periode, scenario, scenario_libelle, nb_personnes, nb_detectees, delai_median_heures, en_service "
            "FROM public.detection_scenarios")}
        self.assertEqual(obtenus, attendus)
        courbe = {(v, p, b): (round(part, 6), round(prec, 6), service) for v, p, b, part, prec, service in lire_pg(
            "SELECT version_modele, periode, alertes_par_jour, part_personnes, precision_alertes, en_service FROM public.courbe_charge")}
        self.assertEqual(courbe, {(version, p, b): (round(RETROUVEES[a, b] / len(PERSONNES), 6), round(0.04 * b, 6), version == "regle")
                                  for a, version in VERSIONS.items() for p in ("validation", "test") for b in (1, 5)})

    @unittest.skipUnless(AVEC_PG, "PostgreSQL du workflow Essais absent")
    def test_p2_un_echec_garde_l_ancienne_publication(self):
        avant = {t: lire_pg(f"SELECT count(*) FROM public.{t}")[0][0] for t in PUBLIQUES + ("publications",)}

        def casser(curseur):
            curseur.execute("UPDATE public.alertes SET score_max = 2")  # viole une contrainte : tout est annulé

        with contextlib.redirect_stdout(io.StringIO()) as sortie:
            self.assertEqual(publication.publier(self.spark, "v1", casser), 2)
        message = sortie.getvalue()
        self.assertIn("SQLSTATE 23514", message)  # check_violation
        self.assertIn("table alertes", message)
        self.assertNotIn("Failing row", message, "la ligne refusée (pseudonyme, département) ne va pas au journal")
        self.assertNotIn("DETAIL", message)
        self.assertEqual({t: lire_pg(f"SELECT count(*) FROM public.{t}")[0][0] for t in avant}, avant)
        self.assertEqual(lire_pg("SELECT max(score_max) <= 1 FROM public.alertes"), [(True,)])

    @unittest.skipUnless(AVEC_PG, "PostgreSQL du workflow Essais absent")
    def test_p3_refus_si_les_tables_viennent_de_calculs_differents(self):
        etiquette = publication.verifier_meme_calcul(self.spark, "v1")
        lignes = c.lire(self.spark, "gold", "indicateurs_jour").collect()
        copie = self.spark.createDataFrame(lignes, TABLES[("gold", "indicateurs_jour")][0])
        gold.ecrire_tout(self.spark, {"indicateurs_jour": copie}, "v1", "gold|v1|un-autre-calcul")
        avant = lire_pg("SELECT count(*) FROM public.publications")
        self.assertEqual(publication.publier(self.spark, "v1"), 2)
        self.assertEqual(lire_pg("SELECT count(*) FROM public.publications"), avant)
        gold.ecrire_tout(self.spark, {"indicateurs_jour": copie}, "v1", etiquette)
        self.assertEqual(publication.verifier_meme_calcul(self.spark, "v1"), etiquette)

    def test_y_apres_un_simple_retrait_la_derniere_version_est_lue(self):
        from delta.tables import DeltaTable

        chemin = c.chemin("silver", "activites")
        jugee = c.version_actuelle(self.spark, "silver", "activites", "v1")
        self.assertEqual(gold.version_a_lire(self.spark, "v1", jugee), jugee)
        DeltaTable.forPath(self.spark, chemin).delete("origine = 'generateur'")  # comme une purge ou un effacement
        self.spark.sql(f"OPTIMIZE delta.`{chemin}`").collect()
        derniere = c.version_actuelle(self.spark, "silver", "activites", "v1")
        self.assertGreater(derniere, jugee)
        self.assertEqual(gold.version_a_lire(self.spark, "v1", jugee), derniere)
        c.ecrire(self.spark.createDataFrame(self.generees[:1], TABLES[("silver", "activites")][0]), "silver", "activites",
                 "v1", mode="append")  # un lot non jugé : retour à la version jugée
        self.assertEqual(gold.version_a_lire(self.spark, "v1", jugee), jugee)

    def test_z_un_controle_faux_n_ecrit_rien(self):
        tables = ("dim_employe", "fait_activites", "cube_activite", "indicateurs_jour")
        avant = {t: c.version_actuelle(self.spark, "gold", t, "v1") for t in tables}
        premiere = self.employes[0]
        chevauche = {**premiere, "valide_du": premiere["valide_du"] + timedelta(days=1)}  # deux versions valables en même temps
        c.ecrire(self.spark.createDataFrame([chevauche], TABLES[("silver", "employes")][0]), "silver", "employes", mode="append")
        self.assertEqual(gold.main(["--reglage", "v1"]), 2)
        self.assertEqual({t: c.version_actuelle(self.spark, "gold", t, "v1") for t in tables}, avant)


if __name__ == "__main__":
    unittest.main(verbosity=2)
