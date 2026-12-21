"""Effacement côté Spark, puis maintenance du lac, avec le registre (base rh), la base analytics et le Kafka du workflow.

Effacement : une personne du jeu fictif, coupable d'un incident, est inscrite au registre. Chaque table du lac qui porte
un pseudonyme reçoit des lignes pour elle et pour un autre employé ; Bronze RH reçoit des messages où leurs identifiants
sont en clair, dont une suppression arrivée par un topic CDC propre à l'essai. Le travail refuse de partir tant qu'un flux
tourne, que Silver n'a pas lu tout Bronze (effacement immédiat) ou que Bronze n'a pas copié la fin du topic CDC. Après le
travail, plus aucune ligne ni aucun fichier ne contient la personne, l'autre employé est intact, les points de reprise de
la requête score sont supprimés, et une seconde exécution ne change rien.

Maintenance : un petit lac où quelques lignes dépassent leur durée de conservation. VIGIE_PURGE=compter les compte,
VIGIE_PURGE=appliquer les supprime ; OPTIMIZE regroupe les petits fichiers et VACUUM retire ceux qui ne servent plus.
"""
import contextlib
import io
import json
import os
import shutil
import unittest
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path
from unittest import mock

os.environ["VIGIE_SUIVI"] = os.environ.get("VIGIE_SUIVI", "oui") if os.environ.get("VIGIE_PG_HOTE") else "non"

from commun import charger_silver, lac_temporaire, session  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

import fabrique  # noqa: E402
from vigie import config  # noqa: E402
from vigie.pseudo import empreinte_registre  # noqa: E402
from vigie.traitements import bronze, effacement, gold, maintenance, silver  # noqa: E402
from vigie.traitements import commun as c  # noqa: E402
from vigie.traitements.schemas import TABLES  # noqa: E402

AVEC_PG = config.suivi_actif()
RECENT = datetime(2010, 6, 28, 10, 0)
PSEUDONYMES = ("employe_pseudo", "personne_pseudo", "titulaire_pseudo")
FLUX = "essai-gold-score"


def admin(base: str, requete: str, parametres=()) -> list[tuple]:
    return c.executer(base, requete, parametres, role="vigie_admin", mdp=os.environ["VIGIE_PG_MDP_ADMIN"])


def defaut(champ: T.StructField):
    """Valeur quelconque mais valide pour une colonne ; dates récentes, pour qu'aucune ne dépasse sa conservation."""
    t = champ.dataType
    if isinstance(t, T.StringType):
        return "2010-06" if champ.name == "mois" else f"{champ.name}-x"
    if isinstance(t, (T.IntegerType, T.LongType, T.ShortType)):
        return 1
    if isinstance(t, T.DoubleType):
        return 0.5
    if isinstance(t, T.BooleanType):
        return False
    if isinstance(t, T.TimestampType):
        return RECENT
    if isinstance(t, T.DateType):
        return RECENT.date()
    if isinstance(t, T.BinaryType):
        return b"{}"
    if isinstance(t, T.ArrayType):
        return []
    if isinstance(t, T.MapType):
        return {}
    raise TypeError(f"type non prévu : {t}")


def lignes(spark, couche: str, table: str, valeurs: list[dict]):
    """DataFrame de la table : une ligne par dictionnaire, les autres colonnes remplies par defaut()."""
    schema = spark.createDataFrame([], TABLES[(couche, table)][0]).schema
    return spark.createDataFrame([tuple(v.get(f.name, defaut(f)) for f in schema) for v in valeurs], schema)


def ajouter(spark, couche: str, table: str, valeurs: list[dict], reglage: str = "v1") -> None:
    c.ecrire(lignes(spark, couche, table, valeurs), couche, table, reglage, mode="append")


def flux_actif() -> None:
    c.executer("analytics", "INSERT INTO supervision.flux_etat (flux, etat, id_requete, demarre_le, battement_le) "
                            "VALUES (%s, 'actif', 'essai', now(), now())", (FLUX,))


def flux_arrete() -> None:
    c.executer("analytics", "DELETE FROM supervision.flux_etat WHERE flux = %s", (FLUX,))


def mesures(lac: Path, nom: str) -> dict:
    return json.loads((lac / "preuves" / "mesures" / f"{nom}.json").read_text(encoding="utf-8"))


def produire(topic: str, cle: dict, valeur: dict) -> None:
    """Un message Debezium (JSON sans schéma, clé en clair), livré avant de rendre la main."""
    from confluent_kafka import Producer

    producteur = Producer({"bootstrap.servers": config.kafka(), "enable.idempotence": True, "message.timeout.ms": 60000})
    producteur.produce(topic, key=json.dumps(cle).encode(), value=json.dumps(valeur).encode())
    if producteur.flush(60):
        raise AssertionError(f"message non livré à {topic}")


def lancer(options: list[str]) -> tuple[int, str]:
    """(code, ce que le travail a écrit) d'un effacement."""
    sortie = io.StringIO()
    with contextlib.redirect_stdout(sortie):
        code = effacement.main(options)
    print(sortie.getvalue(), end="")
    return code, sortie.getvalue()


def faux_point_score(reglage: str) -> Path:
    """Point de reprise de la requête score, comme après un premier lot : son état garderait la personne effacée."""
    point = Path(c.point_reprise("score", reglage))
    for nom, contenu in (("metadata", json.dumps({"id": f"essai-effacement-{reglage}"})), ("offsets/0", "v1"),
                         ("commits/0", "v1"), ("vigie_amorce.json", "{}")):
        (point / nom).parent.mkdir(parents=True, exist_ok=True)
        (point / nom).write_text(contenu, encoding="utf-8")
    return point


@unittest.skipUnless(AVEC_PG, "PostgreSQL du workflow Essais absent : le registre des effacements y est")
class TestEffacement(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = spark = session()
        cls.lac = lac_temporaire()
        etiquettes = fabrique.silver_etiquettes()
        compte_vole = next((e for e in etiquettes if e["employe_pseudo"] != e["personne_pseudo"]), etiquettes[0])
        cls.cible = compte_vole["personne_pseudo"]  # ses étiquettes sont aussi celles du compte qu'elle a utilisé
        ids = {pseudo: identifiant for identifiant, (pseudo, _) in fabrique.coffre().items()}
        cls.autre = next(p for p in sorted(ids) if p not in {e["personne_pseudo"] for e in etiquettes}
                         and p not in {e["employe_pseudo"] for e in etiquettes})
        cls.cible_id, cls.autre_id = ids[cls.cible], ids[cls.autre]
        deux = {cls.cible, cls.autre}
        charger_silver("v1", tables=("employes", "habilitations", "postes", "etiquettes"))
        for reglage in ("v1", "v2"):
            activites = [a for a in fabrique.silver_activites(reglage) if a["employe_pseudo"] in deux]
            c.ecrire(spark.createDataFrame(activites, TABLES[("silver", "activites")][0]), "silver", "activites", reglage)
        par_personne = [{"employe_pseudo": cls.cible, "personne_pseudo": cls.cible}, {"employe_pseudo": cls.autre, "personne_pseudo": cls.autre}]
        for couche, table, _ in effacement.PAR_PSEUDONYME:
            if couche == "gold" and table != "dim_employe":
                for reglage in effacement.variantes(couche, table)[: 2 if table in ("signaux", "alertes") else 1]:
                    ajouter(spark, couche, table, par_personne, reglage)
        for reglage in ("v1", "v2"):
            ajouter(spark, "silver", "quarantaine", par_personne + [{"employe_pseudo": None}], reglage)
        ajouter(spark, "bronze", "activites", [{"kafka_cle": cls.cible, "valeur": b"chiffre"}, {"kafka_cle": cls.autre}])
        ajouter(spark, "bronze", "cdc_rh", [
            {"kafka_cle": json.dumps({"id_employe": i}), "valeur": json.dumps({"after": {"id_employe": i, "fonction": "Salesman"}}).encode()}
            for i in (cls.cible_id, cls.autre_id)])
        ajouter(spark, "bronze", "postes", [
            {"kafka_cle": f"PC-{n}", "valeur": json.dumps({"id_poste": f"PC-{n}", "id_employe_attribue": i}).encode()}
            for n, i in enumerate((cls.cible_id, cls.autre_id))])
        # Topic CDC propre à l'essai, copié par la vraie requête bronze_cdc (availableNow) : un premier message, d'un
        # employé qui n'est ni l'un ni l'autre, est déjà dans Bronze.
        from confluent_kafka.admin import AdminClient, NewTopic

        cls.topic_cdc = f"essai.effacement.{uuid.uuid4().hex[:10]}.employes"
        administration = AdminClient({"bootstrap.servers": config.kafka()})
        for futur in administration.create_topics([NewTopic(cls.topic_cdc, num_partitions=1, replication_factor=1)],
                                                  operation_timeout=30).values():
            futur.result(60)
        cls.addClassCleanup(lambda: [f.result(60) for f in administration.delete_topics([cls.topic_cdc], operation_timeout=30).values()])
        correctif = mock.patch.dict(bronze.FLUX, {effacement.REQUETE_CDC: ((cls.topic_cdc,), "cdc_rh")})
        correctif.start()
        cls.addClassCleanup(correctif.stop)
        produire(cls.topic_cdc, {"id_employe": "ZZZ9999"}, {"op": "u", "after": {"id_employe": "ZZZ9999", "fonction": "Salesman"}})
        assert bronze.copier(spark, effacement.REQUETE_CDC)
        cls.points_score = [faux_point_score(r) for r in ("v1", "v2")]
        dim = gold.dim_employe(c.lire(spark, "silver", "employes"))
        c.ecrire(dim, "gold", "dim_employe")
        cles = {p: [r["employe_sk"] for r in dim.where(F.col("employe_pseudo") == p).collect()] for p in deux}
        cls.cles_cible = cles[cls.cible]
        for table in ("fait_activites", "fait_alertes"):
            for reglage in ("v1", "v2"):
                ajouter(spark, "gold", table, [{"employe_sk": k, "id_evenement": f"E{k}", "id_alerte": f"A{k}"}
                                               for p in deux for k in cles[p]], reglage)
        cls.avant = cls.compter_tout()
        admin("rh", "INSERT INTO coffre.effacements (id_demande, employe_pseudo, empreinte_id) VALUES (%s, %s, %s)",
              ("essai-gold-effacement", cls.cible, empreinte_registre(fabrique.CLE_REGISTRE, cls.cible_id)))
        cls.publiees = []
        for n, pseudo in enumerate((cls.cible, cls.autre)):
            identifiant = f"essai-gold-effacement-{n}"
            cls.publiees.append(identifiant)
            c.executer("analytics", "INSERT INTO public.alertes (id_alerte, jour, premier_signal_le, dernier_signal_le, employe_pseudo, "
                                    "departement, role_metier, nb_signaux, score_max, gravite, rang_gravite, motif_principal, "
                                    "motifs_libelles, version_modele, statut) VALUES (%s, '2010-03-01', '2010-03-01 10:00', "
                                    "'2010-03-01 10:00', %s, 'AUTRES', 'AUTRE', 1, 0.5, 'faible', 0, 'compte_parti', 'x', 'regle', "
                                    "'nouvelle')", (identifiant, pseudo))

    @classmethod
    def tearDownClass(cls):
        flux_arrete()
        admin("rh", "DELETE FROM coffre.effacements WHERE id_demande = 'essai-gold-effacement'")
        c.executer("analytics", "DELETE FROM public.alertes WHERE id_alerte = ANY(%s)", (cls.publiees,))

    @classmethod
    def compter_tout(cls) -> dict:
        """{(table, réglage, qui) : lignes} pour la personne effacée et pour l'autre employé, dans toutes les tables du lac."""
        spark, comptes = cls.spark, {}
        identifiants = {(couche, table): expression for couche, table, expression in effacement.PAR_IDENTIFIANT}
        for couche, table, reglage in maintenance.tables_existantes(spark):
            df = c.lire(spark, couche, table, reglage).alias("t")
            colonnes = [n for n in PSEUDONYMES if n in df.columns] + (["kafka_cle"] if (couche, table) == ("bronze", "activites") else [])
            for qui, pseudo, identifiant in (("cible", cls.cible, cls.cible_id), ("autre", cls.autre, cls.autre_id)):
                if colonnes:
                    condition = F.lit(False)
                    for colonne in colonnes:
                        condition = condition | (F.col(colonne) == pseudo)
                elif (couche, table) in identifiants:
                    condition = F.expr(identifiants[couche, table]) == identifiant
                elif "employe_sk" in df.columns:
                    de_la_cible = F.col("employe_sk").isin(cls.cles_cible)
                    condition = de_la_cible if qui == "cible" else ~de_la_cible
                else:
                    continue
                comptes[f"{couche}.{table}", reglage, qui] = df.where(condition).count()
        comptes["silver.postes", "v1", "toutes"] = c.lire(spark, "silver", "postes").count()
        return comptes

    def verifier_rien_n_a_change(self):
        self.assertEqual(self.compter_tout(), self.avant)
        self.assertTrue(all(point.is_dir() for point in self.points_score))

    def test_a_immediat_refuse_si_un_flux_tourne(self):
        flux_actif()
        try:
            self.assertEqual(lancer(["--immediat"])[0], 2)
        finally:
            flux_arrete()
        self.verifier_rien_n_a_change()

    def test_b_immediat_refuse_si_silver_n_a_pas_tout_lu(self):
        """silver_activites (v2) a déjà servi mais n'a pas lu bronze.activites : un VACUUM sans délai lui retirerait des
        fichiers. Le refus dit quel travail lancer d'abord ; l'effacement à 7 jours, lui, n'en dépend pas."""
        point = Path(silver.point_de_reprise("silver_activites", "v2", "bronze"))
        (point / "offsets").mkdir(parents=True)
        (point / "metadata").write_text(json.dumps({"id": f"essai-effacement-{uuid.uuid4().hex}"}), encoding="utf-8")
        (point / "offsets" / "0").write_text("v1", encoding="utf-8")
        try:
            code, sortie = lancer(["--immediat"])
        finally:
            shutil.rmtree(point)
        self.assertEqual(code, 2)
        self.assertIn("silver_activites (v2) : 2 message(s)", sortie)
        self.assertIn("« ./vigie.sh travail silver reglage=v2 »", sortie)
        self.verifier_rien_n_a_change()

    def test_c_refuse_tant_que_bronze_n_a_pas_copie_le_cdc(self):
        """La suppression portée par Debezium est dans le topic CDC mais pas encore dans Bronze : copiée après la purge,
        elle resterait dans bronze.cdc_rh avec l'identifiant en clair. Aucun des deux modes ne part, et le message ne
        cite que le topic et le nombre de messages."""
        produire(self.topic_cdc, {"id_employe": self.cible_id}, {"op": "d", "before": {"id_employe": self.cible_id}, "after": None})
        for options in ([], ["--immediat"]):
            with self.subTest(options=options):
                code, sortie = lancer(options)
                self.assertEqual(code, 2)
                self.assertIn(f"{self.topic_cdc}|0 : 1 message(s)", sortie)
                self.assertIn("« ./vigie.sh travail bronze »", sortie)
                self.assertFalse(self.cible_id in sortie, "identifiant en clair dans la sortie")
        self.verifier_rien_n_a_change()
        self.assertTrue(bronze.copier(self.spark, effacement.REQUETE_CDC))
        type(self).avant = self.compter_tout()  # la suppression copiée porte l'identifiant en clair : à purger aussi
        self.assertEqual(self.avant["bronze.cdc_rh", "v1", "cible"], 2)

    def test_d_plus_rien_de_la_personne(self):
        for (table, _, qui), n in self.avant.items():
            if qui == "cible":
                self.assertGreater(n, 0, f"{table} : la personne doit y être avant l'effacement")
        code, sortie = lancer(["--immediat"])
        self.assertEqual(code, 0)
        apres = self.compter_tout()
        for cle, n in self.avant.items():  # silver.postes : le titulaire devient NULL, le poste reste (compté dans « toutes »)
            self.assertEqual(apres[cle], 0 if cle[2] == "cible" else n, cle)
        m = mesures(self.lac, "effacement")
        lignes_cible = sum(n for (table, _, qui), n in self.avant.items() if qui == "cible" and table != "silver.postes")
        self.assertEqual((m["effacement_nb_personnes"], m["effacement_nb_lignes"], m["effacement_nb_restantes"]),
                         (1, lignes_cible, 0))
        self.assertEqual(m["effacement_nb_postes_liberes"], self.avant["silver.postes", "v1", "cible"])
        self.assertEqual((m["effacement_nb_alertes_publiees"], m["effacement_bronze_rh"]), (1, 1))
        self.assertEqual(c.executer("analytics", "SELECT employe_pseudo FROM public.alertes WHERE id_alerte = ANY(%s)",
                                    (self.publiees,)), [(self.autre,)])
        # L'état de la requête score gardait la personne : ses deux points de reprise sont partis, elle repartira de
        # gold.profils, déjà purgé.
        self.assertFalse(any(point.exists() for point in self.points_score))
        self.assertEqual(m["effacement_nb_points_score_supprimes"], 2)
        self.assertNotIn("l'arrêter, supprimer", sortie)
        self.assertFalse(self.cible_id in sortie, "identifiant en clair dans la sortie")
        self.verifier_fichiers()

    def verifier_fichiers(self):
        """Ni le pseudonyme ni l'identifiant ne restent dans un fichier du lac, données comme journal Delta."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        def textes(colonne: pa.ChunkedArray):
            t = colonne.type
            if pa.types.is_string(t) or pa.types.is_large_string(t):
                return [v for v in colonne.to_pylist() if v is not None]
            if pa.types.is_binary(t) or pa.types.is_large_binary(t):
                return [v.decode("utf-8", "replace") for v in colonne.to_pylist() if v is not None]
            if pa.types.is_nested(t):
                return [json.dumps(colonne.to_pylist(), default=str)]
            return []

        cherches = (self.cible, self.cible_id)
        racine = self.lac / "lac"
        vus = 0
        for fichier in racine.rglob("*"):
            if not fichier.is_file():
                continue
            relatif = fichier.relative_to(racine).as_posix()
            self.assertFalse(any(x in relatif for x in cherches), relatif)
            if "/_delta_log/" in f"/{relatif}" and fichier.suffix in (".json", ".crc"):
                contenu = fichier.read_bytes()
                self.assertFalse(any(x.encode() in contenu for x in cherches), relatif)
            elif fichier.suffix == ".parquet" and "_delta_log" not in relatif:
                vus += 1
                for colonne in pq.read_table(fichier).columns:
                    for texte in textes(colonne):
                        self.assertFalse(any(x in texte for x in cherches), relatif)
        self.assertGreater(vus, 20)

    def test_e_une_seconde_fois_ne_change_rien(self):
        """Seconde exécution, à 7 jours : rien de plus à supprimer. Bronze a bien tout copié, même si la purge a retiré le
        dernier message du topic CDC (lu dans le point de reprise de bronze_cdc). Le flux tient le point de reprise de
        score (v1) : il reste, et le travail dit comment le supprimer à la main."""
        avant = self.compter_tout()
        point = faux_point_score("v1")
        try:
            with c.verrou("score"):  # comme le flux continu, qui le tient pendant toute la vie de la requête
                code, sortie = lancer([])
            self.assertEqual(code, 0)
            self.assertTrue(point.is_dir())
            self.assertIn(f"l'arrêter, supprimer {c.point_reprise('score', 'v1')}", sortie)
        finally:
            shutil.rmtree(point, ignore_errors=True)
        self.assertEqual(self.compter_tout(), avant)
        m = mesures(self.lac, "effacement")
        self.assertEqual((m["effacement_nb_lignes"], m["effacement_nb_postes_liberes"], m["effacement_nb_alertes_publiees"],
                          m["effacement_nb_restantes"], m["effacement_retention_heures"]), (0, 0, 0, 0, 168))
        self.assertEqual(m["effacement_nb_points_score_supprimes"], 0)

    def test_f_consignes_pour_le_flux(self):
        consignes = effacement.consignes_flux()
        self.assertEqual(len(consignes), 2)
        self.assertIn(c.point_reprise("score", "v1"), consignes[0])
        self.assertIn(c.point_reprise("score", "v2"), consignes[1])


@unittest.skipUnless(AVEC_PG, "PostgreSQL du workflow Essais absent : les décisions des analystes y sont")
class TestMaintenance(unittest.TestCase):
    ALERTES = {"A": (date(2009, 1, 5), None), "B": (date(2009, 1, 5), ("confirmee", 0)),
               "C": (RECENT.date(), ("ecartee", 90)), "D": (RECENT.date(), ("ecartee", 1))}  # (jour, (décision, il y a n jours))

    @classmethod
    def setUpClass(cls):
        cls.spark = spark = session()
        cls.lac = lac_temporaire()
        ajouter(spark, "silver", "activites", [{"horodatage": RECENT, "jour": RECENT.date()}])
        for jour in (RECENT.date(), RECENT.date(), date(2010, 1, 4), date(2010, 1, 4)):  # un fichier par ajout
            ajouter(spark, "silver", "quarantaine", [{"jour_rejet": jour, "rejete_le": datetime.combine(jour, datetime.min.time())}])
        cls.ids = {nom: f"essai-gold-maintenance-{nom}" for nom in cls.ALERTES}
        ajouter(spark, "gold", "alertes", [{"id_alerte": cls.ids[nom], "jour": jour} for nom, (jour, _) in cls.ALERTES.items()])
        for nom, (_, decision) in cls.ALERTES.items():
            if decision:
                c.executer("analytics", "INSERT INTO enquete.decisions (id_alerte, decide_le, statut, motif, decide_par) "
                                        "VALUES (%s, now() - %s * interval '1 day', %s, 'décision de l''essai', 'essai-gold-maintenance')",
                           (cls.ids[nom], decision[1], decision[0]))

    @classmethod
    def tearDownClass(cls):
        flux_arrete()
        c.executer("analytics", "DELETE FROM enquete.decisions WHERE decide_par = 'essai-gold-maintenance'")
        os.environ.pop("VIGIE_PURGE", None)

    def restantes(self) -> tuple[int, set]:
        quarantaine = c.lire(self.spark, "silver", "quarantaine").count()
        alertes = {r[0] for r in c.lire(self.spark, "gold", "alertes").select("id_alerte").collect()}
        return quarantaine, {nom for nom, i in self.ids.items() if i in alertes}

    def test_a_retention_courte_refusee_si_un_flux_tourne(self):
        flux_actif()
        try:
            self.assertEqual(maintenance.main(["--retention-heures", "0"]), 2)
        finally:
            flux_arrete()
        with self.assertRaises(SystemExit):
            maintenance.main(["--retention-heures", "-1"])

    def test_b_compter_sans_supprimer(self):
        os.environ["VIGIE_PURGE"] = "compter"
        self.assertEqual(maintenance.main(["--retention-heures", "0"]), 0)
        m = mesures(self.lac, "maintenance")
        self.assertEqual((m["maintenance_lignes_trop_anciennes"], m["maintenance_lignes_purgees"], m["maintenance_nb_echecs"]), (4, 0, 0))
        self.assertEqual((m["maintenance_nb_tables"], m["maintenance_purge_appliquee"], m["maintenance_retention_heures"]), (3, 0, 0))
        self.assertLess(m["maintenance_fichiers_actifs_apres"], m["maintenance_fichiers_actifs_avant"])  # OPTIMIZE a regroupé
        self.assertEqual(m["maintenance_fichiers_apres"], m["maintenance_fichiers_actifs_apres"])  # VACUUM 0 h : rien d'inutile
        self.assertEqual(self.restantes(), (4, set(self.ALERTES)))

    def test_c_appliquer(self):
        os.environ["VIGIE_PURGE"] = "appliquer"
        self.assertEqual(maintenance.main(["--retention-heures", "0"]), 0)
        m = mesures(self.lac, "maintenance")
        self.assertEqual((m["maintenance_lignes_trop_anciennes"], m["maintenance_lignes_purgees"]), (4, 4))
        self.assertEqual(self.restantes(), (2, {"B", "D"}))  # confirmée gardée ; écartée depuis moins de 2 mois gardée
        jours = {r[0] for r in c.lire(self.spark, "silver", "quarantaine").select("jour_rejet").collect()}
        self.assertEqual(jours, {RECENT.date()})


if __name__ == "__main__":
    unittest.main(verbosity=2)
