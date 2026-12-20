"""Outils des tests Spark de Bronze, Silver et de la porte qualité (préfixe lac), et un essai de ces outils sans Spark.

Les messages sont fabriqués comme les écrivent le rejeu (activites.brutes, chiffré), Debezium (cdc.public.*, JSON sans
schéma, time.precision.mode=connect, aucune marque de suppression) et la publication du référentiel (ref.postes).
Données fictives de tests/fabrique.py seulement. Chaque fichier d'essai remet le coffre et le suivi comme il les a trouvés.
"""
import datetime as d
import hashlib
import json
import os
import unittest
from collections import Counter

from commun import fabrique, remplir_coffre  # en premier : chemins, clés de test et jeu d'essai

from vigie import pseudo
from vigie.sources.contrat import encoder

TOPICS = {"activites": "activites.brutes", "employes": "cdc.public.employes", "habilitations": "cdc.public.habilitations",
          "postes": "ref.postes"}
HORODATAGE_KAFKA = d.datetime(2026, 12, 20, 12, 0, 0)
ID_INCONNU = "INCONNU"
CLE_INCONNU = hashlib.sha256(b"vigie-essai|INCONNU").digest()
COLONNES_CDC = {"employes": ("id_employe", "fonction", "unite_fonctionnelle", "departement", "statut"),
                "habilitations": ("id_employe", "type_habilitation", "statut", "motif")}
CLES_CDC = {"employes": ("id_employe",), "habilitations": ("id_employe", "type_habilitation")}
IGNORER_ACTIVITES = ("kafka_horodatage", "id_lot", "traite_le")
IGNORER_POSTES = ("kafka_offset", "traite_le")
DEMANDE = "essai-lac-"  # préfixe des demandes d'effacement des tests


# --- Messages Kafka -----------------------------------------------------------------------------------------------------

def message(topic, partition, position, cle, valeur) -> dict:
    return {"topic": topic, "kafka_partition": partition, "kafka_offset": position, "kafka_cle": cle, "valeur": valeur}


def millisecondes(texte: str) -> int:
    """Date au format de Debezium avec time.precision.mode=connect : millisecondes depuis 1970 (heure UTC)."""
    return int(d.datetime.fromisoformat(texte).replace(tzinfo=d.timezone.utc).timestamp() * 1000)


def cle_cdc(table: str, valeurs: dict) -> str:
    return json.dumps({c: valeurs[c] for c in CLES_CDC[table]}, separators=(",", ":"))


def enveloppe(table: str, op: str, avant, apres, lsn: int) -> bytes:
    """Valeur d'un message de Debezium, sans schéma."""
    return json.dumps({
        "before": avant, "after": apres,
        "source": {"version": "3.0.0.Final", "connector": "postgresql", "name": "cdc", "ts_ms": 1766232000000 + lsn,
                   "snapshot": "true" if op == "r" else "false", "db": "rh", "schema": "public", "table": table,
                   "txId": 700 + lsn, "lsn": 24_000_000 + 8 * lsn, "xmin": None},
        "transaction": None, "op": op, "ts_ms": 1766232000000 + lsn}, separators=(",", ":")).encode()


def messages_cdc(changements=None, suppressions=(), topics=None) -> list[dict]:
    """Un message par changement RH (r pour la première version d'une clé, u ensuite), puis une suppression (op = d) par
    élément de `suppressions` : (table, valeurs de la clé). Une partition par topic, positions et LSN croissants."""
    topics = topics or TOPICS
    vus, positions, sortie = set(), Counter(), []

    def ajouter(table, cle, valeur):
        topic = topics[table]
        sortie.append(message(topic, 0, positions[topic], cle, valeur))
        positions[topic] += 1

    for ch in fabrique.changements() if changements is None else changements:
        table, v = ch["table"], ch["valeurs"]
        cle = cle_cdc(table, v)
        apres = {c: v[c] for c in COLONNES_CDC[table]}
        apres.update(date_effet=millisecondes(ch["date_effet"]), origine=v["origine"], modifie_le="2026-12-20T12:00:00.000000Z")
        op = "u" if (table, cle) in vus else "r"
        vus.add((table, cle))
        ajouter(table, cle, enveloppe(table, op, None, apres, len(sortie) + 1))
    for table, valeurs in suppressions:  # REPLICA IDENTITY DEFAULT : « before » ne garde que la clé primaire
        avant = {c: valeurs.get(c) for c in COLONNES_CDC[table]}
        ajouter(table, cle_cdc(table, valeurs), enveloppe(table, "d", avant, None, len(sortie) + 1))
    return sortie


def suppressions_de(id_employe: str) -> list[tuple]:
    """Suppressions envoyées par Debezium quand l'effacement retire l'employé (et ses droits, par cascade)."""
    droits = sorted({c["valeurs"]["type_habilitation"] for c in fabrique.changements()
                     if c["table"] == "habilitations" and c["valeurs"]["id_employe"] == id_employe})
    return [("habilitations", {"id_employe": id_employe, "type_habilitation": t}) for t in droits] + [("employes", {"id_employe": id_employe})]


def messages_postes(topic=TOPICS["postes"]) -> list[dict]:
    postes = sorted(fabrique.postes().values(), key=lambda p: p["id_poste"])
    return [message(topic, 0, rang, p["id_poste"], encoder(p)) for rang, p in enumerate(postes)]


def messages_activites(scelles=None, topic=TOPICS["activites"]) -> list[dict]:
    """Messages chiffrés dans l'ordre du rejeu, partition fabrique.partition(clé), positions continues par partition."""
    positions, sortie = Counter(), []
    for cle, valeur in fabrique.messages_scelles() if scelles is None else scelles:
        partition = fabrique.partition(cle)
        sortie.append(message(topic, partition, positions[partition], cle, valeur))
        positions[partition] += 1
    return sortie


def sceller(contenu, id_employe: str) -> tuple[str, bytes]:
    """(clé Kafka, valeur) d'un message de l'employé ; `contenu` : dict ou octets déjà encodés. INCONNU : clé technique."""
    brut = contenu if isinstance(contenu, bytes) else encoder(contenu)
    if id_employe == ID_INCONNU:
        return pseudo.PSEUDO_INCONNU, pseudo.sceller(brut, CLE_INCONNU, pseudo.PSEUDO_INCONNU)
    employe_pseudo, cle = fabrique.coffre()[id_employe]
    return employe_pseudo, pseudo.sceller(brut, cle, employe_pseudo)


# --- Lac -----------------------------------------------------------------------------------------------------------------

def ecrire_bronze(spark, table: str, messages: list[dict]) -> None:
    """Ajoute à la table Bronze les messages tels que la copie de Kafka les aurait écrits."""
    from vigie.traitements import commun, schemas

    lignes = [(m["topic"], m["kafka_partition"], m["kafka_offset"], m["kafka_cle"], m["valeur"], HORODATAGE_KAFKA,
               HORODATAGE_KAFKA, HORODATAGE_KAFKA.date()) for m in messages]
    commun.ecrire(spark.createDataFrame(lignes, schemas.BRONZE), "bronze", table, mode="append")


def reference(spark, table: str, reglage: str = "v1", lignes=None):
    """Table Silver attendue, calculée en Python pur par la fabrique (ou `lignes` si elles sont données)."""
    from vigie.traitements import schemas

    if lignes is None:
        lignes = fabrique.SILVER[table](reglage) if table == "activites" else fabrique.SILVER[table]()
    return spark.createDataFrame(list(lignes), schemas.TABLES[("silver", table)][0])


def comparer(test: unittest.TestCase, obtenu, attendu, ignorer=(), nom: str = "") -> None:
    """Égalité exacte, lignes répétées comprises (exceptAll dans les deux sens), sur les colonnes non ignorées."""
    colonnes = [c for c in attendu.columns if c not in ignorer]
    a, b = obtenu.select(*colonnes), attendu.select(*colonnes)
    en_trop, manquantes = a.exceptAll(b), b.exceptAll(a)
    n_trop, n_manquantes = en_trop.count(), manquantes.count()
    if n_trop or n_manquantes:
        test.fail(f"{nom} : {n_trop} lignes en trop, {n_manquantes} manquantes\n"
                  f"en trop : {en_trop.limit(3).collect()}\nmanquantes : {manquantes.limit(3).collect()}")
    test.assertEqual(a.count(), b.count(), nom)


# --- PostgreSQL -----------------------------------------------------------------------------------------------------------

def executer(base, requete, parametres=(), admin=False):
    from vigie.traitements import commun

    if admin:
        return commun.executer(base, requete, parametres, role="vigie_admin", mdp=os.environ["VIGIE_PG_MDP_ADMIN"])
    return commun.executer(base, requete, parametres)


def ajouter_inconnu() -> None:
    """Ligne technique du coffre : sa clé scelle les messages dont l'employé est absent de l'annuaire."""
    executer("rh", "INSERT INTO coffre.identites (id_employe, employe_pseudo, cle) VALUES (%s, %s, %s) "
                   "ON CONFLICT (id_employe) DO UPDATE SET cle = EXCLUDED.cle",
             (ID_INCONNU, pseudo.PSEUDO_INCONNU, CLE_INCONNU), admin=True)


def effacer(id_employe: str) -> str:
    """Comme l'effacement : la clé quitte le coffre, le pseudonyme entre au registre. Rend le pseudonyme."""
    employe_pseudo = fabrique.pseudo_de(id_employe)
    executer("rh", "DELETE FROM coffre.identites WHERE id_employe = %s", (id_employe,), admin=True)
    executer("rh", "INSERT INTO coffre.effacements (id_demande, employe_pseudo, empreinte_id) VALUES (%s, %s, %s) "
                   "ON CONFLICT DO NOTHING",
             (DEMANDE + id_employe, employe_pseudo, pseudo.empreinte_registre(fabrique.CLE_REGISTRE, id_employe)), admin=True)
    return employe_pseudo


def restaurer_coffre() -> None:
    executer("rh", "DELETE FROM coffre.effacements WHERE id_demande LIKE %s", (DEMANDE + "%",), admin=True)
    remplir_coffre()


def maintenant_pg():
    return executer("analytics", "SELECT now()")[0][0]


def nettoyer_supervision(depuis) -> None:
    """Retire le suivi écrit depuis `depuis` : les fichiers d'essai se suivent sur la même base."""
    for requete in ("DELETE FROM supervision.bilans_lots WHERE ecrit_le >= %s",  # contrôles : ON DELETE CASCADE
                    "DELETE FROM supervision.verdicts_qualite WHERE rendu_le >= %s",
                    "DELETE FROM supervision.cibles WHERE releve_le >= %s",
                    "DELETE FROM supervision.ecritures_tables WHERE ecrit_le >= %s"):
        executer("analytics", requete, (depuis,))


def bilans(depuis, reglage=None, source=None) -> list[dict]:
    """Bilans écrits depuis `depuis`, du plus ancien au plus récent."""
    lignes = executer("analytics", "SELECT id_requete, id_lot, source, reglage, nb_lus, nb_valides, nb_quarantaine, nb_doublons, "
                                   "nb_effaces, nb_tardifs, offsets_fin, id_verdict FROM supervision.bilans_lots "
                                   "WHERE ecrit_le >= %s ORDER BY ecrit_le, source", (depuis,))
    noms = ("id_requete", "id_lot", "source", "reglage", "nb_lus", "nb_valides", "nb_quarantaine", "nb_doublons", "nb_effaces",
            "nb_tardifs", "offsets_fin", "id_verdict")
    return [b for b in (dict(zip(noms, ligne)) for ligne in lignes)
            if (reglage is None or b["reglage"] == reglage) and (source is None or b["source"] == source)]


class TestOutilsLac(unittest.TestCase):
    """Les messages fabriqués suivent le contrat : sans cela, les autres essais ne prouveraient rien."""

    def test_activites_scellees_par_employe(self):
        messages = messages_activites()
        self.assertEqual(len(messages), len(fabrique.messages()))
        par_partition = Counter()
        for m, clair in zip(messages, fabrique.messages()):
            self.assertEqual(m["kafka_offset"], par_partition[m["kafka_partition"]])
            par_partition[m["kafka_partition"]] += 1
            self.assertEqual(m["kafka_cle"], fabrique.pseudo_de(clair["id_employe"]))
        premier = messages[0]
        cle = fabrique.coffre()[fabrique.messages()[0]["id_employe"]][1]
        self.assertEqual(json.loads(pseudo.ouvrir(premier["valeur"], cle, premier["kafka_cle"])), fabrique.messages()[0])

    def test_debezium(self):
        messages = messages_cdc(suppressions=suppressions_de("EMP0006"))
        self.assertEqual(len(messages), len(fabrique.changements()) + len(suppressions_de("EMP0006")))
        valeurs = [json.loads(m["valeur"]) for m in messages]
        self.assertEqual([v["source"]["lsn"] for v in valeurs], sorted({v["source"]["lsn"] for v in valeurs}))
        for topic in (TOPICS["employes"], TOPICS["habilitations"]):
            self.assertEqual([m["kafka_offset"] for m in messages if m["topic"] == topic], list(range(sum(m["topic"] == topic for m in messages))))
        premier = valeurs[0]
        self.assertEqual((premier["op"], premier["before"]), ("r", None))
        self.assertEqual(premier["after"]["date_effet"], millisecondes(fabrique.changements()[0]["date_effet"]))
        self.assertNotIn("nom_complet", premier["after"])
        self.assertEqual(json.loads(messages[-1]["kafka_cle"]), {"id_employe": "EMP0006"})
        self.assertEqual((valeurs[-1]["op"], valeurs[-1]["after"]), ("d", None))

    def test_postes(self):
        messages = messages_postes()
        self.assertEqual([m["kafka_cle"] for m in messages], sorted(fabrique.postes()))
        self.assertEqual(json.loads(messages[0]["valeur"])["id_poste"], messages[0]["kafka_cle"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
