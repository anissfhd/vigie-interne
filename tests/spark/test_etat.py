"""L'état du flux Spark : amorçage, arrêt, reprise, doublons, et égalité exacte avec le calcul par lot."""
import json
import os
import resource
import shutil
import tempfile
import time
import unittest
from pathlib import Path

from commun import evenements_enrichis, session
from pyspark.sql import functions as F

from vigie import pseudo
from vigie.profil import CONTROLES, REGLAGES, VARIABLES, VERSION_PROFIL, avancer
from vigie.traitements import etat

COUPURE = 1272672000  # 1er mai 2010 : avant, calcul par lot ; après, calcul en flux


def calculer_par_lot(evenements, profils=None):
    """Référence en Python pur. Rend les variables de chaque événement et les profils finaux."""
    profils, variables, vus = dict(profils or {}), {}, {}
    for e in sorted(evenements, key=etat.cle_ordre):
        employe = e["employe_pseudo"]
        profils[employe], variables[e["id_evenement"]] = avancer(profils.get(employe), e, REGLAGES["v1"])
        vus.setdefault(employe, []).append(e["id_evenement"])
    return profils, variables, vus


class TestEtatDuFlux(unittest.TestCase):
    def test_amorcage_arret_reprise_doublons_et_parite(self):
        spark, evenements = session(), evenements_enrichis()
        avant, apres = [e for e in evenements if e["ts"] < COUPURE], [e for e in evenements if e["ts"] >= COUPURE]
        profils, _, vus = calculer_par_lot(avant)
        _, reference, _ = calculer_par_lot(evenements)
        amorce = spark.createDataFrame(
            [(e, VERSION_PROFIL, etat.ecrire_json(p), etat.ecrire_json(vus[e][-etat.IDENTIFIANTS_GARDES:])) for e, p in profils.items()],
            etat.SCHEMA_AMORCE)

        dossier = Path(tempfile.mkdtemp(prefix="flux_"))
        self.addCleanup(shutil.rmtree, dossier, True)
        (dossier / "entree").mkdir()
        schema = ", ".join(f"{nom} {genre}" for nom, genre in etat.CONTEXTE.items())
        lots, taille = [], len(apres) // 10 + 1
        for debut in range(0, len(apres), taille):
            lot = apres[debut:debut + taille]
            # Renvoi du producteur : les 40 derniers messages du lot précédent arrivent une seconde fois.
            lots.append(lot + (apres[debut - 40:debut] if debut else avant[-40:]))

        def deposer(numeros):
            for n in numeros:
                chemin = dossier / "entree" / f"lot_{n:02d}.json"
                chemin.write_text("\n".join(json.dumps(e) for e in lots[n]), encoding="utf-8")
                os.utime(chemin, (1_700_000_000 + n, 1_700_000_000 + n))

        def lancer():
            flux = spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(str(dossier / "entree"))
            requete = (etat.calculer_variables(flux, "v1", amorce).writeStream.format("delta").outputMode("append")
                       .option("checkpointLocation", str(dossier / "reprise")).trigger(availableNow=True).start(str(dossier / "sortie")))
            requete.awaitTermination()
            self.assertIsNone(requete.exception())
            return [p.durationMs["triggerExecution"] for p in requete.recentProgress if p.numInputRows]

        deposer(range(5))
        durees = lancer()
        deposer(range(5, len(lots)))
        durees += lancer()  # même point de reprise : l'état vient du disque, pas de l'amorce

        obtenu = {l["id_evenement"]: l.asDict() for l in spark.read.format("delta").load(str(dossier / "sortie")).collect()}
        self.assertEqual(spark.read.format("delta").load(str(dossier / "sortie")).count(), len(apres))
        ecarts = [(e["id_evenement"], nom) for e in apres for nom in (*VARIABLES, *CONTROLES)
                  if obtenu[e["id_evenement"]][nom] != reference[e["id_evenement"]][nom]]
        self.assertEqual(ecarts, [])
        python_mo = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024
        print(f"\nflux : {len(apres)} événements en {len(durees)} micro-lots, {min(durees)} à {max(durees)} ms ; "
              f"plus gros processus fils : {python_mo:.0f} Mo")


class TestCryptographie(unittest.TestCase):
    def test_spark_ouvre_les_messages_scelles(self):
        spark, cle, autre = session(), pseudo.nouvelle_cle(), pseudo.nouvelle_cle()
        nom = pseudo.pseudo_employe(cle, "ABC0123")
        lignes = [(pseudo.sceller("échange n°1".encode(), cle, nom), cle, nom), (pseudo.sceller(b"a", cle, nom), autre, nom),
                  (pseudo.sceller(b"b", cle, nom), cle, pseudo.PSEUDO_INCONNU), (b"pas un message", cle, nom), (None, cle, nom)]
        resultat = spark.createDataFrame(lignes, "valeur BINARY, cle BINARY, kafka_cle STRING").selectExpr(
            "CAST(try_aes_decrypt(valeur, cle, 'GCM', 'DEFAULT', CAST(kafka_cle AS BINARY)) AS STRING) AS clair").collect()
        self.assertEqual([l.clair for l in resultat], ["échange n°1", None, None, None, None])

    def test_pseudonyme_de_poste_sans_fonction_python(self):
        spark, cle = session(), os.urandom(32)
        k = spark.createDataFrame([pseudo.blocs_hmac(cle)], "ipad BINARY, opad BINARY")
        postes = spark.createDataFrame([(f"PC-{n:04d}",) for n in range(500)], "id_poste STRING")
        lignes = postes.join(F.broadcast(k)).selectExpr("id_poste", """'P' || left(sha2(concat(opad, unhex(sha2(concat(ipad,
            CAST('vigie|poste|' || id_poste AS BINARY)), 256))), 256), 16) AS calcule""").collect()
        self.assertEqual([l.calcule for l in lignes], [pseudo.pseudo_poste(cle, l.id_poste) for l in lignes])


if __name__ == "__main__":
    debut = time.time()
    unittest.main(exit=True, verbosity=2)
