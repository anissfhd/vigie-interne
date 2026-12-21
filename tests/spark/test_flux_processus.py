"""Processus du conteneur spark-flux (vigie.traitements.flux.main) : démarrage des trois groupes, verrous des points de
reprise, échec d'une requête puis relance du groupe, écouteur de supervision, arrêt propre sur SIGTERM avec le code 0.
Bronze et Silver sont remplacés par des requêtes inventées ; score est la vraie requête, sur un lac vide."""
import os
import signal
import threading
import time
import unittest

from commun import lac_temporaire, session

from vigie.traitements import commun as c
from vigie.traitements import flux

NOMS = [nom for groupe in flux.GROUPES for nom in flux.REQUETES[groupe]]


def etats() -> dict:
    return dict(c.executer("analytics", "SELECT flux, etat FROM supervision.flux_etat WHERE flux = ANY(%s)", (NOMS,)))


def repos_score() -> bool:
    """La vraie requête score, sur un lac vide, ne trouve jamais de donnée : Spark appelle onQueryIdle après 10 s."""
    lignes = c.executer("analytics", "SELECT repos_le IS NOT NULL FROM supervision.flux_etat WHERE flux = 'score'")
    return bool(lignes and lignes[0][0])


class TestProcessus(unittest.TestCase):
    def setUp(self):
        self.dossier = lac_temporaire()
        self.spark = session()
        self.appels = {"silver": 0}
        self.fins = []
        for nom, valeur in (("ATTENTE_MIN_S", 1), ("BATTEMENT_S", 1)):
            self.addCleanup(setattr, flux, nom, getattr(flux, nom))
            setattr(flux, nom, valeur)
        self.addCleanup(flux.FABRIQUES.update, dict(flux.FABRIQUES))
        flux.FABRIQUES.update(bronze=self.bronze, silver=self.silver)
        d_origine = flux.noter_fin
        self.addCleanup(setattr, flux, "noter_fin", d_origine)

        def noter_fin(nom, etat, message, id_requete="-"):
            self.fins.append((nom, etat, message))
            d_origine(nom, etat, message, id_requete)

        flux.noter_fin = noter_fin
        self.addCleanup(c.executer, "analytics", "DELETE FROM supervision.flux_etat WHERE flux = ANY(%s)", (NOMS,))
        self.addCleanup(c.executer, "analytics", "DELETE FROM supervision.lots_flux WHERE flux = ANY(%s)", (NOMS,))

    def requete(self, nom, echoue=False):
        """Requête inventée : un compteur, et une panne au premier lot si demandé."""
        def lot(df, numero):
            if echoue:
                raise RuntimeError("échec simulé de " + nom)

        return (self.spark.readStream.format("rate").option("rowsPerSecond", 20).load()
                .writeStream.queryName(nom).foreachBatch(lot).trigger(processingTime="1 second")
                .option("checkpointLocation", str(self.dossier / "points_essai" / nom)).start())

    def bronze(self, spark, reglage):
        return [self.requete(nom) for nom in flux.REQUETES["bronze"]]

    def silver(self, spark, reglage):
        self.appels["silver"] += 1
        return [self.requete("silver_rh"), self.requete("silver_postes"),
                self.requete("silver_activites", echoue=self.appels["silver"] == 1)]

    def test_groupes_echec_relance_verrous_supervision_et_sigterm(self):
        constats, fini, recus = {}, threading.Event(), []
        # Filet : si flux.main rendait la main avant le signal, SIGTERM ne doit pas tuer l'essai.
        self.addCleanup(signal.signal, signal.SIGTERM, signal.getsignal(signal.SIGTERM))
        signal.signal(signal.SIGTERM, lambda *_: recus.append("hors de flux.main"))

        def observer():
            try:
                limite = time.monotonic() + 240
                while time.monotonic() < limite:
                    actifs = {q.name for q in self.spark.streams.active}
                    if self.appels["silver"] >= 2 and actifs >= set(NOMS) and set(etats().values()) == {"actif"} \
                            and len(etats()) == len(NOMS):
                        break
                    time.sleep(0.5)
                constats["actifs"] = {q.name for q in self.spark.streams.active}
                constats["etats"] = etats()
                pris = []
                for nom in ("bronze_activites", "silver_activites", "score"):
                    try:
                        with c.verrou(nom):
                            pass
                    except c.Occupe:
                        pris.append(nom)
                constats["pris"] = pris
                time.sleep(3)  # quelques micro-lots pour supervision.lots_flux
                limite = time.monotonic() + 90
                while not repos_score() and time.monotonic() < limite:
                    time.sleep(1)
                constats["repos_score"] = repos_score()
            except Exception as erreur:  # noqa: BLE001 - rapporté au fil principal
                constats["erreur"] = erreur
            finally:
                if not fini.is_set():
                    os.kill(os.getpid(), signal.SIGTERM)

        avant = signal.getsignal(signal.SIGTERM)
        threading.Thread(target=observer, daemon=True).start()
        debut = time.monotonic()
        try:
            code = flux.main(["--intervalle", "0.5", "--reglage", "v1"])
        finally:
            fini.set()
        print(f"\nflux.main : code {code} après {time.monotonic() - debut:.0f} s ; constats {constats}", flush=True)

        self.assertNotIn("erreur", constats)
        self.assertEqual((code, recus), (0, []))
        self.assertEqual(constats["actifs"], set(NOMS))
        self.assertEqual(constats["etats"], {nom: "actif" for nom in NOMS})
        self.assertEqual(constats["pris"], ["bronze_activites", "silver_activites", "score"])
        self.assertTrue(constats["repos_score"], "onQueryIdle de score non noté dans supervision.flux_etat.repos_le")
        self.assertEqual(self.appels["silver"], 2, "groupe silver relancé une fois après l'échec")
        erreurs = [f for f in self.fins if f[1] == "erreur"]  # boucle principale, puis écouteur
        self.assertEqual({f[0] for f in erreurs}, {"silver_activites"})
        self.assertTrue(any("échec simulé" in (f[2] or "") for f in erreurs), erreurs)
        freres = {f[0] for f in self.fins if f[1] == "arrete" and "après l'échec" in (f[2] or "")}
        self.assertEqual(freres, {"silver_rh", "silver_postes"})

        self.assertEqual(self.spark.streams.active, [])
        time.sleep(2)  # l'écouteur écrit dans son propre fil
        self.assertEqual(etats(), {nom: "arrete" for nom in NOMS})
        for nom in ("bronze_activites", "silver_activites", "score"):
            with c.verrou(nom):  # rendus à l'arrêt
                pass
        lots = dict(c.executer("analytics", "SELECT flux, count(*) FROM supervision.lots_flux WHERE flux = ANY(%s) "
                                            "GROUP BY flux", (NOMS,)))
        self.assertGreater(lots.get("bronze_activites", 0), 0)
        self.assertEqual(signal.getsignal(signal.SIGTERM), avant)


if __name__ == "__main__":
    unittest.main(exit=True, verbosity=2)
