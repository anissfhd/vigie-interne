"""Évaluation sur la période de test : une seule lecture par session, après la décision de mise en service (décision D9).

Le test est lu pour la règle simple et pour chaque modèle enregistré de la session, avec les seuils fixés sur la
validation : rien n'y est choisi ni réglé. Les mesures portent le préfixe test_ ; chaque exécution et chaque version lue
reçoit l'étiquette test_lu_le. Chaque lecture est une exécution MLflow (genre lecture_test), ouverte avant la première
ligne du test : une lecture interrompue compte donc aussi (son exécution reste « FAILED »). Une deuxième lecture de la
même session demande --confirmer-test, et toutes sont comptées dans les mesures du rapport.

    python -m vigie.modele.evaluation --reglage v1 [--session <identifiant>] [--confirmer-test]
"""
from __future__ import annotations

import argparse
import sys
import time

import mlflow
from mlflow.entities import Metric

from vigie import config
from vigie.modele import bilan, periodes, registre, service
from vigie.profil import REGLAGES, VARIABLES
from vigie.traitements import commun

TIRAGES = 1000


def verifier_decision(session: str) -> list:
    """Le test ne s'ouvre qu'après une décision sur cette session : sinon il pourrait encore influencer le choix."""
    decisions = [d for d in registre.executions("promotion", session=session)
                 if d.data.tags.get("decision") in ("promu", "refuse", "deja_en_service")]
    if not decisions:
        raise bilan.Arret(f"aucune décision de mise en service pour la session {session} : lancer d'abord « promotion »")
    return decisions


def consigner(execution: str, mesures: dict[str, float], lu_le: str) -> None:
    """Ajoute les mesures test_ à une exécution déjà terminée, en un seul envoi."""
    instant = int(time.time() * 1000)
    client = registre.client()
    client.log_batch(execution, metrics=[Metric(cle, valeur, instant, 0) for cle, valeur in sorted(mesures.items())])
    client.set_tag(execution, "test_lu_le", lu_le)


def evaluer(notes: bilan.Notes, seuils: dict[int, float], budget: int) -> bilan.Bilan:
    """Mesures du test avec les seuils de la validation. Le nombre d'alertes observé est publié, même loin du budget."""
    return bilan.evaluer(notes, seuils, periodes.jours_ouvres("test"), budget, tirages=TIRAGES)


def executer(reglage: str, session: str | None, confirmer: bool) -> None:
    debut, spark = time.monotonic(), commun.session(f"evaluation-{reglage}")
    session = session or registre.derniere_session(reglage)
    if session is None:
        raise bilan.Arret(f"aucune session d'apprentissage terminée pour le réglage {reglage}")
    verifier_decision(session)
    regles = registre.executions("regle", session=session)
    versions = registre.versions(session)
    deja = len(registre.executions("lecture_test", session=session))  # terminées ou non : une lecture commencée compte
    if not deja and any("test_lu_le" in v.tags for v in versions):
        deja = 1  # mesures du test déjà posées sans exécution lecture_test : cette lecture-là compte aussi
    bilan.autoriser_lecture(deja, confirmer)
    lectures = len(registre.executions("lecture_test")) + 1  # toutes sessions confondues, celle-ci comprise
    if not regles or not versions:
        raise bilan.Arret(f"session {session} incomplète : règle ou modèles absents")

    lu_le = registre.maintenant()
    bilans = {}
    # La lecture est notée avant d'ouvrir le test : si elle s'interrompt, son exécution reste (« FAILED ») et la suivante
    # demande --confirmer-test.
    with mlflow.start_run(experiment_id=registre.experience(), run_name=f"lecture du test {lectures}",
                          tags={"genre": "lecture_test", "session": session, "reglage": reglage, "test_lu_le": lu_le,
                                "confirmee": "oui" if confirmer else "non"}):
        mlflow.log_metrics({"numero_lecture": lectures, "numero_lecture_session": deja + 1})
        test = periodes.test(spark, reglage, periodes.version_gold(spark, reglage)).select(
            *periodes.COLONNES_EVALUATION, *VARIABLES).cache()
        for v in versions:
            en_service = service.charger(reglage, str(v.version))
            b = evaluer(periodes.rapatrier(service.noter(test, en_service)), registre.seuils_version(v.tags),
                        int(v.tags.get("budget_jour", bilan.budget_jour())))
            bilans[v.tags["algorithme"]] = (str(v.version), b)
            consigner(v.run_id, bilan.avec_prefixe("test", b.resume), lu_le)
            registre.etiqueter_version(str(v.version), {"test_lu_le": lu_le})
        regle = regles[0]
        b = evaluer(periodes.rapatrier(test.withColumn("score", periodes.score_regle())),
                    registre.seuils_version(regle.data.tags), int(regle.data.tags.get("budget_jour", bilan.budget_jour())))
        bilans[bilan.REGLE] = (None, b)
        consigner(regle.info.run_id, bilan.avec_prefixe("test", b.resume), lu_le)
        test.unpersist()
    periodes.ecrire_bilans(spark, session, reglage, "test", bilans, detections=True)

    r = f"evaluation_{reglage}"
    sortie = {f"{r}_session": session, f"{r}_nb_lectures_test": lectures, f"{r}_nb_lectures_session": deja + 1,
              f"{r}_lecture_confirmee": "oui" if confirmer else "non", f"{r}_duree_s": round(time.monotonic() - debut, 1)}
    for algorithme, (numero, b) in bilans.items():
        sortie.update({f"{r}_{algorithme}_{cle}": v for cle, v in bilan.avec_prefixe("test", b.resume).items()})
        if numero:
            sortie[f"{r}_{algorithme}_version"] = int(numero)
    config.ecrire_mesures(f"evaluation_{reglage}", bilan.rapport(sortie))
    if lectures > 1:
        print(f"attention : lecture n° {lectures} du test, à signaler dans le rapport", file=sys.stderr)
    print(f"evaluation {reglage} : session {session}, {len(bilans)} scores évalués sur le test")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Évaluation sur le test, après la décision de mise en service.")
    parser.add_argument("--reglage", choices=sorted(REGLAGES), help="réglage des variables (défaut : celui en service)")
    parser.add_argument("--session", help="session d'apprentissage (défaut : la dernière terminée pour ce réglage)")
    parser.add_argument("--confirmer-test", action="store_true",
                        help="permet une nouvelle lecture du test pour une session déjà évaluée ; elle sera comptée")
    arguments = parser.parse_args(argv)
    return bilan.lancer("evaluation", executer, commun.reglage_demande(arguments.reglage), arguments.session,
                        arguments.confirmer_test)


if __name__ == "__main__":
    sys.exit(main())
