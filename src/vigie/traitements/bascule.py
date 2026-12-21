"""Travail « bascule » : met en service une autre version des traitements (traitements.md 8.5).

    python -m vigie.traitements.bascule --vers v1|v2

Deux cas sont permis :
- retour arrière : la version demandée était en service juste avant et a été remplacée il y a moins de 7 jours
  (« kappa annuler ») ; aucun autre contrôle, on revient à ce qui marchait. Annuler un retour arrière n'en est pas un :
  repartir vers la version abandonnée demande les mêmes contrôles qu'une première bascule ;
- sinon, deux conditions : la dernière comparaison du rejeu (travail comparaison) a moins de 24 h et aucun contrôle
  bloquant faux ; le dernier verdict qualité de la version demandée, sans compter « aucune_nouveaute », est conforme
  ou une dérogation.
Modèle mis en service avec la version (modele_pour) : celui en service s'il a appris sur les mêmes variables ; sinon le
candidat appris sur ces variables, s'il bat la règle simple sur la validation (décision de la promotion) ; sinon la
règle simple. Pendant le rejeu, la promotion de la v2 n'écrit rien dans supervision.versions_actives : c'est ici que
son modèle entre en service, et la notation de la v2 a noté avec le même choix.
La bascule ajoute dans supervision.versions_actives une ligne ('traitements', version), et une ligne ('modele', ...) si
le modèle change, dans une même transaction. Le flux continu (vigie.traitements.flux) suit cette table : il arrête
silver et score, puis les relance avec le nouveau réglage ; le nouveau score part muet jusqu'à la dernière position de
l'ancien, donc aucune alerte n'est envoyée deux fois.
Code 0 : bascule faite, ou version déjà en service. Code 2 : condition non remplie, raisons affichées.

Aucun calcul Spark ici : seulement PostgreSQL, et MLflow pour connaître les variables d'un modèle.
"""
from __future__ import annotations

import argparse
import sys
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from vigie import config, promotion

REGLE = promotion.REGLE
RETOUR_POSSIBLE = timedelta(days=7)
FRAICHEUR_COMPARAISON = timedelta(hours=24)
VERDICTS_ACCEPTES = ("conforme", "derogation")
ALIAS_CANDIDAT = "candidat"
MOTIF_RETOUR = "retour arrière"


@dataclass
class Faits:
    """Ce que lit la bascule dans supervision. Les listes vont de la ligne la plus récente à la plus ancienne."""
    vers: str
    traitements: list[tuple[str, datetime, str]]     # (version, active_depuis, motif)
    modeles: list[tuple[str, datetime]]
    comparaison_le: datetime | None = None
    bloquants_faux: list[str] = field(default_factory=list)
    verdict: tuple[str, str] | None = None            # (id_verdict, code)

    @property
    def actif(self) -> str | None:
        return self.traitements[0][0] if self.traitements else None

    @property
    def modele_actif(self) -> str:
        return self.modeles[0][0] if self.modeles else REGLE


def retour_arriere(faits: Faits, maintenant: datetime) -> bool:
    """La version demandée vient d'être remplacée : y revenir ne demande pas de nouvelle comparaison."""
    return (len(faits.traitements) >= 2 and faits.traitements[1][0] == faits.vers
            and faits.traitements[0][1] > maintenant - RETOUR_POSSIBLE
            and not faits.traitements[0][2].startswith(MOTIF_RETOUR))


def raisons_de_refus(faits: Faits, maintenant: datetime) -> list[str]:
    raisons = []
    if faits.comparaison_le is None:
        raisons.append("aucune comparaison du rejeu : lancer d'abord le travail comparaison")
    elif faits.comparaison_le < maintenant - FRAICHEUR_COMPARAISON:
        raisons.append(f"dernière comparaison trop ancienne ({faits.comparaison_le:%Y-%m-%d %H:%M}, plus de 24 h)")
    if faits.bloquants_faux:
        raisons.append(f"contrôles bloquants faux dans la dernière comparaison : {', '.join(faits.bloquants_faux)}")
    if faits.verdict is None:
        raisons.append(f"aucun verdict qualité pour {faits.vers}")
    elif faits.verdict[1] not in VERDICTS_ACCEPTES:
        raisons.append(f"dernier verdict qualité de {faits.vers} : {faits.verdict[1]} ({faits.verdict[0]})")
    return raisons


def modele_avant(faits: Faits) -> str | None:
    """Modèle en service au moment où la version actuelle a remplacé la version demandée."""
    if not faits.traitements:
        return None
    depuis = faits.traitements[0][1]
    precedents = [version for version, le in faits.modeles if le < depuis]
    return precedents[0] if precedents else None


def modele_pour(reglage: str, actif: str, variables_de, candidat_pour) -> tuple[str, str]:
    """(version du modèle qui note les variables `reglage`, explication), quand `actif` est le modèle en service.

    `variables_de(version)` : réglage des variables d'un modèle MLflow (étiquette version_variables), None si inconnu.
    `candidat_pour(reglage)` : version du candidat appris sur ce réglage et meilleur que la règle simple, ou None.
    Un modèle appris sur d'autres variables ne doit jamais noter (service.charger le refuse) : à défaut, la règle simple,
    valable pour tous les réglages. La bascule et la notation d'un réglage hors service (rejeu) font le même choix.
    """
    if actif != REGLE and variables_de(actif) == reglage:
        return actif, f"modèle déjà en service, appris sur les variables {reglage}"
    candidat = candidat_pour(reglage)
    if candidat is not None:
        return candidat, f"candidat appris sur les variables {reglage}, meilleur que la règle simple"
    if actif == REGLE:
        return REGLE, f"règle simple déjà en service : aucun candidat appris sur les variables {reglage} ne la bat"
    return REGLE, f"aucun modèle appris sur les variables {reglage} ne bat la règle simple : règle simple"


def choisir_modele(faits: Faits, retour: bool, variables_de, candidat_pour) -> tuple[str, str]:
    """(version du modèle à mettre en service avec faits.vers, explication). Un retour arrière reprend d'abord le modèle
    en service avant la bascule annulée ; sinon, ou s'il ne lit pas ces variables, le choix de modele_pour."""
    if retour:
        avant = modele_avant(faits)
        if avant == REGLE:
            return REGLE, "règle simple, en service avant la bascule annulée"
        if avant is not None and variables_de(avant) == faits.vers:
            return avant, f"modèle en service avant la bascule annulée, appris sur les variables {faits.vers}"
    return modele_pour(faits.vers, faits.modele_actif, variables_de, candidat_pour)


# --- PostgreSQL et MLflow ---------------------------------------------------------------------------------------------

def lire_faits(curseur, vers: str) -> Faits:
    curseur.execute("SELECT version, active_depuis, motif FROM supervision.versions_actives WHERE domaine = 'traitements' "
                    "ORDER BY active_depuis DESC")
    traitements = curseur.fetchall()
    curseur.execute("SELECT version, active_depuis FROM supervision.versions_actives WHERE domaine = 'modele' "
                    "ORDER BY active_depuis DESC")
    faits = Faits(vers, traitements, curseur.fetchall())
    curseur.execute("SELECT max(compare_le) FROM supervision.comparaisons_rejeu")
    faits.comparaison_le = curseur.fetchone()[0]
    if faits.comparaison_le is not None:
        curseur.execute("SELECT code FROM supervision.comparaisons_rejeu WHERE compare_le = %s AND bloquant "
                        "AND conforme IS NOT TRUE ORDER BY code", (faits.comparaison_le,))
        faits.bloquants_faux = [code for (code,) in curseur.fetchall()]
    curseur.execute("SELECT id_verdict, code FROM supervision.verdicts_qualite WHERE reglage = %s "
                    "AND code <> 'aucune_nouveaute' ORDER BY rendu_le DESC LIMIT 1", (vers,))
    faits.verdict = curseur.fetchone()
    return faits


def variables_mlflow(version: str) -> str | None:
    import mlflow

    from vigie.modele.service import NOM_MODELE

    return mlflow.MlflowClient().get_model_version(NOM_MODELE, version).tags.get("version_variables")


def candidat_valable(etiquettes: dict, reglage: str) -> bool:
    """Étiquettes de la version qui porte l'alias candidat : apprise sur ces variables, et meilleure que la règle simple
    sur la validation (decision et motif_decision, posées par la promotion). Un candidat refusé seulement face au modèle
    en service reste un bon choix pour un autre réglage : ce modèle-là ne lit pas ses variables."""
    return (etiquettes.get("version_variables") == reglage
            and promotion.bat_la_regle(etiquettes.get("decision"), etiquettes.get("motif_decision")))


def candidat_mlflow(reglage: str) -> str | None:
    import mlflow

    from vigie.modele.service import NOM_MODELE

    try:
        version = mlflow.MlflowClient().get_model_version_by_alias(NOM_MODELE, ALIAS_CANDIDAT)
    except mlflow.exceptions.MlflowException:
        return None  # pas de candidat
    return str(version.version) if candidat_valable(version.tags, reglage) else None


def inscrire(curseur, vers: str, modele: str | None, motif: str) -> None:
    """Même transaction, donc même active_depuis : le flux ne voit jamais le nouveau réglage avec l'ancien modèle."""
    if modele is not None:
        curseur.execute("INSERT INTO supervision.versions_actives (domaine, version, motif) VALUES ('modele', %s, %s)",
                        (modele, motif))
    curseur.execute("INSERT INTO supervision.versions_actives (domaine, version, motif) VALUES ('traitements', %s, %s)",
                    (vers, motif))


def main(argv=None, variables_de=variables_mlflow, candidat_pour=candidat_mlflow) -> int:
    parseur = argparse.ArgumentParser(description="Met en service une autre version des traitements.")
    parseur.add_argument("--vers", required=True, choices=("v1", "v2"), help="version à mettre en service")
    vers = parseur.parse_args(argv).vers
    try:
        return basculer(vers, variables_de, candidat_pour)
    except Exception as erreur:  # noqa: BLE001 - PostgreSQL ou MLflow injoignable : rien n'a été écrit
        print(f"bascule vers {vers} impossible : {type(erreur).__name__} : {erreur}")
        return 2


def basculer(vers: str, variables_de, candidat_pour) -> int:
    maintenant = datetime.now(timezone.utc)
    with closing(config.pg("analytics")) as connexion, connexion, connexion.cursor() as curseur:
        curseur.execute("LOCK TABLE supervision.versions_actives IN SHARE ROW EXCLUSIVE MODE")  # deux bascules à la fois
        faits = lire_faits(curseur, vers)
        if faits.actif == vers:
            print(f"bascule : {vers} est déjà en service, rien à faire")
            return 0
        retour = retour_arriere(faits, maintenant)
        raisons = [] if retour else raisons_de_refus(faits, maintenant)
        if raisons:
            print(f"bascule vers {vers} refusée :")
            for raison in raisons:
                print(f"  - {raison}")
            return 2
        modele, pourquoi = choisir_modele(faits, retour, variables_de, candidat_pour)
        if retour:
            motif = f"{MOTIF_RETOUR} vers {vers} (remplacée le {faits.traitements[0][1]:%Y-%m-%d %H:%M})"
        else:
            motif = (f"bascule vers {vers} : comparaison du {faits.comparaison_le:%Y-%m-%d %H:%M} sans contrôle bloquant "
                     f"faux, verdict {faits.verdict[1]} ({faits.verdict[0]})")
        inscrire(curseur, vers, modele if modele != faits.modele_actif else None, f"{motif} ; modèle : {pourquoi}")
    print(f"bascule : {vers} en service ({motif}) ; modèle {modele} : {pourquoi}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
