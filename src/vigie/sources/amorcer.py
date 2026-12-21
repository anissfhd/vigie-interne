"""Amorçage idempotent, lancé par « ./vigie.sh demarrer » dès que les services sont prêts (conteneur outils, rôle vigie_rh).

    python -m vigie.sources.amorcer [--dossier donnees/cert/prepare] [--attente 120]

1. Topics du contrat (docs/CONTRAT.md, § 2) avec leurs réglages. Kafka ne crée aucun topic tout seul, pas même ceux où
   Debezium écrit : ils sont donc créés ici, avant le connecteur. Un réglage différent est corrigé ; un nombre de
   partitions différent est une erreur, car il fixe la place de chaque employé.
2. Coffre : une clé tirée au hasard par employé, et la ligne technique INCONNU qui scelle les messages d'un employé inconnu.
3. État RH du début des données dans public.employes et public.habilitations, dans la même transaction que le coffre.
4. Connecteur Debezium (infra/debezium/rh.json), attendu jusqu'à l'état RUNNING.

Relancer ne change rien. Un service absent du groupe démarré (son nom ne se résout pas) est sauté ; sans préparation,
seules les étapes 1 et 4 ont lieu. Un employé inscrit au registre des effacements n'est jamais recréé : les étapes 2 et 3
se font sous le verrou des producteurs (base_rh.VERROU), comme le rejeu. Sans lui, un effacement validé entre la lecture
du registre et l'écriture serait défait (clé recréée, lignes RH réinsérées). Si un autre programme des sources tient ce
verrou, ces deux étapes sont sautées sans erreur : le rejeu les refait lui-même à son départ, sous ce même verrou.
"""
from __future__ import annotations

import argparse
import sys
import time
import traceback
from pathlib import Path

from vigie import config
from vigie.sources import connecteur, outils
from vigie.sources import topics as kafka
from vigie.sources.base_rh import INCONNU, BaseRh
from vigie.sources.dossier import Dossier, DossierRefuse


def attendre_kafka(admin, attente: float) -> dict[str, int] | None:
    """{topic : partitions} dès que Kafka répond, None s'il ne répond pas à temps."""
    from confluent_kafka import KafkaException

    limite = time.monotonic() + attente
    while True:
        try:
            return {nom: len(t.partitions) for nom, t in admin.list_topics(timeout=5).topics.items()}
        except KafkaException:
            if time.monotonic() > limite:
                return None
            time.sleep(2)


def decrire(admin, noms: list[str], essais: int = 5) -> dict[str, dict]:
    """Réglages actuels des topics. Un topic qui vient d'être créé peut manquer une seconde : réessayer."""
    from confluent_kafka import KafkaException
    from confluent_kafka.admin import ConfigResource, ResourceType

    if not noms:  # describe_configs refuse une liste vide
        return {}
    for essai in range(essais):
        try:
            futurs = admin.describe_configs([ConfigResource(ResourceType.TOPIC, nom) for nom in noms])
            return {ressource.name: futur.result() for ressource, futur in futurs.items()}
        except KafkaException:
            if essai == essais - 1:
                raise
            time.sleep(1)
    return {}


def verifier_topics(topics: kafka.Topics, attente: float, sortie=print) -> list[str]:
    """Crée les topics manquants, puis relit chaque topic et corrige ses réglages. Rend les problèmes qui restent."""
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AlterConfigOpType, ConfigEntry, ConfigResource, NewTopic, ResourceType

    admin = kafka.creer_admin()
    existants = attendre_kafka(admin, attente)
    if existants is None:
        return [f"Kafka ({config.kafka()}) ne répond pas après {attente:.0f} s"]
    voulus, problemes = topics.reglages(), []
    nouveaux = [NewTopic(nom, num_partitions=p, replication_factor=1, config=r) for nom, (p, r) in voulus.items() if nom not in existants]
    if nouveaux:
        for nom, futur in admin.create_topics(nouveaux, operation_timeout=30).items():
            try:
                futur.result()
                sortie(f"topic {nom} créé")
            except KafkaException as erreur:
                if erreur.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:  # créé entre-temps par un autre : rien à faire
                    problemes.append(f"création de {nom} refusée : {erreur}")
    limite = time.monotonic() + attente
    while True:  # un topic tout juste créé peut manquer quelques instants dans les métadonnées d'un broker chargé
        partitions = attendre_kafka(admin, attente) or {}
        if all(nom in partitions for nom in voulus) or time.monotonic() > limite:
            break
        time.sleep(1)
    for nom, (attendues, _) in voulus.items():
        if nom not in partitions:
            problemes.append(f"topic {nom} absent")
        elif partitions[nom] != attendues:
            problemes.append(f"topic {nom} : {partitions[nom]} partitions au lieu de {attendues} (le supprimer et relancer)")
    for nom, lus in decrire(admin, [n for n in voulus if n in partitions]).items():
        ecarts = {cle: valeur for cle, valeur in voulus[nom][1].items() if cle not in lus or lus[cle].value != valeur}
        if not ecarts:
            continue
        correction = ConfigResource(ResourceType.TOPIC, nom, incremental_configs=[
            ConfigEntry(cle, valeur, incremental_operation=AlterConfigOpType.SET) for cle, valeur in ecarts.items()])
        try:
            for futur in admin.incremental_alter_configs([correction]).values():
                futur.result()
            sortie(f"topic {nom} : réglages remis au contrat {ecarts}")
        except KafkaException as erreur:
            problemes.append(f"topic {nom} : réglages {ecarts} non corrigés ({erreur})")
    if not problemes:
        sortie(f"{len(voulus)} topics conformes au contrat")
    return problemes


def initiaux(dossier: Dossier, changements: list[dict]) -> list[dict]:
    """Changements en vigueur au début des données : l'état RH de départ."""
    return [c for c in changements if c["date_effet"] <= dossier.reperes["debut_donnees"]]


def charger_donnees(base: BaseRh, dossier: Dossier) -> dict[str, int]:
    """Coffre et état RH du début des données, en une transaction. Le rejeu le relance à son départ : c'est sans effet
    quand l'amorçage a déjà eu lieu, et suffisant quand la préparation a été faite après le démarrage.

    L'appelant tient le verrou des producteurs (BaseRh.verrouiller) : le registre lu ici ne change pas avant l'écriture.
    """
    changements = dossier.changements()
    identifiants = outils.identifiants_rh(changements)
    effaces = outils.effaces(base, identifiants)
    depart = initiaux(dossier, outils.filtrer_changements(changements, effaces))
    crees, modifies = base.ecrire(cles=[INCONNU, *sorted(identifiants - effaces)], changements=depart)
    return {"cles_creees": crees, "lignes_modifiees": len(modifies), "effaces": len(effaces),
            "employes_initiaux": sum(c["table"] == "employes" for c in depart),
            "habilitations_initiales": sum(c["table"] == "habilitations" for c in depart)}


def charger_sous_verrou(dossier: Dossier, base: BaseRh | None = None) -> bool:
    """Étapes 2 et 3 sous le verrou des producteurs, gardé jusqu'à la fermeture de la connexion. Faux si un autre
    programme des sources le tient : rien n'est écrit, et ce n'est pas une erreur. `base` : pour les essais."""
    base = base if base is not None else BaseRh()
    try:
        if not base.verrouiller():
            print("coffre et état RH non rechargés : un autre programme des sources tient le verrou (rejeu, générateur, "
                  "effacement ou autre amorçage) ; le rejeu les complète lui-même à son départ, sinon relancer "
                  "l'amorçage après la fin de ce programme")
            return False
        bilan, comptes = charger_donnees(base, dossier), base.compter()
    finally:
        base.fermer()
    print(f"coffre : {bilan['cles_creees']} clé(s) créée(s), {comptes['cles']} au total ; état RH initial : "
          f"{bilan['lignes_modifiees']} ligne(s) écrite(s) ; {bilan['effaces']} employé(s) effacé(s) ignoré(s)")
    outils.deposer_mesures("sources_amorcer", {
        "sources_amorcer_nb_cles": comptes["cles"],
        "sources_amorcer_nb_employes_initiaux": bilan["employes_initiaux"],
        "sources_amorcer_nb_habilitations_initiales": bilan["habilitations_initiales"]})
    return True


def analyseur() -> argparse.ArgumentParser:
    a = argparse.ArgumentParser(prog="python -m vigie.sources.amorcer", description="Topics, coffre, état RH initial et connecteur Debezium")
    a.add_argument("--dossier", type=Path, help="dossier préparé (défaut : <VIGIE_DONNEES>/<VIGIE_JEU>/prepare)")
    a.add_argument("--attente", type=float, default=120.0, help="secondes d'attente de Kafka et de Kafka Connect (défaut : 120)")
    a.add_argument("--connecteur", type=Path, default=connecteur.CONFIGURATION, help="configuration du connecteur Debezium")
    return a


def main(argv=None, *, topics: kafka.Topics | None = None) -> int:
    options = analyseur().parse_args(argv)
    topics = topics or kafka.Topics()
    problemes: list[str] = []
    try:
        avec_kafka = kafka.service_present(config.kafka())
        if avec_kafka:
            problemes += verifier_topics(topics, options.attente)
        else:
            print(f"Kafka ({config.kafka()}) absent de ce groupe : topics non vérifiés")

        chemin = options.dossier or config.dossier_prepare()
        if not Dossier.existe(chemin):
            print(f"rien n'est préparé dans {chemin} : coffre et état RH non chargés")
        else:
            try:
                dossier = Dossier(chemin)
            except DossierRefuse as erreur:
                problemes.append(str(erreur))
            else:
                charger_sous_verrou(dossier)

        if not connecteur.present():
            print(f"Kafka Connect ({config.connect()}) absent de ce groupe : connecteur non vérifié")
        elif not avec_kafka:
            problemes.append("Kafka Connect est là mais pas Kafka")
        elif not connecteur.attendre_connect(options.attente):
            problemes.append(f"Kafka Connect ({config.connect()}) ne répond pas après {options.attente:.0f} s")
        else:
            connecteur.installer(connecteur.lire_configuration(options.connecteur), attente=options.attente)
    except connecteur.ConnecteurEnEchec as erreur:
        problemes.append(str(erreur))
    except Exception as erreur:  # noqa: BLE001 - le programme rend 2 et dit pourquoi
        traceback.print_exc()
        problemes.append(f"{type(erreur).__name__} : {erreur}")
    for probleme in problemes:
        print(f"ERREUR : {probleme}", file=sys.stderr)
    if not problemes:
        print("amorçage terminé")
    return 2 if problemes else 0


if __name__ == "__main__":
    sys.exit(main())
