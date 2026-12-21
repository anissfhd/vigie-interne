"""Aides de la chaîne complète (tests/integration/chaine.sh), lancées dans le conteneur outils.

    python -m vigie.chaine attendre-flux [--minutes 60] [--calme 30] [--silence-max 1200]
    python -m vigie.chaine choisir-efface
    python -m vigie.chaine positions-kafka

attendre-flux rend 0 quand le flux a tout traité : Bronze a lu le topic des activités jusqu'à sa fin actuelle, Silver a
fait un micro-lot commencé après la fin du dernier lot de Bronze, score en a fait un commencé après la fin du dernier lot
de Silver, puis aucun lot n'a rien lu pendant --calme secondes. Un lot n'est noté dans supervision.lots_flux qu'à sa
fin : comparer les débuts aux fins évite de conclure pendant un long micro-lot encore en cours. Si Silver n'écrit rien
de nouveau (derniers messages en quarantaine), score ne repart pas : après --silence-max secondes sans aucun lot, Bronze
étant à jour, la commande conclut quand même. Elle rend 2 si le délai est dépassé ou si une requête est en erreur.

positions-kafka écrit en JSON la position de fin de chaque partition des topics des activités et des alertes : la panne
provoquée de l'étape 5 les relève avant et après l'essai (vigie.traitements.panne compte ensuite les pertes).

choisir-efface écrit sur sa sortie standard, et nulle part ailleurs, l'identifiant d'un employé parti qui n'est dans
aucune étiquette du corrigé : la chaîne le passe directement à « vigie.sources.effacer --employe - ». Le choix est
reproductible (le plus petit SHA-256 de l'identifiant) et l'identifiant n'apparaît jamais dans le journal.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
import time
from contextlib import closing

from vigie import config

TOPIC = "activites.brutes"
BRONZE, SILVER, SCORE = "bronze_activites", "silver_activites", "score"  # silver_activites_v2 pour le réglage v2


def fins_kafka(topic: str = TOPIC) -> dict[int, int]:
    """Position de fin de chaque partition d'un topic (celui des activités par défaut)."""
    from confluent_kafka import Consumer, TopicPartition

    consommateur = Consumer({"bootstrap.servers": config.kafka(), "group.id": "vigie-chaine-attente",
                             "enable.auto.commit": False})
    try:
        meta = consommateur.list_topics(topic, timeout=30).topics[topic]
        return {p: consommateur.get_watermark_offsets(TopicPartition(topic, p), timeout=30)[1] for p in meta.partitions}
    finally:
        consommateur.close()


def positions_kafka() -> int:
    print(json.dumps({topic: {str(p): fin for p, fin in sorted(fins_kafka(topic).items())}
                      for topic in (TOPIC, "alertes.menaces")}, sort_keys=True))
    return 0


def famille(flux: str) -> str:
    return SILVER if flux.startswith(SILVER) else flux


def etat_flux(curseur) -> dict:
    """Pour la requête actuelle de chaque flux : positions Kafka atteintes par Bronze, début et fin du dernier micro-lot
    non vide, dernier déclenchement sans donnée nouvelle (repos, onQueryIdle de Spark), erreurs en cours, et secondes
    écoulées depuis la fin du dernier lot non vide. Les instants sont en secondes depuis l'époque."""
    curseur.execute("SELECT flux, etat, id_requete, coalesce(message, ''), extract(epoch FROM repos_le) "
                    "FROM supervision.flux_etat")
    etats = {flux: (etat, requete, message, repos) for flux, etat, requete, message, repos in curseur.fetchall()}
    positions: dict[int, int] = {}
    if BRONZE in etats:
        curseur.execute("SELECT offsets_fin FROM supervision.lots_flux WHERE flux = %s AND id_requete = %s "
                        "AND offsets_fin IS NOT NULL", (BRONZE, etats[BRONZE][1]))
        for (offsets,) in curseur.fetchall():
            for cle, valeur in (offsets if isinstance(offsets, dict) else json.loads(offsets)).items():
                topic, _, partition = cle.rpartition("|")
                if topic == TOPIC:
                    positions[int(partition)] = max(positions.get(int(partition), 0), int(valeur))
    curseur.execute(
        "SELECT l.flux, extract(epoch FROM max(l.debut_le)), "
        "       extract(epoch FROM max(l.debut_le + l.duree_ms * interval '1 millisecond')) "
        "FROM supervision.lots_flux l JOIN supervision.flux_etat e ON e.flux = l.flux AND e.id_requete = l.id_requete "
        "WHERE l.nb_lus > 0 GROUP BY l.flux")
    lots: dict[str, tuple[float, float]] = {}
    for flux, debut, fin in curseur.fetchall():
        nom = famille(flux)
        if nom in (BRONZE, SILVER, SCORE) and (nom not in lots or float(fin) > lots[nom][1]):
            lots[nom] = (float(debut), float(fin))
    # Repos d'une famille : celui de sa requête active la moins avancée (toutes doivent avoir été trouvées sans donnée).
    repos: dict[str, float | None] = {}
    for flux, (etat, _, _, instant) in etats.items():
        nom = famille(flux)
        if nom in (BRONZE, SILVER, SCORE) and etat == "actif":
            avant = repos.get(nom, float("inf"))
            repos[nom] = None if instant is None or avant is None else min(avant, float(instant))
    # clock_timestamp et non now() : now() est l'heure du début de la transaction.
    curseur.execute("SELECT extract(epoch FROM clock_timestamp())")
    maintenant = float(curseur.fetchone()[0])
    derniere_fin = max((fin for _, fin in lots.values()), default=None)
    return {"positions": positions, "lots": lots, "repos": {nom: t for nom, t in repos.items() if t is not None},
            "erreurs": {flux: message[:300] for flux, (etat, _, message, _) in etats.items() if etat == "erreur"},
            "silence": 1e9 if derniere_fin is None else maintenant - derniere_fin}


def apres(lots: dict[str, tuple[float, float]], suivant: str, precedent: str) -> bool:
    """Vrai si le dernier lot de `suivant` a commencé après la fin du dernier lot de `precedent` : il a vu son écriture."""
    return precedent in lots and suivant in lots and lots[suivant][0] >= lots[precedent][1]


def a_jour(etat: dict, suivant: str, precedent: str) -> bool:
    """Vrai si `suivant` a lu la dernière écriture de `precedent`.

    Deux preuves suffisent chacune : son dernier lot non vide a commencé après la fin du dernier lot de `precedent`, ou
    bien Spark l'a trouvé sans donnée nouvelle (onQueryIdle) à un déclenchement commencé après cette fin et après son
    propre dernier lot. La seconde couvre le lot de score qui a déjà lu les lignes de Silver alors que le lot de Silver
    n'était pas encore fini (son bilan s'écrit après la table) : sans elle, l'attente ne finirait jamais."""
    lots, instant = etat["lots"], etat.get("repos", {}).get(suivant)
    if apres(lots, suivant, precedent):
        return True
    fin_precedent, fin_suivant = lots.get(precedent, (0.0, 0.0))[1], lots.get(suivant, (0.0, 0.0))[1]
    return instant is not None and instant >= fin_precedent and instant >= fin_suivant


def attendre_flux(minutes: float, calme: float, silence_max: float) -> int:
    fin = time.monotonic() + minutes * 60
    dernier_affichage = 0.0
    # closing et non « with connexion » : avec psycopg2, ce dernier ouvre une transaction même en autocommit, et l'heure
    # de la base resterait celle de la première requête.
    with closing(config.pg("analytics", "vigie_lecture", config.variable("VIGIE_PG_LECTURE_MDP"))) as connexion:
        connexion.autocommit = True
        while True:
            fins = fins_kafka()
            with connexion.cursor() as curseur:
                etat = etat_flux(curseur)
            total = sum(fins.values())
            retard = total - sum(min(etat["positions"].get(p, 0), f) for p, f in fins.items())
            lots, silence = etat["lots"], etat["silence"]
            silver_a_jour, score_a_jour = a_jour(etat, SILVER, BRONZE), a_jour(etat, SCORE, SILVER)
            if time.monotonic() - dernier_affichage >= 60:
                dernier_affichage = time.monotonic()
                print(f"attente du flux : Bronze {total - retard}/{total} messages, Silver "
                      f"{'à jour' if silver_a_jour else 'en cours'}, score {'à jour' if score_a_jour else 'en cours'}, "
                      f"{min(silence, 99999):.0f} s sans lot", flush=True)
            if etat["erreurs"] and silence > 120:
                print(f"flux en erreur : {json.dumps(etat['erreurs'], ensure_ascii=False)}", file=sys.stderr)
                return 2
            if retard == 0 and silver_a_jour and score_a_jour and silence >= calme:
                print(f"flux à jour : {total} messages lus par Bronze, puis traités par Silver et score", flush=True)
                return 0
            if retard == 0 and silence >= silence_max:
                print(f"flux à jour : {total} messages dans Bronze ; aucun lot depuis {silence:.0f} s (Silver "
                      f"{'à jour' if silver_a_jour else 'sans lot après Bronze'}, score "
                      f"{'à jour' if score_a_jour else 'sans lot après Silver : rien de nouveau à noter'})", flush=True)
                return 0
            if time.monotonic() > fin:
                print(f"délai dépassé : {retard} messages pas encore dans Bronze, Silver {silver_a_jour}, score "
                      f"{score_a_jour}", file=sys.stderr)
                return 2
            time.sleep(10)


def choisir_efface() -> int:
    corrige = config.dossier_prepare() / "etiquettes.csv"
    exclus = set()
    if corrige.exists():
        with corrige.open(encoding="utf-8", newline="") as fichier:
            for ligne in csv.DictReader(fichier):
                exclus.update({ligne["id_employe_compte"], ligne["id_employe_malveillant"]})
    with closing(config.pg("rh")) as connexion, connexion, connexion.cursor() as curseur:
        curseur.execute("SELECT id_employe FROM public.employes WHERE statut = 'parti' AND origine = 'ldap'")
        candidats = sorted((hashlib.sha256(i.encode()).hexdigest(), i) for (i,) in curseur.fetchall() if i not in exclus)
    if not candidats:
        print("aucun employé parti hors du corrigé", file=sys.stderr)
        return 2
    sys.stdout.write(candidats[0][1] + "\n")
    print(f"employé choisi parmi {len(candidats)} employés partis hors du corrigé", file=sys.stderr)
    return 0


def main(argv=None) -> int:
    parametres = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commandes = parametres.add_subparsers(dest="commande", required=True)
    attente = commandes.add_parser("attendre-flux")
    attente.add_argument("--minutes", type=float, default=60)
    attente.add_argument("--calme", type=float, default=30)
    attente.add_argument("--silence-max", type=float, default=1200,
                         help="secondes sans aucun micro-lot après lesquelles, Bronze étant à jour, l'attente s'arrête")
    commandes.add_parser("choisir-efface")
    commandes.add_parser("positions-kafka")
    options = parametres.parse_args(argv)
    if options.commande == "attendre-flux":
        return attendre_flux(options.minutes, options.calme, options.silence_max)
    if options.commande == "positions-kafka":
        return positions_kafka()
    return choisir_efface()


if __name__ == "__main__":
    sys.exit(main())
