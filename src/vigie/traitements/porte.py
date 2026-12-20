"""Porte qualité : Silver peut-il être publié ? Juge les lots que Silver a écrits depuis le dernier verdict favorable.

La décision (`decider`) est du Python pur, sans Spark ni base de données : elle se teste seule. `juger` la place dans une
transaction de la base analytics : lecture des lots ouverts du réglage (verrouillés), verdict enregistré dans
supervision.verdicts_qualite, lots fermés (id_verdict) si le verdict est favorable. Le verdict est toujours enregistré,
échec compris : l'alarme doit pouvoir porter sur « dernière publication trop ancienne ».

Conditions testées dans cet ordre, la première vraie gagne :
1. positions à atteindre inconnues (aucune ligne dans supervision.cibles) : rien_controle ;
2. Silver n'a pas atteint ces positions (données pas encore traitées) : incomplet ;
3. aucun bilan ouvert (Silver n'a pas tourné) : rien_controle ;
4. aucune ligne lue : aucune_nouveaute, ou rien_controle si des données étaient attendues (pas encore de verdict favorable) ;
5. une règle attendue manque, ou une règle « toujours » n'a pas vu toutes les lignes : rien_controle ;
6. bilan déséquilibré (lues différent de valides + quarantaine + doublons + effacées) : bilan_faux ;
7. seuil dépassé : non_conforme, ou derogation si une justification écrite est donnée ;
8. sinon conforme (avec un motif si plus de 5 % des événements sont tardifs : l'état du flux continu a divergé).

Seuils : aucun rejet bloquant ; une règle majeure au plus 1 %, une mineure au plus 5 %, et dans les deux cas au moins
5 lignes tolérées (un petit lot n'est pas bloqué pour un défaut isolé) ; quarantaine d'une source au plus 1 % (et au
moins 5 lignes), et jamais une source sans aucune ligne valide. Les lots déjà contestés par le verdict précédent sont jugés
à part : une anomalie d'hier ne se dilue pas dans le gros volume d'aujourd'hui. Le plus sévère des deux jugements gagne.

Code de sortie : 0 conforme ou dérogation, 99 rien de nouveau, 2 sinon. Aucun import de Spark.
"""
from __future__ import annotations

import argparse
import json
import re
import sys
import traceback
import uuid
import zlib
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone

from vigie import config
from vigie.traitements import qualite

SEUILS = {"bloquante": 0.0, "majeure": 0.01, "mineure": 0.05}
TOLERANCE_MIN = 5          # lignes en défaut tolérées quel que soit le pourcentage, hors règles bloquantes
PART_TARDIFS_MAX = 0.05
DEROGATION_MIN = 10        # une dérogation se justifie par une phrase, pas par un mot
SEVERITE = ("bilan_faux", "rien_controle", "incomplet", "non_conforme", "derogation", "conforme", "aucune_nouveaute")
FAVORABLES = {"conforme", "derogation", "aucune_nouveaute"}
SORTIES = {"conforme": 0, "derogation": 0, "aucune_nouveaute": 99}
FORMAT_REGLAGE = re.compile(r"[a-z0-9_]{1,40}")


@dataclass(frozen=True)
class Bilan:
    id_requete: str
    id_lot: int
    source: str
    nb_lus: int
    nb_valides: int
    nb_quarantaine: int = 0
    nb_doublons: int = 0
    nb_effaces: int = 0
    nb_tardifs: int = 0


@dataclass(frozen=True)
class Controle:
    id_requete: str
    id_lot: int
    source: str
    regle: str
    criticite: str
    nb_controles: int
    nb_rejets: int


@dataclass(frozen=True)
class Verdict:
    code: str
    motifs: tuple = ()

    @property
    def favorable(self) -> bool:
        return self.code in FAVORABLES


def code_sortie(verdict: Verdict) -> int:
    return SORTIES.get(verdict.code, 2)


# --- Décision -----------------------------------------------------------------------------------------------------------

def avancement(cibles: dict | None, atteints: dict) -> Verdict | None:
    """None si Silver a traité tout ce que Bronze contenait au relevé des cibles ; sinon un verdict défavorable."""
    if not cibles:
        return Verdict("rien_controle", ("positions à atteindre inconnues : aucun relevé de Bronze dans supervision.cibles",))
    manque = {p: int(c) - int(atteints.get(p, 0)) for p, c in cibles.items() if int(atteints.get(p, 0)) < int(c)}
    if manque:
        return Verdict("incomplet", tuple(f"{p} : {n} messages pas encore traités par Silver" for p, n in sorted(manque.items())))
    return None


def _manques(bilans: list[Bilan], controles: list[Controle]) -> list[str]:
    """Règles non exécutées, ou règle « toujours » qui n'a pas vu toutes les lignes non effacées d'un lot."""
    faits = {(c.id_requete, c.id_lot, c.source, c.regle): c for c in controles}
    motifs = []
    for b in bilans:
        if b.nb_lus <= 0:
            continue
        for r in qualite.regles(b.source):
            c = faits.get((b.id_requete, b.id_lot, b.source, r.code))
            if c is None:
                motifs.append(f"{b.source}/{r.code} : règle non exécutée (lot {b.id_lot})")
            elif r.toujours and c.nb_controles != b.nb_lus - b.nb_effaces:
                motifs.append(f"{b.source}/{r.code} : {c.nb_controles} lignes examinées sur {b.nb_lus - b.nb_effaces} (lot {b.id_lot})")
    return motifs


def _depassements(bilans: list[Bilan], controles: list[Controle], actives: list[str]) -> list[str]:
    totaux: dict[tuple[str, str], list[int]] = {}
    for c in controles:
        somme = totaux.setdefault((c.source, c.regle), [0, 0])
        somme[0] += c.nb_controles
        somme[1] += c.nb_rejets
    motifs = []
    for (source, code), (nb_controles, nb_rejets) in sorted(totaux.items()):
        if code in qualite.JAMAIS_BLOQUANTES:
            continue
        try:
            criticite = qualite.regle(source, code).criticite
        except KeyError:  # règle retirée de la liste : jugée avec la criticité que Silver a notée
            criticite = next(c.criticite for c in controles if (c.source, c.regle) == (source, code))
        admis = 0 if criticite == "bloquante" else max(TOLERANCE_MIN, SEUILS[criticite] * nb_controles)
        if nb_rejets > admis:
            motifs.append(f"{source}/{code} ({criticite}) : {nb_rejets} rejets sur {nb_controles} lignes contrôlées, {admis:.0f} admis")
    for source in actives:
        lus = sum(b.nb_lus for b in bilans if b.source == source)
        quarantaine = sum(b.nb_quarantaine for b in bilans if b.source == source)
        valides = sum(b.nb_valides for b in bilans if b.source == source)
        if quarantaine > max(TOLERANCE_MIN, SEUILS["majeure"] * lus):
            motifs.append(f"{source} : {quarantaine} lignes en quarantaine sur {lus} lues")
        if quarantaine and not valides:
            motifs.append(f"{source} : aucune ligne valide")
    return motifs


def juger_groupe(bilans: list[Bilan], controles: list[Controle], attendu: bool = False, derogation: str = "") -> Verdict:
    """Verdict d'un groupe de lots (conditions 4 à 8)."""
    actives = sorted({b.source for b in bilans if b.nb_lus > 0})
    if not actives:
        if attendu:
            return Verdict("rien_controle", ("des données étaient attendues (aucun verdict favorable encore), aucune ligne lue",))
        return Verdict("aucune_nouveaute", ("aucune ligne lue depuis le dernier verdict",))
    lots = {(b.id_requete, b.id_lot, b.source) for b in bilans}
    controles = [c for c in controles if (c.id_requete, c.id_lot, c.source) in lots]
    manques = _manques(bilans, controles)
    if manques:
        return Verdict("rien_controle", tuple(manques))
    faux = [b for b in bilans if b.nb_lus != b.nb_valides + b.nb_quarantaine + b.nb_doublons + b.nb_effaces]
    if faux:
        return Verdict("bilan_faux", tuple(
            f"{b.source} (lot {b.id_lot}) : {b.nb_lus} lues, mais {b.nb_valides} valides + {b.nb_quarantaine} en quarantaine "
            f"+ {b.nb_doublons} doublons + {b.nb_effaces} effacées" for b in faux))
    motifs = _depassements(bilans, controles, actives)
    if motifs:
        if derogation.strip():
            return Verdict("derogation", tuple(motifs) + (f"dérogation : {derogation.strip()}",))
        return Verdict("non_conforme", tuple(motifs))
    valides = sum(b.nb_valides for b in bilans if b.source == "activites")
    tardifs = sum(b.nb_tardifs for b in bilans if b.source == "activites")
    if valides and tardifs / valides > PART_TARDIFS_MAX:
        return Verdict("conforme", (f"{tardifs} événements tardifs sur {valides} : réamorcer le calcul en continu (amorcer_scoring)",))
    return Verdict("conforme")


def decider(cibles: dict | None, atteints: dict, nouveaux: tuple[list, list], contestes: tuple[list, list] = ([], []),
            attendu: bool = False, derogation: str = "") -> Verdict:
    """`nouveaux` et `contestes` : (bilans, contrôles) de chaque groupe de lots. `atteints` : plus grande position que les
    bilans de Silver disent avoir traitée, mêmes clés que `cibles` ({"topic|partition": position})."""
    verdict = avancement(cibles, atteints)
    if verdict:
        return verdict
    groupes = [(nom, b, c) for nom, (b, c) in (("", nouveaux), ("lots contestés", contestes)) if b]
    if not groupes:
        return Verdict("rien_controle", ("aucun bilan ouvert : Silver n'a pas tourné depuis le dernier verdict",))
    jugements = [(nom, juger_groupe(b, c, attendu, derogation)) for nom, b, c in groupes]
    code = min((v.code for _, v in jugements), key=SEVERITE.index)
    return Verdict(code, tuple(f"{nom} : {m}" if nom else m for nom, v in jugements for m in v.motifs))


# --- Lecture et écriture dans PostgreSQL --------------------------------------------------------------------------------

SQL_ATTEINTS = """
SELECT j.cle, max(j.valeur::bigint)
FROM supervision.bilans_lots b, jsonb_each_text(b.offsets_fin) AS j(cle, valeur)
WHERE b.reglage = %s OR b.source <> 'activites'
GROUP BY j.cle"""
SQL_LOTS = """
SELECT id_requete, id_lot, source, nb_lus, nb_valides, nb_quarantaine, nb_doublons, nb_effaces, nb_tardifs, ecrit_le
FROM supervision.bilans_lots WHERE reglage = %s AND id_verdict IS NULL ORDER BY ecrit_le FOR UPDATE"""
SQL_CONTROLES = """
SELECT c.id_requete, c.id_lot, c.source, c.regle, c.criticite, c.nb_controles, c.nb_rejets
FROM supervision.controles_qualite c JOIN supervision.bilans_lots b USING (id_requete, id_lot, source)
WHERE b.reglage = %s AND b.id_verdict IS NULL"""
SQL_FERMER = """
UPDATE supervision.bilans_lots SET id_verdict = %s
WHERE (id_requete, id_lot, source) IN (SELECT * FROM unnest(%s::text[], %s::bigint[], %s::text[]))"""


def table_activites(reglage: str) -> str:
    """Nom de silver.activites dans le suivi des écritures (suffixe des tables qui dépendent du réglage)."""
    return "activites" if reglage == "v1" else f"activites_{reglage}"


def juger(reglage: str, derogation: str = "") -> tuple[str, Verdict, int]:
    """Juge les lots ouverts du réglage et enregistre le verdict. Rend (id_verdict, verdict, lignes lues jugées)."""
    with closing(config.pg("analytics")) as connexion, connexion, connexion.cursor() as curseur:
        curseur.execute("SELECT pg_advisory_xact_lock(%s)", (zlib.crc32(b"porte_qualite"),))  # une porte à la fois
        curseur.execute("SELECT positions FROM supervision.cibles ORDER BY releve_le DESC LIMIT 1")
        ligne = curseur.fetchone()
        cibles = ligne[0] if ligne else None
        curseur.execute(SQL_ATTEINTS, (reglage,))
        atteints = {cle: int(valeur) for cle, valeur in curseur.fetchall()}
        curseur.execute("SELECT code, rendu_le FROM supervision.verdicts_qualite WHERE reglage = %s ORDER BY rendu_le DESC LIMIT 1",
                        (reglage,))
        dernier = curseur.fetchone()
        curseur.execute("SELECT EXISTS (SELECT 1 FROM supervision.verdicts_qualite WHERE reglage = %s "
                        "AND code IN ('conforme', 'derogation'))", (reglage,))
        attendu = not curseur.fetchone()[0]
        curseur.execute(SQL_LOTS, (reglage,))
        lots = curseur.fetchall()
        curseur.execute(SQL_CONTROLES, (reglage,))
        controles = [Controle(*c) for c in curseur.fetchall()]

        conteste_avant = dernier[1] if dernier and dernier[0] not in FAVORABLES else None
        nouveaux, contestes = [], []
        for *valeurs, ecrit_le in lots:
            (contestes if conteste_avant is not None and ecrit_le <= conteste_avant else nouveaux).append(Bilan(*valeurs))
        verdict = decider(cibles, atteints, (nouveaux, controles), (contestes, controles), attendu, derogation)

        juges = nouveaux + contestes
        nb_lus = sum(b.nb_lus for b in juges)
        jusqua = max((l[-1] for l in lots if l[2] == "activites"), default=datetime.now(timezone.utc))
        curseur.execute("SELECT max(version_delta) FROM supervision.ecritures_tables WHERE couche = 'silver' "
                        "AND nom_table = %s AND ecrit_le <= %s", (table_activites(reglage), jusqua))
        version_silver = curseur.fetchone()[0]
        id_verdict = f"{reglage}-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}"
        curseur.execute("INSERT INTO supervision.verdicts_qualite (id_verdict, reglage, code, motifs, derogation, nb_lus, "
                        "version_silver) VALUES (%s, %s, %s, %s::jsonb, %s, %s, %s)",
                        (id_verdict, reglage, verdict.code, json.dumps(list(verdict.motifs), ensure_ascii=False),
                         derogation if verdict.code == "derogation" else None, nb_lus, version_silver))
        if verdict.favorable and juges:
            curseur.execute(SQL_FERMER, (id_verdict, [b.id_requete for b in juges], [b.id_lot for b in juges],
                                         [b.source for b in juges]))
    return id_verdict, verdict, nb_lus


def reglage_en_service() -> str:
    """Comme commun.version_active, sans importer commun (qui charge Spark)."""
    with closing(config.pg("analytics")) as connexion, connexion, connexion.cursor() as curseur:
        curseur.execute("SELECT version FROM supervision.versions_actives WHERE domaine = 'traitements' "
                        "ORDER BY active_depuis DESC LIMIT 1")
        lignes = curseur.fetchall()
    if not lignes:
        raise RuntimeError("aucun réglage en service dans supervision.versions_actives")
    return lignes[0][0]


def main(argv=None) -> int:
    parseur = argparse.ArgumentParser(prog="porte", description="Porte qualité : juge les lots de Silver et enregistre le verdict.")
    parseur.add_argument("--reglage", help="réglage jugé (v1 ou v2) ; par défaut, celui en service")
    parseur.add_argument("--derogation", help=f"justification écrite ({DEROGATION_MIN} caractères au moins) qui laisse passer "
                                              "des lots non conformes ; elle est enregistrée avec le verdict")
    args = parseur.parse_args(argv)
    derogation = (args.derogation or "").strip()
    if args.derogation is not None and len(derogation) < DEROGATION_MIN:
        parseur.error(f"--derogation : une justification de {DEROGATION_MIN} caractères au moins est demandée")
    try:
        reglage = args.reglage or reglage_en_service()
        if not FORMAT_REGLAGE.fullmatch(reglage):
            parseur.error(f"--reglage : valeur refusée {reglage!r}")
        id_verdict, verdict, nb_lus = juger(reglage, derogation)
    except Exception:  # noqa: BLE001 - base injoignable ou requête refusée : code 2, avec la trace
        traceback.print_exc()
        return 2
    print(f"porte {reglage} : {verdict.code} ({id_verdict}, {nb_lus} lignes lues jugées)")
    for motif in verdict.motifs:
        print(f"  - {motif}")
    config.ecrire_mesures(f"porte_{reglage}", {f"porte_{reglage}_verdict": verdict.code, f"porte_{reglage}_nb_lus": nb_lus,
                                               f"porte_{reglage}_nb_motifs": len(verdict.motifs)})
    return code_sortie(verdict)


if __name__ == "__main__":
    sys.exit(main())
