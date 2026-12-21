"""Règles de qualité de Silver : une seule liste, appliquée par Silver (Spark) et relue par la porte qualité (Python pur).

Une règle = (source, code, criticité, si, rejet, étape). `si` dit à quelles lignes elle s'applique, `rejet` est la condition
de défaut. Ce sont des conditions SQL de Spark sur les colonnes de travail de silver.py : aucune fonction Python, donc aucun
aller-retour entre Spark et Python. Une réponse inconnue (NULL) à `rejet` compte comme un défaut : un contrôle qui ne sait
pas répondre n'est jamais réussi.

Criticité :
- bloquante : défaut de notre propre chaîne (clé, chiffrement, Debezium) ; la porte n'en tolère aucun ;
- majeure : défaut de la source ; la ligne part en quarantaine ;
- mineure : la ligne est gardée et le code s'ajoute à sa colonne `avertissements`.

Étape (activités seulement) : `message` (le message seul), `reference` (comparaison avec ce que Silver contient déjà),
`nouvelle` (lignes ajoutées par ce lot). Une règle marquée `toujours` s'applique à toute ligne non effacée : la porte
vérifie qu'elle a vu exactement nb_lus - nb_effaces lignes, preuve que le contrôle a porté sur tout le lot.

Ce qui n'est pas un défaut de qualité : une activité après le départ, une connexion sans déconnexion, un usage sans droit.
Ce sont des comportements à signaler, pas des données à écarter : le modèle ne verrait jamais une ligne en quarantaine.

Colonnes de travail lues par les règles (préfixe _) :
- activités : _cle (clé trouvée dans le coffre), _charge (message déchiffré), _m (JSON lu, tout en texte), _illisible
  (JSON cassé), _id_coffre (id_employe du coffre pour cette clé Kafka), _horodatage (date convertie), _candidat (sans
  défaut à l'étape message), _conflit (identifiant déjà vu avec une autre empreinte), _destin, _historique (une version
  RH couvre la date), _debut_postes (première date d'effet du référentiel), et les colonnes de silver.activites ;
- RH : op, _illisible, _pseudo (pseudonyme trouvé dans le coffre), date_effet, statut, type_habilitation, departement,
  _date_max_avant (plus grande date d'effet reçue avant, pour la même clé) ;
- postes : valeur, kafka_cle, _p (JSON lu), _illisible, _date_effet.

Ce module n'importe Spark que dans les fonctions qui en ont besoin : la porte qualité le charge sans Spark.
`python -m vigie.traitements.qualite` affiche la fiche des règles en Markdown.
"""
from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass

from vigie.sources.contrat import (FORMAT_EMPLOYE, FORMAT_EVENEMENT, FORMAT_POSTE, HORODATAGE_MAX, HORODATAGE_MIN,
                                   OBLIGATOIRES, TYPE_ATTENDU, TYPES_PAR_JOURNAL)

CRITICITES = ("bloquante", "majeure", "mineure")
ETAPES = ("message", "reference", "nouvelle")
RETARD_MAX_S = 3600            # au-delà d'une heure métier de retard sur sa partition, un événement est tardif
JAMAIS_BLOQUANTES = {"evenement_tardif"}  # un retard ne rend pas les données fausses : il ne bloque jamais la porte


@dataclass(frozen=True)
class Regle:
    source: str
    code: str
    criticite: str
    si: str
    rejet: str
    etape: str = "message"
    toujours: bool = False
    description: str = ""


def _liste(valeurs) -> str:
    return ", ".join(f"'{v}'" for v in sorted(valeurs))


def _motif(expression) -> str:
    """Expression régulière ancrée : RLIKE de Spark cherche le motif n'importe où dans le texte."""
    return f"^(?:{expression.pattern})$"


def _date(texte: str) -> str:
    return f"TIMESTAMP '{texte.replace('T', ' ')}'"


EMPLOYE, POSTE, EVENEMENT = _motif(FORMAT_EMPLOYE), _motif(FORMAT_POSTE), _motif(FORMAT_EVENEMENT)
TYPES = _liste(set().union(*TYPES_PAR_JOURNAL.values()))
COHERENT = " OR ".join(f"(_m.journal = '{j}' AND _m.type_evenement IN ({_liste(t)}))" for j, t in sorted(TYPES_PAR_JOURNAL.items()))
LU = "_charge IS NOT NULL"
JSON_LU = "_charge IS NOT NULL AND _illisible IS NULL AND _m IS NOT NULL"
NOUVELLE = "_destin IN ('nouvelle', 'deja_ecrite')"
MODIFIE = "op IN ('r', 'c', 'u')"
POSTE_LU = "valeur IS NOT NULL AND _illisible IS NULL AND _p IS NOT NULL"

ACTIVITES = [
    Regle("activites", "cle_absente", "bloquante", "TRUE", "_cle IS NULL", toujours=True,
          description="clé Kafka absente du coffre et du registre d'effacement"),
    Regle("activites", "dechiffrement_impossible", "bloquante", "_cle IS NOT NULL", "_charge IS NULL",
          description="message illisible avec la clé de cet employé (autre clé, octets abîmés)"),
    Regle("activites", "json_illisible", "majeure", LU, "_illisible IS NOT NULL OR _m IS NULL",
          description="message déchiffré mais JSON cassé"),
    Regle("activites", "champ_absent", "majeure", JSON_LU, " OR ".join(f"_m.{c} IS NULL" for c in OBLIGATOIRES),
          description="un des 8 champs obligatoires est absent ou nul"),
    Regle("activites", "identifiant_invalide", "majeure", f"{JSON_LU} AND _m.id_evenement IS NOT NULL",
          f"NOT (_m.id_evenement RLIKE '{EVENEMENT}')", description="id_evenement hors format"),
    Regle("activites", "employe_invalide", "majeure", f"{JSON_LU} AND _m.id_employe IS NOT NULL",
          f"NOT (_m.id_employe RLIKE '{EMPLOYE}')", description="id_employe hors format"),
    Regle("activites", "employe_inconnu", "majeure", f"{JSON_LU} AND _m.id_employe RLIKE '{EMPLOYE}'",
          "_id_coffre <> _m.id_employe", description="employé absent du coffre (clé technique INCONNU) ou autre que celui de la clé"),
    Regle("activites", "poste_invalide", "majeure", f"{JSON_LU} AND _m.id_poste IS NOT NULL",
          f"NOT (_m.id_poste RLIKE '{POSTE}')", description="id_poste hors format"),
    Regle("activites", "horodatage_invalide", "majeure", f"{JSON_LU} AND _m.horodatage IS NOT NULL", "_horodatage IS NULL",
          description="date illisible au format AAAA-MM-JJTHH:MM:SS"),
    Regle("activites", "horodatage_hors_periode", "majeure", f"{JSON_LU} AND _horodatage IS NOT NULL",
          f"_horodatage < {_date(HORODATAGE_MIN)} OR _horodatage > {_date(HORODATAGE_MAX)}",
          description=f"date hors de [{HORODATAGE_MIN} ; {HORODATAGE_MAX}]"),
    Regle("activites", "type_inconnu", "majeure", f"{JSON_LU} AND _m.type_evenement IS NOT NULL",
          f"_m.type_evenement NOT IN ({TYPES})", description="type d'événement hors des 5 valeurs"),
    Regle("activites", "journal_incoherent", "majeure", f"{JSON_LU} AND _m.type_evenement IN ({TYPES}) AND _m.journal IS NOT NULL",
          f"NOT ({COHERENT})", description="le type n'appartient pas au journal annoncé"),
    Regle("activites", "fichier_incoherent", "majeure",
          f"{JSON_LU} AND _m.type_evenement IN ({TYPES}) AND (_m.journal IS NULL OR {COHERENT})",
          "(_m.fichier IS NOT NULL) <> (_m.type_evenement = 'copie_fichier')",
          description="objet fichier présent hors d'une copie, ou absent d'une copie"),
    Regle("activites", "conflit_identifiant", "majeure", "_candidat", "_conflit", etape="reference",
          description="identifiant déjà vu avec un autre contenu (autre empreinte)"),
    Regle("activites", "poste_inconnu", "mineure", f"{NOUVELLE} AND horodatage >= _debut_postes", "relation_poste = 'inconnu'",
          etape="nouvelle", description="poste absent du référentiel après sa publication"),
    Regle("activites", "employe_hors_historique", "mineure", NOUVELLE, "NOT _historique", etape="nouvelle",
          description="aucune version RH de l'employé à cette date"),
    Regle("activites", "extension_inconnue", "mineure", f"{NOUVELLE} AND type_evenement = 'copie_fichier'",
          f"extension NOT IN ({_liste(TYPE_ATTENDU)})", etape="nouvelle", description="extension hors de la liste connue"),
    Regle("activites", "evenement_tardif", "mineure", NOUVELLE, f"retard_s > {RETARD_MAX_S}", etape="nouvelle",
          description=f"plus de {RETARD_MAX_S} s métier de retard sur sa partition Kafka (ne bloque jamais la porte)"),
]


def _rh(source: str, *propres: Regle) -> list[Regle]:
    """Règles communes aux deux topics de Debezium, plus celles propres à la table."""
    return [
        Regle(source, "operation_inconnue", "bloquante", "TRUE", "_illisible IS NOT NULL OR op NOT IN ('r', 'c', 'u', 'd')",
              toujours=True, description="message Debezium illisible ou opération inconnue"),
        Regle(source, "employe_sans_cle", "bloquante", "op IN ('r', 'c', 'u', 'd')", "_pseudo IS NULL",
              description="employé absent du coffre sans avoir été effacé"),
        Regle(source, "date_effet_absente", "bloquante", MODIFIE, "date_effet IS NULL", description="date d'effet absente"),
        *propres,
        Regle(source, "date_effet_recule", "mineure", f"{MODIFIE} AND date_effet IS NOT NULL AND _date_max_avant IS NOT NULL",
              "date_effet < _date_max_avant", description="date d'effet plus ancienne qu'une version déjà reçue"),
    ]


EMPLOYES = _rh(
    "employes",
    Regle("employes", "statut_inconnu", "majeure", MODIFIE, "statut NOT IN ('actif', 'parti')", description="statut hors actif, parti"),
    Regle("employes", "departement_absent", "mineure", MODIFIE, "departement IS NULL", description="département absent"),
)
HABILITATIONS = _rh(
    "habilitations",
    Regle("habilitations", "droit_inconnu", "majeure", MODIFIE,
          "type_habilitation NOT IN ('administration', 'usb') OR statut NOT IN ('active', 'suspendue', 'revoquee')",
          description="type ou statut de droit inconnu"),
)
POSTES = [
    Regle("postes", "json_illisible", "majeure", "TRUE", "valeur IS NOT NULL AND (_illisible IS NOT NULL OR _p IS NULL)",
          toujours=True, description="JSON cassé (une marque de suppression est valide)"),
    Regle("postes", "poste_invalide", "majeure", POSTE_LU,
          f"NOT (_p.id_poste RLIKE '{POSTE}') OR _p.id_poste <> kafka_cle OR _p.type_poste NOT IN ('attribue', 'partage')",
          description="identifiant hors format ou différent de la clé Kafka, ou type hors attribue, partage"),
    Regle("postes", "titulaire_incoherent", "majeure", f"{POSTE_LU} AND _p.type_poste = 'partage'", "_p.id_employe_attribue IS NOT NULL",
          description="poste partagé avec un titulaire"),
    Regle("postes", "date_effet_absente", "majeure", POSTE_LU, "_date_effet IS NULL", description="date d'effet absente ou illisible"),
]

REGLES: list[Regle] = ACTIVITES + EMPLOYES + HABILITATIONS + POSTES
SOURCES = ("activites", "employes", "habilitations", "postes")


def regles(source: str, etape: str | None = None) -> list[Regle]:
    return [r for r in REGLES if r.source == source and (etape is None or r.etape == etape)]


def regle(source: str, code: str) -> Regle:
    for r in REGLES:
        if (r.source, r.code) == (source, code):
            return r
    raise KeyError(f"règle inconnue : {source}/{code}")


def toujours(source: str) -> list[Regle]:
    return [r for r in regles(source) if r.toujours]


# --- Évaluation dans Spark ----------------------------------------------------------------------------------------------

def drapeau(r: Regle, genre: str) -> str:
    """Nom de la colonne de travail : genre « a » (la règle s'applique) ou « d » (défaut)."""
    return f"_{genre}_{r.source}_{r.code}"


def evaluer(df, source: str, etape: str | None = None, filtre=None):
    """Ajoute deux colonnes booléennes par règle, jamais nulles. `filtre` (colonne) restreint les lignes contrôlées."""
    from pyspark.sql import functions as F

    colonnes = []
    for r in regles(source, etape):
        applicable = F.coalesce(F.expr(r.si), F.lit(False))
        if filtre is not None:
            applicable = applicable & filtre
        defaut = applicable & F.coalesce(F.expr(r.rejet), F.lit(True))
        colonnes += [applicable.alias(drapeau(r, "a")), defaut.alias(drapeau(r, "d"))]
    return df.select("*", *colonnes)


def en_defaut(sources, criticites, etapes=None):
    """Tableau des codes en défaut sur la ligne, dans l'ordre de la liste des règles."""
    from pyspark.sql import functions as F

    choisies = [r for r in REGLES if r.source in sources and r.criticite in criticites and (etapes is None or r.etape in etapes)]
    if not choisies:
        return F.array().cast("array<string>")
    return F.array_compact(F.array(*[F.when(F.col(drapeau(r, "d")), F.lit(r.code)) for r in choisies]))


def comptes(sources) -> list:
    """Expressions d'agrégation : lignes contrôlées et rejets de chaque règle, à calculer en une seule passe."""
    from pyspark.sql import functions as F

    return [F.count_if(F.col(drapeau(r, genre))).alias(f"_n{genre}_{r.source}_{r.code}")
            for r in REGLES if r.source in sources for genre in ("a", "d")]


def controles(ligne, source: str) -> list[dict]:
    """Lignes de supervision.controles_qualite d'une source, lues dans le résultat de `comptes`. Une règle qui ne
    concerne aucune ligne du lot a quand même sa ligne, avec 0 : c'est l'absence de ligne qui veut dire « non exécutée »."""
    return [{"source": r.source, "regle": r.code, "criticite": r.criticite,
             "nb_controles": int(ligne[f"_na_{r.source}_{r.code}"]), "nb_rejets": int(ligne[f"_nd_{r.source}_{r.code}"])}
            for r in regles(source)]


# --- Fiche des règles ---------------------------------------------------------------------------------------------------

def fiche() -> str:
    """Les règles en Markdown, pour la documentation : la liste n'est écrite qu'ici."""
    lignes = ["| Source | Code | Criticité | Étape | Défaut |", "|---|---|---|---|---|"]
    for r in REGLES:
        etape = r.etape + (", toujours" if r.toujours else "")
        lignes.append(f"| {r.source} | `{r.code}` | {r.criticite} | {etape} | {r.description} |")
    return "\n".join(lignes) + "\n"


def main(argv=None) -> int:
    argparse.ArgumentParser(prog="qualite", description="Affiche la fiche des règles de qualité de Silver.").parse_args(argv)
    sys.stdout.write(fiche())
    return 0


if __name__ == "__main__":
    sys.exit(main())
