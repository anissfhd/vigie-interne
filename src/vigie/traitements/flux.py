"""Processus du conteneur spark-flux : toutes les requêtes continues dans une seule session Spark.

    python -m vigie.traitements.flux [--groupes bronze,silver,score] [--reglage v1|v2] [--intervalle 5]

Trois groupes de requêtes : bronze (bronze_activites, bronze_cdc, bronze_postes), silver (silver_rh, silver_postes,
silver_activites) et score. Avant de démarrer un groupe, le processus prend le verrou PostgreSQL du point de reprise de
chacune de ses requêtes (commun.verrou) : un travail par lot qui voudrait écrire au même endroit le trouve pris.
Une requête en échec arrête tout son groupe, qui repart après une attente doublée à chaque échec (de 5 s à 5 min) ;
l'échec est noté dans supervision.flux_etat. Quand le réglage en service change (bascule), silver et score repartent avec
le nouveau réglage. SIGTERM ou SIGINT : chaque requête finit son micro-lot puis s'arrête, et le programme rend 0.

Un écouteur Spark remplit supervision.flux_etat (état, battement) et supervision.lots_flux (un micro-lot : durée, lignes
lues, positions Kafka atteintes). Ces écritures sont faites au mieux : une panne de PostgreSQL n'arrête pas le flux.

Spark n'est chargé qu'à l'exécution : les règles de ce module (relance, positions, publication des alertes) se testent
sans Spark, dans tests/test_flux_*.py. score.py les reprend pour ses messages.
"""
from __future__ import annotations

import argparse
import json
import signal
import sys
import threading
import time
from contextlib import ExitStack, closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from vigie import config, regles

TOPIC_ACTIVITES = "activites.brutes"
VERSION_SCHEMA = 1
GROUPES = ("bronze", "silver", "score")
REQUETES = {
    "bronze": ("bronze_activites", "bronze_cdc", "bronze_postes"),
    "silver": ("silver_rh", "silver_postes", "silver_activites"),
    "score": ("score",),
}
SELON_REGLAGE = {"silver_activites", "score"}   # requêtes dont le point de reprise change avec le réglage
ATTENTE_MIN_S = 5          # première attente avant de relancer un groupe en échec
ATTENTE_MAX_S = 300
CALME_S = 600              # sans échec depuis 10 min, le compte des échecs repart de zéro
ATTENTE_VERROU_S = 30      # un travail par lot tient le verrou : on réessaie plus tard
BATTEMENT_S = 15           # l'exportateur alerte après 120 s sans battement
ARRET_S = 30               # temps laissé aux micro-lots en cours à l'arrêt (stop_grace_period : 60 s)
LONGUEUR_MESSAGE = 4000         # message d'erreur gardé dans supervision.flux_etat : début et fin d'une longue trace


# --- Positions Kafka ---------------------------------------------------------------------------------------------------

def partitions(positions: dict | None) -> dict[int, int]:
    """{"activites.brutes|0": 12} -> {0: 12}. Ces positions viennent toutes du topic des activités."""
    sortie, topics = {}, set()
    for cle, position in (positions or {}).items():
        topic, _, partition = str(cle).rpartition("|")
        topics.add(topic)
        sortie[int(partition)] = int(position)
    if len(topics) > 1:
        raise ValueError(f"positions de plusieurs topics : {sorted(topics)}")
    return sortie


def en_cles(positions: dict[int, int], topic: str = TOPIC_ACTIVITES) -> dict[str, int]:
    """{0: 12} -> {"activites.brutes|0": 12}, le format de commun.positions et de supervision.lots_flux."""
    return {f"{topic}|{partition}": int(position) for partition, position in sorted(positions.items())}


def positions_kafka(sources: list[dict]) -> dict[str, int] | None:
    """Positions atteintes par les sources Kafka d'une progression Spark : {"topic|partition": prochaine position}.

    Une source Kafka donne {"topic": {"0": 12, ...}} ; une source Delta donne une version de table, sans intérêt ici.
    """
    trouvees = {}
    for source in sources:
        if not str(source.get("description") or "Kafka").startswith("Kafka"):
            continue  # la source « rate » a aussi des positions en dictionnaires de nombres
        fin = source.get("endOffset")
        if isinstance(fin, str):
            try:
                fin = json.loads(fin)
            except ValueError:
                continue
        if not isinstance(fin, dict) or not fin or not all(
                isinstance(v, dict) and all(isinstance(p, int) for p in v.values()) for v in fin.values()):
            continue  # pas une source Kafka (Delta, rate...)
        for topic, par_partition in fin.items():
            for partition, position in par_partition.items():
                trouvees[f"{topic}|{partition}"] = int(position)
    return trouvees or None


# --- Publication des alertes (requête score) ---------------------------------------------------------------------------

def texte_reel(moment: datetime) -> str:
    """Temps réel en UTC, à la milliseconde : « 2026-12-20T17:40:12.480Z »."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def millisecondes(moment: datetime) -> int:
    """Millisecondes depuis 1970, en calcul entier : la même milliseconde que texte_reel (un flottant peut en perdre une)."""
    return (moment - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(milliseconds=1)


def message(alerte: dict, action: str, reglage: str, emise_le: str) -> dict:
    """Message de alertes.menaces : champs de CONTRAT.md section 2, dans le même ordre. Ni nom ni identifiant en clair.

    `alerte` : une ligne de score.recalculer() dont les dates sont déjà écrites en texte.
    """
    return {
        "version_schema": VERSION_SCHEMA, "id_alerte": alerte["id_alerte"], "action": action,
        "employe_pseudo": alerte["employe_pseudo"], "jour": alerte["jour"],
        "horodatage_premier_signal": alerte["premier_signal_le"], "horodatage_dernier_signal": alerte["dernier_signal_le"],
        "gravite": alerte["gravite"], "motifs": list(alerte["motifs"]), "score_max": alerte["score_max"],
        "seuil": alerte["seuil"], "nb_signaux": alerte["nb_signaux"],
        "evenement": {"id_evenement": alerte["id_evenement_declencheur"], "type_evenement": alerte["type_declencheur"],
                      "poste": alerte["poste_declencheur"]},
        "explications": json.loads(alerte["explication"]) if alerte["explication"] else [],
        "version_modele": alerte["version_modele"], "version_variables": reglage, "origine": alerte["origine"],
        "recue_le": alerte["recue_le"], "emise_le": emise_le,
    }


def retenir(lots: dict, id_lot: int, positions: dict, garder: int) -> None:
    """Positions atteintes à la fin d'un lot, gardées pour l'écouteur, qui lit le lot qui vient de finir.

    On oublie les plus anciennes, dans l'ordre d'arrivée et non par numéro : après une bascule, la nouvelle requête
    repart du lot 0 alors que l'ancienne était bien plus loin ; trier par numéro effacerait tout de suite ses lots.
    """
    lots.pop(id_lot, None)  # un numéro réutilisé passe en dernier
    lots[id_lot] = positions
    while len(lots) > garder:
        del lots[next(iter(lots))]


def derniers_jours(jours: dict[str, list[int]], avant: int) -> dict[str, int]:
    """Dernier jour publié de chaque motif, strictement avant le jour `avant` : ce que lit regles.action_a_publier."""
    sortie = {}
    for motif, numeros in jours.items():
        precedents = [numero for numero in numeros if numero < avant]
        if precedents:
            sortie[motif] = max(precedents)
    return sortie


def decider(alertes: list[dict], publiees: dict[str, dict[str, list[int]]], reglage: str,
            horloge=lambda: datetime.now(timezone.utc)) -> tuple[dict[str, dict], list[dict]]:
    """Que faire de chaque alerte touchée par un micro-lot : rien, l'envoyer, ou la noter publiée sans l'envoyer.

    `alertes` : lignes de score.recalculer(), avec `numero_jour` (jours depuis 1970), `gravite_publiee` (état actuel) et
    `hors_muet` (faux : tous les signaux du lot sont sous les positions du démarrage muet, déjà traitées par un autre flux).
    `publiees` : {employé : {motif : numéros des jours publiés}}, complété au fil de l'eau. Les alertes d'un employé sont
    prises dans l'ordre des jours : une alerte publiée plus tôt dans le même lot compte pour le silence des suivantes.
    Rend ({id_alerte : décision}, messages à envoyer). Une alerte sans décision garde son état de publication.
    """
    decisions, messages = {}, []
    for alerte in sorted(alertes, key=lambda a: (a["employe_pseudo"], a["numero_jour"], a["id_alerte"])):
        jours = publiees.setdefault(alerte["employe_pseudo"], {})
        action = regles.action_a_publier(
            {"gravite": alerte["gravite"], "motifs": alerte["motifs"], "jour": alerte["numero_jour"]},
            alerte["gravite_publiee"], derniers_jours(jours, alerte["numero_jour"]))
        if action is None:
            continue
        if alerte["hors_muet"]:
            moment = horloge()
            messages.append(message(alerte, action, reglage, texte_reel(moment)))
            decisions[alerte["id_alerte"]] = {"gravite_publiee": alerte["gravite"], "action": action,
                                              "emise_ms": millisecondes(moment), "envoye": True}
        else:
            decisions[alerte["id_alerte"]] = {"gravite_publiee": alerte["gravite"], "action": None, "emise_ms": None,
                                              "envoye": False}
        for motif in alerte["motifs"]:
            jours.setdefault(motif, []).append(alerte["numero_jour"])
    return decisions, messages


# --- Relance après un échec --------------------------------------------------------------------------------------------

def delai_relance(echecs: int) -> float:
    """5 s après le premier échec, puis 10 s, 20 s... sans dépasser 5 min."""
    return float(min(ATTENTE_MAX_S, ATTENTE_MIN_S * 2 ** max(echecs - 1, 0)))


class Relance:
    """Compte des échecs d'un groupe et instant de la prochaine tentative (horloge time.monotonic)."""

    def __init__(self):
        self.echecs, self.dernier = 0, None

    def echec(self, maintenant: float) -> float:
        if self.dernier is not None and maintenant - self.dernier > CALME_S:
            self.echecs = 0
        self.echecs, self.dernier = self.echecs + 1, maintenant
        return maintenant + delai_relance(self.echecs)


# --- Supervision dans PostgreSQL, au mieux ------------------------------------------------------------------------------

def nom_verrou(requete: str, reglage: str) -> str:
    """Nom du verrou du point de reprise : celui de son dossier (commun.point_reprise), donc la requête, plus _v2 au besoin."""
    from vigie.traitements import commun

    return Path(commun.point_reprise(requete, reglage if requete in SELON_REGLAGE else "v1")).name


def executer_au_mieux(requetes: list[tuple[str, tuple]]) -> bool:
    """Exécute ces requêtes dans une même transaction. Une erreur est affichée, jamais remontée."""
    if not config.suivi_actif():
        return False
    try:
        with closing(config.pg("analytics")) as connexion, connexion, connexion.cursor() as curseur:
            for requete, parametres in requetes:
                curseur.execute(requete, parametres)
        return True
    except Exception as erreur:  # noqa: BLE001 - la supervision ne doit jamais arrêter le flux
        print(f"flux : supervision non écrite ({type(erreur).__name__} : {erreur})", flush=True)
        return False


ETAT_DEBUT = (
    "INSERT INTO supervision.flux_etat AS f (flux, etat, id_requete, demarre_le, battement_le, version_modele, message) "
    "VALUES (%s, 'actif', %s, now(), now(), %s, NULL) ON CONFLICT (flux) DO UPDATE SET etat = 'actif', "
    "id_requete = EXCLUDED.id_requete, demarre_le = now(), battement_le = now(), "
    "version_modele = coalesce(EXCLUDED.version_modele, f.version_modele), message = NULL, repos_le = NULL")
ETAT_FIN = (
    "INSERT INTO supervision.flux_etat AS f (flux, etat, id_requete, demarre_le, battement_le, message) "
    "VALUES (%s, %s, %s, now(), now(), %s) ON CONFLICT (flux) DO UPDATE SET etat = EXCLUDED.etat, battement_le = now(), "
    "message = coalesce(EXCLUDED.message, f.message)")
BATTEMENT = "UPDATE supervision.flux_etat SET battement_le = now() WHERE flux = ANY(%s) AND etat = 'actif'"
# Spark n'a trouvé aucune donnée nouvelle au déclenchement commencé à cet instant (QueryIdleEvent.timestamp) : la requête
# a lu tout ce qui était écrit avant. vigie.chaine attendre-flux s'en sert pour savoir qu'un flux est à jour.
REPOS = ("UPDATE supervision.flux_etat SET repos_le = %s, battement_le = now() "
         "WHERE flux = %s AND id_requete = %s AND etat = 'actif'")
LOT = (
    "INSERT INTO supervision.lots_flux (id_requete, id_lot, flux, debut_le, duree_ms, nb_lus, offsets_fin) "
    "VALUES (%s, %s, %s, %s, %s, %s, %s) ON CONFLICT (id_requete, id_lot) DO UPDATE SET flux = EXCLUDED.flux, "
    "debut_le = EXCLUDED.debut_le, duree_ms = EXCLUDED.duree_ms, nb_lus = EXCLUDED.nb_lus, offsets_fin = EXCLUDED.offsets_fin")
LOT_BATTEMENT = ("UPDATE supervision.flux_etat SET battement_le = now(), version_modele = coalesce(%s, version_modele) "
                 "WHERE flux = %s")


def court(texte) -> str | None:
    """Texte borné pour la supervision. Une erreur de Spark commence par sa classe et finit par la cause : on garde les deux."""
    if texte is None:
        return None
    texte = str(texte)
    if len(texte) <= LONGUEUR_MESSAGE:
        return texte
    moitie = (LONGUEUR_MESSAGE - 7) // 2
    return texte[:moitie] + " [...] " + texte[-moitie:]


def noter_debut(flux: str, id_requete: str, version_modele: str | None = None) -> None:
    executer_au_mieux([(ETAT_DEBUT, (flux, id_requete, version_modele))])


def noter_fin(flux: str, etat: str, message: str | None, id_requete: str = "-") -> None:
    """etat : « arrete » (arrêt voulu, pas d'alerte) ou « erreur ». Le message précédent reste si aucun n'est donné."""
    executer_au_mieux([(ETAT_FIN, (flux, etat, id_requete, court(message)))])


def noter_repos(flux: str, id_requete: str, instant: str) -> None:
    executer_au_mieux([(REPOS, (instant, flux, id_requete))])


def battre(noms: list[str]) -> None:
    if noms:
        executer_au_mieux([(BATTEMENT, (list(noms),))])


def ligne_lot(progression: dict, suivi_score: dict | None) -> tuple | None:
    """Paramètres de LOT pour la progression d'un micro-lot (JSON de StreamingQueryProgress), ou None si elle est anonyme.

    Les positions viennent des sources Kafka ; pour « score », qui lit Silver, de ce que la requête a noté pour ce lot.
    """
    nom = progression.get("name")
    if not nom:
        return None
    offsets = positions_kafka(progression.get("sources") or [])
    if nom == "score" and suivi_score:
        offsets = (suivi_score.get("positions") or {}).get(progression.get("batchId"), offsets)
    duree = progression.get("batchDuration")
    if duree is None:
        duree = (progression.get("durationMs") or {}).get("triggerExecution", 0)
    return (str(progression["id"]), int(progression["batchId"]), nom, progression["timestamp"], int(duree),
            int(progression.get("numInputRows") or 0), json.dumps(offsets) if offsets else None)


def noter_progression(progression: dict) -> None:
    suivi = None
    if progression.get("name") == "score":
        module = sys.modules.get("vigie.traitements.score")
        suivi = getattr(module, "SUIVI", None)
    ligne = ligne_lot(progression, suivi)
    if ligne is not None:
        version = (suivi or {}).get("version_modele")
        executer_au_mieux([(LOT, ligne), (LOT_BATTEMENT, (version, ligne[2]))])


def nouvel_ecouteur():
    """Écouteur des requêtes continues. Spark l'appelle dans son propre fil, dans l'ordre des événements."""
    from pyspark.sql.streaming import StreamingQueryListener

    class Ecouteur(StreamingQueryListener):
        def __init__(self):
            super().__init__()
            self.noms: dict[str, str] = {}

        def onQueryStarted(self, event):
            if event.name:
                self.noms[str(event.id)] = event.name
                noter_debut(event.name, str(event.id))

        def onQueryProgress(self, event):
            try:
                noter_progression(json.loads(event.progress.json))
            except Exception as erreur:  # noqa: BLE001
                print(f"flux : progression illisible ({erreur})", flush=True)

        def onQueryIdle(self, event):
            # Au plus toutes les 10 s (spark.sql.streaming.noDataProgressEventInterval), et seulement 10 s après le
            # dernier lot : le battement d'une requête sans données vient surtout de la boucle principale.
            nom = self.noms.get(str(event.id))
            if nom:
                noter_repos(nom, str(event.id), str(event.timestamp))

        def onQueryTerminated(self, event):
            nom = self.noms.get(str(event.id))
            if nom:
                noter_fin(nom, "erreur" if event.exception else "arrete", court(event.exception), str(event.id))

    return Ecouteur()


# --- Groupes de requêtes -----------------------------------------------------------------------------------------------

def fabriquer_bronze(spark, reglage: str):
    from vigie.traitements import bronze

    return bronze.requetes(spark)


def fabriquer_silver(spark, reglage: str):
    from vigie.traitements import silver

    return silver.requetes(spark, reglage=reglage)


def fabriquer_score(spark, reglage: str):
    from vigie.traitements import score

    return [score.requete(spark, reglage=reglage)]


FABRIQUES = {"bronze": fabriquer_bronze, "silver": fabriquer_silver, "score": fabriquer_score}


def en_liste(resultat) -> list:
    """Une requête, une liste ou un dictionnaire de requêtes : toujours une liste."""
    if resultat is None:
        return []
    if isinstance(resultat, dict):
        return list(resultat.values())
    if isinstance(resultat, (list, tuple)):
        return list(resultat)
    return [resultat]


class Groupe:
    def __init__(self, nom: str):
        self.nom = nom
        self.requetes: list = []
        self.verrous: ExitStack | None = None
        self.reglage: str | None = None
        self.relance = Relance()
        self.pret_a = 0.0          # instant à partir duquel le groupe peut repartir

    @property
    def selon_reglage(self) -> bool:
        return any(nom in SELON_REGLAGE for nom in REQUETES[self.nom])


def attendre_fin_du_lot(requete, limite: float) -> None:
    """Laisse finir le micro-lot en cours : un lot coupé serait rejoué au démarrage suivant, sans dommage mais plus lent."""
    while time.monotonic() < limite:
        try:
            if not requete.isActive or not requete.status["isTriggerActive"]:
                return
        except Exception:  # noqa: BLE001 - requête déjà arrêtée
            return
        time.sleep(0.2)


class Superviseur:
    """Démarre les groupes, surveille leurs requêtes, les relance après un échec et les arrête à la fin."""

    def __init__(self, spark, groupes, reglage_fixe: str | None = None):
        self.spark = spark
        self.groupes = [Groupe(nom) for nom in groupes]
        self.reglage_fixe = reglage_fixe
        self.reglage: str | None = reglage_fixe
        self.dernier_battement = 0.0

    def tour(self, maintenant: float) -> None:
        self._suivre_reglage()
        for groupe in self.groupes:
            self._surveiller(groupe, maintenant)
            if not groupe.requetes and maintenant >= groupe.pret_a:
                self._demarrer(groupe, maintenant)
        if maintenant - self.dernier_battement >= BATTEMENT_S:
            battre([q.name for g in self.groupes for q in g.requetes if q.isActive and q.name])
            self.dernier_battement = maintenant

    def _suivre_reglage(self) -> None:
        """Réglage en service (supervision.versions_actives) : après une bascule, silver et score repartent avec lui."""
        if self.reglage_fixe:
            return
        from vigie.traitements import commun

        try:
            reglage = commun.version_active("traitements")
        except Exception as erreur:  # noqa: BLE001 - PostgreSQL absent : on garde le réglage connu
            print(f"flux : réglage en service illisible ({erreur})", flush=True)
            return
        if reglage == self.reglage:
            return
        print(f"flux : réglage en service {reglage} (avant : {self.reglage})", flush=True)
        self.reglage = reglage
        for groupe in self.groupes:
            if groupe.selon_reglage and groupe.requetes and groupe.reglage != reglage:
                self._arreter(groupe, f"nouveau réglage en service : {reglage}")
                groupe.pret_a = 0.0

    def _surveiller(self, groupe: Groupe, maintenant: float) -> None:
        terminees = [q for q in groupe.requetes if not q.isActive]
        if not terminees:
            return
        noms = []
        for requete in terminees:
            erreur = requete.exception()
            noms.append(requete.name)
            noter_fin(requete.name, "erreur", court(erreur) or "requête terminée sans être arrêtée", str(requete.id))
        self._arreter(groupe, f"arrêtée avec son groupe après l'échec de {', '.join(noms)}", sauf=set(noms))
        groupe.pret_a = groupe.relance.echec(maintenant)
        print(f"flux : échec de {', '.join(noms)} ; groupe {groupe.nom} relancé dans "
              f"{groupe.pret_a - maintenant:.0f} s (échec n° {groupe.relance.echecs})", flush=True)

    def _demarrer(self, groupe: Groupe, maintenant: float) -> None:
        from vigie.traitements import commun

        reglage = self.reglage if groupe.selon_reglage else "v1"
        if reglage is None:
            return  # réglage en service encore inconnu
        verrous = ExitStack()
        try:
            for requete in REQUETES[groupe.nom]:
                verrous.enter_context(commun.verrou(nom_verrou(requete, reglage)))
            self.spark.sparkContext.setLocalProperty("spark.scheduler.pool", groupe.nom)  # partage équitable des cœurs
            try:
                requetes = en_liste(FABRIQUES[groupe.nom](self.spark, reglage))
            finally:
                self.spark.sparkContext.setLocalProperty("spark.scheduler.pool", None)
        except commun.Occupe as occupe:
            verrous.close()
            groupe.pret_a = maintenant + ATTENTE_VERROU_S
            for requete in REQUETES[groupe.nom]:
                noter_fin(requete, "arrete", f"en attente du verrou {occupe}, tenu par un travail par lot")
            print(f"flux : verrou {occupe} tenu ailleurs ; groupe {groupe.nom} en attente", flush=True)
            return
        except Exception as erreur:  # noqa: BLE001 - démarrage impossible : on réessaiera
            for requete in self.spark.streams.active:  # requêtes déjà parties avant l'erreur
                if requete.name in REQUETES[groupe.nom]:
                    requete.stop()
            verrous.close()
            for requete in REQUETES[groupe.nom]:
                noter_fin(requete, "erreur", f"démarrage impossible : {court(erreur)}")
            groupe.pret_a = groupe.relance.echec(maintenant)
            print(f"flux : groupe {groupe.nom} non démarré ({erreur}) ; nouvel essai dans "
                  f"{groupe.pret_a - maintenant:.0f} s", flush=True)
            return
        groupe.requetes, groupe.verrous, groupe.reglage = requetes, verrous, reglage
        print(f"flux : groupe {groupe.nom} démarré ({reglage}) : {', '.join(q.name or '?' for q in requetes)}", flush=True)

    def _arreter(self, groupe: Groupe, motif: str, sauf: set | None = None, limite: float | None = None) -> None:
        for requete in groupe.requetes:
            if limite is not None:
                attendre_fin_du_lot(requete, limite)
            try:
                requete.stop()
            except Exception as erreur:  # noqa: BLE001
                print(f"flux : arrêt de {requete.name} difficile ({erreur})", flush=True)
        for requete in groupe.requetes:
            if requete.name and requete.name not in (sauf or set()):
                noter_fin(requete.name, "arrete", motif, str(requete.id))
        if groupe.verrous is not None:
            groupe.verrous.close()
        groupe.requetes, groupe.verrous, groupe.reglage = [], None, None

    def arreter(self) -> None:
        """Arrêt voulu : l'aval d'abord (score), pour ne pas laisser un lot à moitié lu derrière Silver."""
        limite = time.monotonic() + ARRET_S
        for groupe in reversed(self.groupes):
            self._arreter(groupe, "arrêt demandé", limite=limite)


def main(argv=None) -> int:
    parseur = argparse.ArgumentParser(description="Requêtes continues de VigieInterne dans une seule session Spark.")
    parseur.add_argument("--groupes", default=",".join(GROUPES), help="groupes à lancer, séparés par des virgules")
    parseur.add_argument("--reglage", choices=("v1", "v2"), help="réglage imposé (défaut : celui en service, suivi)")
    parseur.add_argument("--intervalle", type=float, default=5.0, help="secondes entre deux tours de surveillance")
    options = parseur.parse_args(argv)
    groupes = [g.strip() for g in options.groupes.split(",") if g.strip()]
    inconnus = sorted(set(groupes) - set(GROUPES))
    if inconnus:
        parseur.error(f"groupes inconnus : {inconnus}")

    from vigie.traitements import commun

    arret = threading.Event()
    precedents = {}
    for numero in (signal.SIGTERM, signal.SIGINT):
        try:
            precedents[numero] = signal.signal(numero, lambda *_: arret.set())
        except ValueError:  # pas dans le fil principal (essai) : l'appelant arrête autrement
            pass
    spark = commun.session("flux")
    ecouteur = nouvel_ecouteur()
    spark.streams.addListener(ecouteur)
    superviseur = Superviseur(spark, [g for g in GROUPES if g in groupes], options.reglage)
    code = 0
    try:
        while not arret.is_set():
            superviseur.tour(time.monotonic())
            arret.wait(options.intervalle)
        print("flux : arrêt demandé", flush=True)
    except Exception as erreur:  # noqa: BLE001 - erreur du processus lui-même : code 2, Docker le relance
        print(f"flux : erreur fatale ({type(erreur).__name__} : {erreur})", flush=True)
        code = 2
    finally:
        superviseur.arreter()
        spark.streams.removeListener(ecouteur)
        for numero, precedent in precedents.items():
            signal.signal(numero, precedent)
    print(f"flux : terminé (code {code})", flush=True)
    return code


if __name__ == "__main__":
    sys.exit(main())
