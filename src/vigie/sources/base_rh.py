"""Base RH (PostgreSQL `rh`, rôle vigie_rh) : coffre des clés, registre des effacements, état RH et avancement du rejeu.

Une seule fonction écrit les changements RH, pour l'amorçage, le rejeu et le générateur : l'image complète de la ligne,
appliquée seulement si sa date d'effet dépasse celle déjà en base. Relancer ne change donc rien et n'émet rien dans le CDC.
Chaque lecture se termine par un COMMIT : une session ouverte pendant des heures ne garde aucune transaction en cours.
"""
from __future__ import annotations

import zlib
from collections.abc import Iterable
from contextlib import contextmanager
from dataclasses import dataclass, field

from vigie import config, pseudo

INCONNU = "INCONNU"                  # ligne technique du coffre : scelle les messages d'un employé absent du coffre
VERROU = "vigie-sources-producteur"  # amorçage, rejeu, générateur et effacement : jamais deux à la fois

# Colonnes écrites (unite_activite, présente dans les changements préparés, n'existe pas dans la table).
COLONNES = {
    "employes": ("id_employe", "nom_complet", "courriel", "fonction", "unite_fonctionnelle", "departement", "equipe",
                 "id_responsable", "statut", "mois_depart", "date_effet", "origine"),
    "habilitations": ("id_employe", "type_habilitation", "statut", "motif", "date_effet", "origine"),
}
CLES = {"employes": ("id_employe",), "habilitations": ("id_employe", "type_habilitation")}


def requete_ecriture(table: str) -> str:
    """INSERT ... ON CONFLICT : la ligne n'est remplacée que par une version plus récente en temps métier."""
    colonnes, cles = COLONNES[table], CLES[table]
    remplacees = ", ".join(f"{c} = EXCLUDED.{c}" for c in colonnes if c not in cles)
    return (f"INSERT INTO public.{table} ({', '.join(colonnes)}) VALUES ({', '.join(['%s'] * len(colonnes))}) "
            f"ON CONFLICT ({', '.join(cles)}) DO UPDATE SET {remplacees}, modifie_le = now() "
            f"WHERE public.{table}.date_effet < EXCLUDED.date_effet")


ECRITURE = {table: requete_ecriture(table) for table in COLONNES}


@dataclass(frozen=True)
class Modifie:
    """Ligne changée par une transaction : Debezium doit la porter dans son topic CDC."""
    table: str
    cle: tuple[str, ...]
    date_effet: str | None  # None : ligne supprimée


@dataclass
class Effacement:
    employe_pseudo: str
    id_demande: str
    nouveau: bool                                  # faux : la demande était déjà enregistrée
    modifies: list[Modifie] = field(default_factory=list)


class EmployeInconnu(LookupError):
    """Identifiant absent du coffre. Le message ne cite que le début de l'empreinte du registre, jamais l'identifiant :
    il finit dans les journaux."""


def debut_empreinte(empreinte: str) -> str:
    """Douze premiers caractères de l'empreinte HMAC : de quoi rapprocher deux messages, rien pour retrouver la personne."""
    return empreinte[:12]


class BaseRh:
    def __init__(self, connexion=None):
        self.cx = connexion if connexion is not None else config.pg("rh")

    def fermer(self) -> None:
        self.cx.close()

    @contextmanager
    def transaction(self):
        curseur = self.cx.cursor()
        try:
            yield curseur
            self.cx.commit()
        except BaseException:
            self.cx.rollback()
            raise
        finally:
            curseur.close()

    def lire(self, requete: str, parametres=()) -> list[tuple]:
        with self.transaction() as curseur:
            curseur.execute(requete, parametres)
            return curseur.fetchall()

    def verrouiller(self, nom: str = VERROU) -> bool:
        """Verrou de session, gardé jusqu'à la fin du programme ; PostgreSQL le rend si le programme meurt."""
        return bool(self.lire("SELECT pg_try_advisory_lock(%s)", (zlib.crc32(nom.encode()),))[0][0])

    # --- Coffre et registre ----------------------------------------------------------------------------------------------

    def coffre(self) -> dict[str, tuple[str, bytes]]:
        """{id_employe : (employe_pseudo, clé)}, ligne INCONNU comprise."""
        return {i: (p, bytes(c)) for i, p, c in self.lire("SELECT id_employe, employe_pseudo, cle FROM coffre.identites")}

    def empreintes_effacees(self) -> set[str]:
        return {e.strip() for (e,) in self.lire("SELECT empreinte_id FROM coffre.effacements")}

    # --- Écriture des changements RH ---------------------------------------------------------------------------------------

    def ecrire(self, cles: Iterable[str] = (), changements: Iterable[dict] = ()) -> tuple[int, list[Modifie]]:
        """Une transaction : clés manquantes du coffre, puis changements RH dans l'ordre donné (employés avant droits).

        Rend le nombre de clés créées et les lignes vraiment modifiées. Une clé existante n'est jamais remplacée.
        """
        crees, modifies = 0, []
        with self.transaction() as curseur:
            for identifiant in cles:
                cle = pseudo.nouvelle_cle()
                nom = pseudo.PSEUDO_INCONNU if identifiant == INCONNU else pseudo.pseudo_employe(cle, identifiant)
                curseur.execute("INSERT INTO coffre.identites (id_employe, employe_pseudo, cle) VALUES (%s, %s, %s) "
                                "ON CONFLICT (id_employe) DO NOTHING", (identifiant, nom, cle))
                crees += curseur.rowcount
            for changement in changements:
                table, valeurs = changement["table"], changement["valeurs"]
                curseur.execute(ECRITURE[table], [valeurs.get(colonne) for colonne in COLONNES[table]])
                if curseur.rowcount:
                    modifies.append(Modifie(table, tuple(valeurs[c] for c in CLES[table]), valeurs["date_effet"]))
        return crees, modifies

    # --- État RH courant ---------------------------------------------------------------------------------------------------

    def statuts(self) -> dict[str, str]:
        return dict(self.lire("SELECT id_employe, statut FROM public.employes"))

    def droits_usb(self) -> set[str]:
        return {i for (i,) in self.lire(
            "SELECT id_employe FROM public.habilitations WHERE type_habilitation = 'usb' AND statut = 'active'")}

    def compter(self) -> dict[str, int]:
        (cles, employes, habilitations), = self.lire(
            "SELECT (SELECT count(*) FROM coffre.identites), (SELECT count(*) FROM public.employes), "
            "(SELECT count(*) FROM public.habilitations)")
        return {"cles": cles, "employes": employes, "habilitations": habilitations}

    # --- Avancement du rejeu -----------------------------------------------------------------------------------------------

    def avancement(self) -> dict[str, tuple[int, bool]]:
        """{mois : (lignes confirmées par Kafka, mois terminé)}."""
        return {m: (n, t is not None) for m, n, t in self.lire("SELECT mois, lignes_confirmees, termine_le FROM technique.avancement")}

    def noter_avancement(self, mois: str, lignes: int, termine: bool) -> None:
        with self.transaction() as curseur:
            curseur.execute(
                "INSERT INTO technique.avancement (mois, lignes_confirmees, termine_le) VALUES (%s, %s, CASE WHEN %s THEN now() END) "
                "ON CONFLICT (mois) DO UPDATE SET lignes_confirmees = EXCLUDED.lignes_confirmees, termine_le = EXCLUDED.termine_le",
                (mois, lignes, termine))

    # --- Position du journal de PostgreSQL, pour la barrière CDC -----------------------------------------------------------

    def lsn_courant(self) -> str:
        """Position du journal juste après une écriture : elle dépasse donc tout ce qui a été validé avant.

        Sans cette écriture, la position pourrait égaler celle de création du slot, déjà « confirmée » alors que la copie
        initiale (snapshot) de Debezium n'est pas encore dans Kafka.
        """
        with self.transaction() as curseur:
            curseur.execute("UPDATE technique.battement SET battu_le = now() WHERE id = 1")
        return self.lire("SELECT pg_current_wal_lsn()::text")[0][0]

    def lsn_confirme(self, slot: str, lsn: str) -> bool | None:
        """Vrai si Debezium a confirmé la position `lsn` ; None si le slot n'existe pas (connecteur jamais démarré)."""
        lignes = self.lire("SELECT coalesce(confirmed_flush_lsn >= %s::pg_lsn, false) FROM pg_replication_slots "
                           "WHERE slot_name = %s", (lsn, slot))
        return bool(lignes[0][0]) if lignes else None

    # --- Droit à l'effacement ----------------------------------------------------------------------------------------------

    def effacer(self, id_employe: str, id_demande: str, empreinte: str) -> Effacement:
        """Une transaction : registre, puis destruction de la clé (ses messages Kafka deviennent illisibles), puis lignes RH.

        Relancer après une coupure ne refait rien : la demande est retrouvée par l'empreinte de l'employé.
        """
        with self.transaction() as curseur:
            curseur.execute("SELECT id_demande, employe_pseudo FROM coffre.effacements WHERE empreinte_id = %s", (empreinte,))
            deja = curseur.fetchone()
            if deja is not None:
                return Effacement(deja[1], deja[0], False)
            curseur.execute("SELECT employe_pseudo FROM coffre.identites WHERE id_employe = %s", (id_employe,))
            ligne = curseur.fetchone()
            if ligne is None:
                raise EmployeInconnu(f"employé absent du coffre (empreinte {debut_empreinte(empreinte)}…)")
            curseur.execute("INSERT INTO coffre.effacements (id_demande, employe_pseudo, empreinte_id) VALUES (%s, %s, %s)",
                            (id_demande, ligne[0], empreinte))
            curseur.execute("DELETE FROM coffre.identites WHERE id_employe = %s", (id_employe,))
            # Droits d'abord : leur suppression part explicitement dans le CDC, sans dépendre de la cascade.
            curseur.execute("DELETE FROM public.habilitations WHERE id_employe = %s RETURNING type_habilitation", (id_employe,))
            modifies = [Modifie("habilitations", (id_employe, t), None) for (t,) in curseur.fetchall()]
            curseur.execute("DELETE FROM public.employes WHERE id_employe = %s RETURNING id_employe", (id_employe,))
            modifies += [Modifie("employes", (id_employe,), None) for _ in curseur.fetchall()]
        return Effacement(ligne[0], id_demande, True, modifies)
