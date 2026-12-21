"""Initialisation de Superset, lancée par demarrer.sh dans le conteneur après « superset db upgrade » et « superset init ».

1. administrateur créé (ou son mot de passe remis) à partir de ADMIN_WEB et MDP_SUPERSET_WEB ;
2. paquet de graphiques.yml vérifié, puis importé sans passer par le réseau : base analytics (rôle vigie_lecture, mot de
   passe VIGIE_PG_LECTURE_MDP), jeux de données, graphiques et tableau de bord ;
3. rôles vigie_pilotage et vigie_analyste refaits à partir de Gamma, avec le droit de lire leurs seuls jeux de données ;
4. compte « pilotage » créé (ou remis) avec le seul rôle vigie_pilotage : les captures d'écran du jeu cert passent par
   lui (comptes.py), et la partie « Examen des alertes » y reste vide ;
5. contrôle final : la connexion à analytics répond et le tableau de bord porte tous ses graphiques.

Relancé à chaque démarrage : les UUID sont calculés à partir des noms, l'import met donc à jour au lieu de dupliquer.
Toute erreur arrête le conteneur avec un message : un Superset sans ses tableaux ne doit pas passer pour prêt.
"""
from __future__ import annotations

import os
import sys
import traceback
import uuid

import comptes  # même dossier (/app/vigie)
import paquet


def administrateur(sm):
    nom, mdp = os.environ["ADMIN_WEB"], os.environ["MDP_SUPERSET_WEB"]
    utilisateur = sm.find_user(username=nom)
    if utilisateur is None:
        # adresse fictive (domaine .invalid réservé) : Superset exige un courriel, aucune vraie adresse n'est stockée
        utilisateur = sm.add_user(nom, "Administrateur", "VigieInterne", f"{nom}@vigie.invalid", sm.find_role("Admin"),
                                  password=mdp)
        if not utilisateur:
            raise RuntimeError(f"administrateur {nom} non créé")
        print(f"superset : administrateur {nom} créé", flush=True)
    else:
        sm.reset_password(utilisateur.id, mdp)
    return utilisateur


def importer(contenu: dict) -> None:
    from superset.commands.importers.v1.assets import ImportAssetsCommand

    commande = ImportAssetsCommand(paquet.textes(contenu), passwords={paquet.FICHIER_BASE: os.environ["VIGIE_PG_LECTURE_MDP"]})
    try:
        commande.run()
    except Exception as erreur:
        details = getattr(erreur, "normalized_messages", None)
        raise RuntimeError(f"import refusé : {details() if callable(details) else erreur}") from erreur


def jeux_par_table(db, definition: dict) -> dict:
    from superset.connectors.sqla.models import SqlaTable

    jeux = {}
    for j in definition["jeux"]:
        jeu = db.session.query(SqlaTable).filter_by(uuid=uuid.UUID(paquet.ident("dataset", j["table"]))).one_or_none()
        if jeu is None:
            raise RuntimeError(f"jeu de données {j['table']} absent après l'import")
        jeux[j["table"]] = jeu
    return jeux


def roles(db, sm, definition: dict, jeux: dict) -> None:
    """Chaque rôle repart des droits de Gamma (voir les tableaux, aucune donnée) et reçoit l'accès à ses seules tables."""
    for nom, tables in definition["roles"].items():
        sm.copy_role("Gamma", nom, merge=False)
        role = sm.find_role(nom)
        for table in tables:
            sm.add_permission_role(role, sm.add_permission_view_menu("datasource_access", jeux[table].perm))
    db.session.commit()


def compte_pilotage(sm):
    """Compte « pilotage » avec le seul rôle vigie_pilotage. Son rôle et son mot de passe (dérivé de MDP_SUPERSET_WEB)
    sont remis à chaque démarrage : un rôle ajouté à la main dans l'interface ne survit pas."""
    nom, mdp = comptes.COMPTE_PILOTAGE, comptes.mot_de_passe_pilotage(os.environ["MDP_SUPERSET_WEB"])
    if os.environ.get("ADMIN_WEB", "").lower() == nom:  # Superset ne distingue pas les majuscules dans les noms
        raise RuntimeError(f"ADMIN_WEB vaut « {nom} », le nom du compte des captures : choisir un autre nom dans .env")
    role = sm.find_role(comptes.ROLE_PILOTAGE)
    if role is None:
        raise RuntimeError(f"rôle {comptes.ROLE_PILOTAGE} absent : compte {nom} non créé")
    utilisateur = sm.find_user(username=nom)
    if utilisateur is None:
        if not sm.add_user(nom, "Pilotage", "VigieInterne", f"{nom}@vigie.invalid", role, password=mdp):
            raise RuntimeError(f"compte {nom} non créé")
    else:
        utilisateur.roles, utilisateur.active = [role], True
        if sm.update_user(utilisateur) is False:  # Flask-AppBuilder rend False quand l'enregistrement échoue
            raise RuntimeError(f"compte {nom} : rôle non enregistré")
        sm.reset_password(utilisateur.id, mdp)
    # Relu dans la base : c'est ce compte-là qui fera les captures.
    utilisateur = sm.find_user(username=nom)
    roles = sorted(r.name for r in utilisateur.roles) if utilisateur is not None else []
    if roles != [comptes.ROLE_PILOTAGE] or not utilisateur.active:
        raise RuntimeError(f"compte {nom} : rôles {roles} au lieu de {comptes.ROLE_PILOTAGE} seul, ou compte inactif")
    print(f"superset : compte {nom} prêt (rôle {comptes.ROLE_PILOTAGE} seul, aucun pseudonyme visible)", flush=True)
    return utilisateur


def controler(db, definition: dict) -> None:
    import sqlalchemy

    from superset.models.core import Database
    from superset.models.dashboard import Dashboard

    base = db.session.query(Database).filter_by(database_name=definition["base"]["nom"]).one()
    with base.get_sqla_engine() as moteur, moteur.connect() as connexion:
        nombre = connexion.execute(sqlalchemy.text("SELECT count(*) FROM public.alertes")).scalar()
    print(f"superset : connexion à {base.database_name} vérifiée ({nombre} alertes publiées)", flush=True)
    for tb in definition["tableaux"]:
        tableau = db.session.query(Dashboard).filter_by(slug=tb["cle"]).one_or_none()
        attendus = sum(len(ligne) for partie in tb["parties"] for ligne in partie["lignes"])
        if tableau is None or len(tableau.slices) != attendus:
            trouves = None if tableau is None else len(tableau.slices)
            raise RuntimeError(f"tableau de bord {tb['cle']} : {trouves} graphiques au lieu de {attendus}")
        print(f"superset : tableau de bord {tb['cle']} prêt ({attendus} graphiques)", flush=True)


def main() -> int:
    definition = paquet.charger()
    contenu = paquet.fichiers(definition)
    defauts = paquet.verifier(contenu)
    if defauts:
        print("superset : paquet refusé\n" + "\n".join(defauts), file=sys.stderr)
        return 2

    from superset.app import create_app

    application = create_app()
    with application.app_context():
        from flask import g

        from superset import db, security_manager

        try:
            g.user = administrateur(security_manager)
            importer(contenu)
            db.session.commit()
            roles(db, security_manager, definition, jeux_par_table(db, definition))
            compte_pilotage(security_manager)
            controler(db, definition)
        except Exception:  # noqa: BLE001 - message complet dans le journal du conteneur, puis arrêt
            traceback.print_exc()
            return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
