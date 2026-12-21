"""Compte « pilotage » de Superset, créé par initialiser.py à côté de l'administrateur.

Ce compte n'a que le rôle vigie_pilotage : il voit les graphiques agrégés, et les graphiques de la table alertes
(pseudonymes, explications) lui restent vides. outils/captures.py le prend pour les captures du jeu cert, qui partent
dans un artefact public.

Son mot de passe n'est écrit nulle part : il est dérivé de MDP_SUPERSET_WEB (HMAC-SHA256), que le conteneur Superset et
.env connaissent tous les deux. Bibliothèque standard seule : outils/captures.py lit ce fichier sur l'hôte, où PyYAML
n'est pas installé.
"""
from __future__ import annotations

import hashlib
import hmac

COMPTE_PILOTAGE = "pilotage"
ROLE_PILOTAGE = "vigie_pilotage"
_SEL = b"vigie-interne/superset/compte/pilotage"


def mot_de_passe_pilotage(mdp_admin: str) -> str:
    """Mot de passe du compte pilotage, tiré de celui de l'administrateur : même .env, même mot de passe. Connaître ce
    mot de passe ne donne pas celui de l'administrateur."""
    if not mdp_admin:
        raise ValueError("MDP_SUPERSET_WEB absent : mot de passe du compte pilotage impossible à dériver")
    return hmac.new(mdp_admin.encode("utf-8"), _SEL, hashlib.sha256).hexdigest()
