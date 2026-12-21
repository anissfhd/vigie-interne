"""Configuration de Superset pour VigieInterne (lue par SUPERSET_CONFIG_PATH, voir compose.yaml).

Les secrets viennent de l'environnement du conteneur, jamais de ce fichier. Interface en français.
"""
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET_URI"]      # base « superset » de PostgreSQL : métadonnées seulement

BABEL_DEFAULT_LOCALE = "fr"
LANGUAGES = {"fr": {"flag": "fr", "name": "Français"}, "en": {"flag": "us", "name": "English"}}

# Pas de cache partagé ni de tâches asynchrones : un seul processus web suffit au projet, et le mode léger manque de mémoire.
CACHE_CONFIG = {"CACHE_TYPE": "NullCache"}
ROW_LIMIT = 10000

# Même politique de sécurité du contenu que celle de Superset, sans les domaines extérieurs (pixel de mesure d'audience
# et cartes Mapbox) : aucune page du projet ne doit appeler un service hors de la machine.
TALISMAN_ENABLED = True
TALISMAN_CONFIG = {
    "content_security_policy": {
        "base-uri": ["'self'"],
        "default-src": ["'self'"],
        "img-src": ["'self'", "blob:", "data:"],
        "worker-src": ["'self'", "blob:"],
        "connect-src": ["'self'"],
        "object-src": "'none'",
        "style-src": ["'self'", "'unsafe-inline'"],
        "script-src": ["'self'", "'strict-dynamic'"],
    },
    "content_security_policy_nonce_in": ["script-src"],
    "force_https": False,
    "session_cookie_secure": False,
}
