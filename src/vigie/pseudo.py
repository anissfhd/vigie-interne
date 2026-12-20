"""Pseudonymes et scellement des messages. Seule dépendance : cryptography.

Chaque employé a sa propre clé, rangée dans le coffre de la base RH. Elle sert à calculer son pseudonyme et à chiffrer ses
messages avant Kafka. Détruire cette clé rend tous ses messages illisibles : c'est ainsi que la plateforme concilie un
journal qu'on peut rejouer et le droit à l'effacement.
"""
from __future__ import annotations

import hashlib
import hmac
import os

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

PSEUDO_INCONNU = "E" + "0" * 20  # clé technique : scelle les messages dont l'employé est absent du coffre


def nouvelle_cle() -> bytes:
    return os.urandom(32)


def pseudo_employe(cle: bytes, id_employe: str) -> str:
    return "E" + hmac.new(cle, b"vigie|employe|" + id_employe.encode(), hashlib.sha256).hexdigest()[:20]


def pseudo_poste(cle_postes: bytes, id_poste: str) -> str:
    return "P" + hmac.new(cle_postes, b"vigie|poste|" + id_poste.encode(), hashlib.sha256).hexdigest()[:16]


def empreinte_registre(cle_registre: bytes, id_employe: str) -> str:
    """Empreinte gardée au registre des effacements : reconnaît l'employé effacé sans conserver son identifiant."""
    return hmac.new(cle_registre, b"vigie|registre|" + id_employe.encode(), hashlib.sha256).hexdigest()


def blocs_hmac(cle: bytes) -> tuple[bytes, bytes]:
    """Les deux blocs de 64 octets qui permettent d'écrire HMAC-SHA256 avec deux sha2 de Spark, qui n'a pas de hmac."""
    if len(cle) > 64:
        cle = hashlib.sha256(cle).digest()
    cle = cle.ljust(64, b"\0")
    return bytes(o ^ 0x36 for o in cle), bytes(o ^ 0x5C for o in cle)


def sceller(message: bytes, cle: bytes, pseudo: str) -> bytes:
    """AES-256-GCM au format de Spark : nonce (12 octets), texte chiffré, étiquette (16 octets).

    Le pseudonyme est authentifié avec le message : on ne peut pas le rattacher à un autre employé.
    """
    nonce = os.urandom(12)
    return nonce + AESGCM(cle).encrypt(nonce, message, pseudo.encode())


def ouvrir(valeur: bytes, cle: bytes, pseudo: str) -> bytes:
    return AESGCM(cle).decrypt(valeur[:12], valeur[12:], pseudo.encode())
