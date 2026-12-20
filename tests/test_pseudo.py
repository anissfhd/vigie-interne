import hashlib
import hmac
import os
import unittest

from cryptography.exceptions import InvalidTag

from vigie import pseudo


class TestPseudonymes(unittest.TestCase):
    def test_valeurs_de_reference(self):
        self.assertEqual(pseudo.pseudo_poste(b"cle-de-test", "PC-0001"), "Pb6b004e867fc7ec1")
        self.assertEqual(pseudo.pseudo_employe(bytes(32), "ABC0123"), "E229dae4f2092cadd85ec")
        self.assertRegex(pseudo.PSEUDO_INCONNU, "^E[0-9a-f]{20}$")

    def test_hmac_avec_deux_sha256(self):
        def par_blocs(cle, message):
            ipad, opad = pseudo.blocs_hmac(cle)
            return hashlib.sha256(opad + hashlib.sha256(ipad + message).digest()).hexdigest()

        # Cas 2 de la RFC 4231, puis clés plus courtes et plus longues qu'un bloc.
        self.assertEqual(par_blocs(b"Jefe", b"what do ya want for nothing?"),
                         "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843")
        for taille in (1, 32, 64, 65, 200):
            cle, message = os.urandom(taille), os.urandom(40)
            self.assertEqual(par_blocs(cle, message), hmac.new(cle, message, hashlib.sha256).hexdigest())


class TestScellement(unittest.TestCase):
    def test_aller_retour(self):
        cle = pseudo.nouvelle_cle()
        nom = pseudo.pseudo_employe(cle, "ABC0123")
        scelle = pseudo.sceller("échange".encode(), cle, nom)
        self.assertEqual(pseudo.ouvrir(scelle, cle, nom).decode(), "échange")
        self.assertNotEqual(scelle, pseudo.sceller("échange".encode(), cle, nom))  # deux messages égaux ne se reconnaissent pas

    def test_refuse_une_autre_cle_ou_un_autre_employe(self):
        cle = pseudo.nouvelle_cle()
        scelle = pseudo.sceller(b"message", cle, "E1")
        for autre_cle, autre_nom in ((pseudo.nouvelle_cle(), "E1"), (cle, "E2")):
            with self.assertRaises(InvalidTag):
                pseudo.ouvrir(scelle, autre_cle, autre_nom)


if __name__ == "__main__":
    unittest.main()
