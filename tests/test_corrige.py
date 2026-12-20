"""Les lignes ci-dessous sont inventées : la licence de CERT r4.2 interdit de redistribuer ses données."""
import tempfile
import unittest
from datetime import datetime
from pathlib import Path

from vigie.corrige import lire_enquetes, lire_evenements

INSIDERS = """dataset,scenario,details,user,start,end
2,1,r2.csv,ZZZ0001,01/05/2010 08:00:00,01/06/2010 09:00:00
4.2,1,r4.2-1-AAA0001.csv,AAA0001,03/01/2010 21:10:00,03/02/2010 02:30:00
4.2,3,r4.2-3-BBB0002.csv,BBB0002,04/10/2010 10:00:00,04/10/2010 18:00:00
"""
PREMIERE = """logon,{A1},03/01/2010 21:10:00,AAA0001,PC-0001,Logon
device,{A1},03/01/2010 21:15:00,AAA0001,PC-0001,Connect
http,{A2},03/01/2010 21:20:00,AAA0001,PC-0001,http://exemple.test/a,"texte, avec virgule"
"""
SECONDE = """file,{B1},04/10/2010 10:05:00,BBB0002,PC-0002,outil.exe,"4D-5A contenu, avec virgule"
logon,{B2},04/10/2010 17:00:00,CHEF003,PC-0003,Logon
"""


class TestCorrige(unittest.TestCase):
    def setUp(self):
        dossier = tempfile.TemporaryDirectory()
        self.addCleanup(dossier.cleanup)
        self.dossier = Path(dossier.name)
        self.ecrire("insiders.csv", INSIDERS)
        self.ecrire("r4.2-1/r4.2-1-AAA0001.csv", PREMIERE)
        self.ecrire("r4.2-3/r4.2-3-BBB0002.csv", SECONDE)

    def ecrire(self, nom, contenu):
        chemin = self.dossier / nom
        chemin.parent.mkdir(exist_ok=True)
        chemin.write_text(contenu, encoding="utf-8")

    def evenements(self, **options):
        return list(lire_evenements(self.dossier, lire_enquetes(self.dossier), **options))

    def test_seule_la_version_demandee_est_lue(self):
        self.assertEqual([(e.coupable, e.scenario) for e in lire_enquetes(self.dossier)], [("AAA0001", 1), ("BBB0002", 3)])
        with self.assertRaisesRegex(ValueError, "version 9"):
            lire_enquetes(self.dossier, version="9")

    def test_journaux_ecartes_et_meme_identifiant_dans_deux_journaux(self):
        self.assertEqual([(e.source, e.id_source, e.scenario) for e in self.evenements()],
                         [("logon", "{A1}", 1), ("device", "{A1}", 1), ("file", "{B1}", 3), ("logon", "{B2}", 3)])
        self.assertEqual(self.evenements()[0].instant, datetime(2010, 3, 1, 21, 10))
        self.assertEqual(len(self.evenements(sources=("http",))), 1)

    def test_compte_usurpe(self):
        usurpation = self.evenements()[-1]
        self.assertEqual((usurpation.compte, usurpation.coupable), ("CHEF003", "BBB0002"))

    def test_doublon_refuse(self):
        self.ecrire("r4.2-3/r4.2-3-BBB0002.csv", SECONDE + SECONDE)
        with self.assertRaisesRegex(ValueError, "deux fois"):
            self.evenements()


if __name__ == "__main__":
    unittest.main()
