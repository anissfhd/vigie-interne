"""config.erreur_pg : une erreur de PostgreSQL décrite pour un journal public, sans aucune valeur de ligne."""
import types
import unittest

from vigie import config


class CheckViolation(Exception):
    """Comme psycopg2.errors.CheckViolation : message et DETAIL citent la ligne refusée, diag porte les noms du schéma."""

    pgcode = "23514"

    def __init__(self):
        super().__init__('new row for relation "alertes" violates check constraint "alertes_score_max_check"\n'
                         "DETAIL:  Failing row contains (7, 2010-06-17, critique, 2, E5e64fa, 4 - Service, Salesman).")
        self.diag = types.SimpleNamespace(table_name="alertes", column_name=None,
                                          constraint_name="alertes_score_max_check",
                                          message_detail="Failing row contains (7, 2010-06-17, critique, 2, E5e64fa).")


class ErreurPg(unittest.TestCase):
    def test_noms_du_schema_sans_la_ligne(self):
        texte = config.erreur_pg(CheckViolation())
        self.assertEqual(texte, "CheckViolation, SQLSTATE 23514, table alertes, contrainte alertes_score_max_check")
        for valeur in ("Failing row", "E5e64fa", "Service", "Salesman", "DETAIL", "2010-06-17"):
            self.assertNotIn(valeur, texte)

    def test_erreur_sans_diagnostic(self):
        """Connexion perdue, ou exception qui n'en est pas une de psycopg2 : la classe seule."""
        self.assertEqual(config.erreur_pg(OSError("serveur parti avec la ligne (E5e64fa)")),
                         "OSError, SQLSTATE inconnu")
        erreur = CheckViolation()
        erreur.diag = types.SimpleNamespace(table_name=None, column_name="score_max", constraint_name="")
        self.assertEqual(config.erreur_pg(erreur), "CheckViolation, SQLSTATE 23514, colonne score_max")


if __name__ == "__main__":
    unittest.main()
