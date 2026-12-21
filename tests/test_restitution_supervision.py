"""Prometheus et Grafana : fichiers valides, et chaque requête porte sur une métrique que l'exportateur publie vraiment."""
import importlib.util
import json
import re
import unittest
from pathlib import Path

import yaml

from vigie.restitution.exportateur import METRIQUES

RACINE = Path(__file__).resolve().parents[1]
PROMETHEUS = RACINE / "infra" / "prometheus"
GRAFANA = RACINE / "infra" / "grafana"
ALERTES = ("VigieFluxMuet", "VigieRetardCroissant", "VigieLatenceElevee", "VigieQuarantaineAnormale")
SUFFIXES = {"histogram": ("_bucket", "_count", "_sum"), "counter": ("",), "gauge": ("",)}
SERIES_DE_PROMETHEUS = {"up", "ALERTS"}  # séries créées par Prometheus lui-même


def lire(chemin: Path):
    return yaml.safe_load(chemin.read_text(encoding="utf-8"))


def series_connues() -> set[str]:
    return {nom + s for nom, (genre, _, _) in METRIQUES.items() for s in SUFFIXES[genre]} | SERIES_DE_PROMETHEUS


def series_citees(expression: str) -> set[str]:
    """Noms de séries d'une requête PromQL : les mots vigie_*, plus up et ALERTS."""
    sans_textes = re.sub(r'"[^"]*"', '""', expression)
    return set(re.findall(r"\bvigie_[a-z0-9_]+\b", sans_textes)) | (
        set(re.findall(r"\b(up|ALERTS)\s*\{", sans_textes)))


def generateur():
    spec = importlib.util.spec_from_file_location("generer_tableau", GRAFANA / "generer_tableau.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TestPrometheus(unittest.TestCase):
    def test_configuration(self):
        conf = lire(PROMETHEUS / "prometheus.yml")
        for fichier in conf["rule_files"]:
            self.assertTrue((PROMETHEUS / fichier).exists(), fichier)
        cibles = {c["job_name"]: [t for s in c["static_configs"] for t in s["targets"]] for c in conf["scrape_configs"]}
        self.assertEqual(cibles, {"outils": ["outils:9108"], "prometheus": ["localhost:9090"]})
        compose = (RACINE / "compose.yaml").read_text(encoding="utf-8")
        self.assertIn('command: [python, -m, vigie.restitution.exportateur, "9108"]', compose)
        self.assertIn("./infra/prometheus:/etc/prometheus:ro", compose)

    def test_quatre_alertes(self):
        regles = [r for g in lire(PROMETHEUS / "regles.yml")["groups"] for r in g["rules"]]
        self.assertEqual(tuple(r["alert"] for r in regles), ALERTES)
        for r in regles:
            self.assertIn(r["labels"]["gravite"], ("critique", "attention"))
            self.assertEqual(set(r["annotations"]), {"resume", "action"})
            inconnues = series_citees(r["expr"]) - series_connues()
            self.assertFalse(inconnues, f"{r['alert']} : séries inconnues {inconnues}")
        self.assertIn('up{job="outils"}', regles[0]["expr"])  # même nom de tâche que prometheus.yml

    def test_chaque_alerte_se_declenche_et_se_tait(self):
        essais = lire(PROMETHEUS / "regles_test.yml")
        self.assertEqual(essais["rule_files"], ["regles.yml"])
        vus = {a: set() for a in ALERTES}
        for essai in essais["tests"]:
            for cas in essai["alert_rule_test"]:
                vus[cas["alertname"]].add(bool(cas["exp_alerts"]))
                for attendue in cas["exp_alerts"]:
                    self.assertIn("gravite", attendue["exp_labels"])
            for serie in essai["input_series"]:
                nom = re.match(r"[A-Za-z_:][A-Za-z0-9_:]*", serie["series"]).group(0)
                self.assertIn(nom, series_connues(), serie["series"])
        self.assertEqual(vus, {a: {True, False} for a in ALERTES})


class TestGrafana(unittest.TestCase):
    def setUp(self):
        self.tableau = json.loads((GRAFANA / "tableaux" / "vigie-sante.json").read_text(encoding="utf-8"))

    def test_quinze_panneaux(self):
        panneaux = self.tableau["panels"]
        self.assertEqual(len(panneaux), 15)
        self.assertEqual(len({p["id"] for p in panneaux}), 15)
        self.assertEqual(self.tableau["uid"], "vigie-sante")
        for p in panneaux:
            self.assertTrue(p["targets"], p["title"])
            self.assertLessEqual(p["gridPos"]["x"] + p["gridPos"]["w"], 24)

    def test_requetes_sur_des_metriques_publiees(self):
        connues = series_connues()
        utilisees = set()
        for p in self.tableau["panels"]:
            for cible in p["targets"]:
                citees = series_citees(cible["expr"])
                self.assertTrue(citees, f"{p['title']} : aucune métrique")
                self.assertFalse(citees - connues, f"{p['title']} : séries inconnues {citees - connues}")
                utilisees |= citees
        # les métriques principales de l'exportateur ont toutes un panneau
        for nom in ("vigie_flux_attendu", "vigie_flux_retard_messages", "vigie_kafka_messages_total", "vigie_cdc_retard_bytes",
                    "vigie_qualite_rejets_total", "vigie_porte_qualite_verdict", "vigie_collecte_ok"):
            self.assertIn(nom, utilisees)

    def test_source_de_donnees(self):
        source = lire(GRAFANA / "provisioning" / "datasources" / "prometheus.yml")["datasources"][0]
        self.assertEqual((source["uid"], source["type"], source["url"]), ("prometheus", "prometheus", "http://prometheus:9090"))
        for p in self.tableau["panels"]:
            self.assertEqual(p["datasource"]["uid"], source["uid"])
        fournisseur = lire(GRAFANA / "provisioning" / "dashboards" / "vigie.yml")["providers"][0]
        compose = (RACINE / "compose.yaml").read_text(encoding="utf-8")
        self.assertIn(f"./infra/grafana/tableaux:{fournisseur['options']['path']}:ro", compose)
        self.assertIn("GF_SECURITY_ADMIN_USER", compose)

    def test_json_a_jour(self):
        module = generateur()
        definition = lire(GRAFANA / "panneaux.yml")
        self.assertEqual((GRAFANA / "tableaux" / "vigie-sante.json").read_text(encoding="utf-8"), module.texte(definition),
                         "lancer python infra/grafana/generer_tableau.py")


if __name__ == "__main__":
    unittest.main()
