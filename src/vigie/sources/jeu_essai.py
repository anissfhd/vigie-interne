"""Petit jeu fictif au format exact de CERT r4.2, pour développer et tester sans les vraies données.

    python -m vigie.sources.jeu_essai --sortie donnees/essai --graine 1

Tout est inventé : aucun résultat du rapport ne doit venir de ce jeu. Il reproduit les pièges du vrai : connexions
manquantes, clés jamais retirées, événements de la même seconde, comptes usurpés, lignes à ignorer dans le corrigé.
"""
from __future__ import annotations

import argparse
import csv
import json
import random
import string
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path

from vigie.sources.annuaire import COLONNES as COLONNES_LDAP

NB_EMPLOYES = 90
DEBUT, FIN = date(2010, 1, 4), date(2010, 6, 30)
MOIS = ("2009-12", "2010-01", "2010-02", "2010-03", "2010-04", "2010-05", "2010-06")
POSTES_PARTAGES = ("PC-0901", "PC-0902", "PC-0903")
FONCTIONS = ("Technician", "Salesman", "SoftwareEngineer", "ProductionLineWorker")
# (scénario, premier jour), répartis entre apprentissage, validation et test.
INCIDENTS = (
    (1, "2010-03-08"), (1, "2010-03-22"), (1, "2010-04-05"), (1, "2010-04-12"),
    (2, "2010-03-10"), (2, "2010-03-24"), (2, "2010-04-07"), (2, "2010-04-12"), (3, "2010-03-17"), (3, "2010-04-21"),
    (1, "2010-05-05"), (1, "2010-05-11"), (2, "2010-05-04"), (2, "2010-05-10"), (3, "2010-05-18"),
    (1, "2010-06-09"), (1, "2010-06-14"), (2, "2010-06-09"), (2, "2010-06-14"), (3, "2010-06-17"),
)
DEPARTS_ORDINAIRES = ("2010-02-12", "2010-03-19", "2010-04-23", "2010-05-28")
ENTETES = {"doc": "D0-CF-11-E0-A1-B1-1A-E1", "pdf": "25-50-44-46-2D", "jpg": "FF-D8", "zip": "50-4B-03-04-14", "txt": "68-65-6C-6C", "exe": "4D-5A-90-00"}


@dataclass
class Employe:
    numero: int
    fonction: str
    responsable: int | None
    arrivee: float  # heure habituelle de début
    duree: float
    usb: bool
    depart: date | None = None

    @property
    def identifiant(self) -> str:
        return f"EMP{self.numero:04d}"

    @property
    def nom(self) -> str:
        return f"Prenom{self.numero:02d} Nom{self.numero:02d}"

    @property
    def poste(self) -> str:
        return f"PC-{self.numero:04d}"


class Generateur:
    def __init__(self, graine: int):
        self.hasard = random.Random(graine)
        self.lignes = {"logon": [], "device": [], "file": []}
        self.deja_tires = set()

    def identifiant(self) -> str:
        """Même forme que dans CERT, par exemple {A1B2-C3DE45FG-6789HIJK}."""
        def serie(modele: str) -> str:
            return "".join(self.hasard.choice(string.ascii_uppercase if c == "A" else string.digits) for c in modele)
        while (nouveau := "{" + "-".join(map(serie, ("A0A0", "A0AA00AA", "0000AAAA"))) + "}") in self.deja_tires:
            pass
        self.deja_tires.add(nouveau)
        return nouveau

    def noter(self, table: str, instant: datetime, employe: str, poste: str, *details: str) -> list[str]:
        ligne = [self.identifiant(), instant.strftime("%m/%d/%Y %H:%M:%S"), employe, poste, *details]
        self.lignes[table].append((instant, ligne))
        return [table, *ligne]

    def copier(self, instant: datetime, e: Employe, extension: str) -> list[str]:
        nom = "".join(self.hasard.choices(string.ascii_uppercase + string.digits, k=8)) + "." + extension
        mots = " ".join(self.hasard.choices(("rapport", "client", "projet", "budget", "plan"), k=self.hasard.randint(5, 40)))
        return self.noter("file", instant, e.identifiant, e.poste, nom, f"{ENTETES[extension]} {mots}")

    def visiter(self, instant: datetime, e: Employe, poste: str) -> None:
        self.noter("logon", instant, e.identifiant, poste, "Logon")
        self.noter("logon", instant + timedelta(minutes=self.hasard.randint(5, 40)), e.identifiant, poste, "Logoff")

    def journee_normale(self, jour: date, e: Employe, employes: list[Employe]) -> None:
        h = self.hasard
        if h.random() < (0.96 if jour.weekday() >= 5 else 0.03):
            return
        debut = datetime.combine(jour, datetime.min.time()) + timedelta(hours=e.arrivee, minutes=h.randint(-20, 20))
        duree = timedelta(hours=e.duree, minutes=h.randint(-20, 20))
        if h.random() > 0.01:  # quelques connexions manquent, comme dans le vrai jeu
            self.noter("logon", debut, e.identifiant, e.poste, "Logon")
        if h.random() < 0.6:
            self.noter("logon", debut + timedelta(hours=4, seconds=h.randint(0, 3000)), e.identifiant, e.poste, "Logon")
        if h.random() < 0.15:
            self.visiter(debut + timedelta(minutes=h.randint(60, 300)), e, h.choice(POSTES_PARTAGES))
        if e.fonction == "ITAdmin":
            for _ in range(2):
                self.visiter(debut + timedelta(minutes=h.randint(60, 400)), e, h.choice(employes).poste)
        if e.usb and h.random() < 0.7:
            for _ in range(h.randint(1, 3)):
                self.utiliser_cle(debut + timedelta(seconds=h.randint(1800, 25000)), e, h.randint(0, 4))
        self.noter("logon", debut + duree, e.identifiant, e.poste, "Logoff")

    def utiliser_cle(self, instant: datetime, e: Employe, copies: int, poste: str | None = None) -> list[list[str]]:
        poste = poste or e.poste
        actes = [self.noter("device", instant, e.identifiant, poste, "Connect")]
        for k in range(copies):
            self.copier(instant + timedelta(minutes=2 * k + 1), e, self.hasard.choice(("doc", "pdf", "jpg", "zip", "txt", "doc")))
        if self.hasard.random() > 0.05:  # poste éteint avant le retrait
            actes.append(self.noter("device", instant + timedelta(minutes=2 * copies + 5), e.identifiant, poste, "Disconnect"))
        return actes

    def incident(self, scenario: int, debut: date, e: Employe, chef: Employe) -> tuple[list[list[str]], date]:
        """Actes malveillants, dans le format du corrigé, et dernier jour de l'employé."""
        h, minuit = self.hasard, datetime.combine(debut, datetime.min.time())
        actes = []
        if scenario == 1:  # clé USB la nuit, alors que l'employé n'en utilisait pas
            jours = (0, 1, 3, 7)
            for j in jours:
                soir = minuit + timedelta(days=j, hours=21, minutes=h.randint(0, 90))
                actes.append(self.noter("logon", soir, e.identifiant, e.poste, "Logon"))
                actes += self.utiliser_cle(soir + timedelta(minutes=6), e, 0)
                actes.append(self.noter("logon", soir + timedelta(minutes=40), e.identifiant, e.poste, "Logoff"))
        elif scenario == 2:  # beaucoup plus de branchements que d'habitude, en journée
            jours = (0, 1, 2, 6, 7, 8)
            for j in jours:
                for k in range(h.randint(7, 11)):
                    actes += self.utiliser_cle(minuit + timedelta(days=j, hours=9, minutes=40 * k + h.randint(0, 15)), e, h.randint(0, 2))
        else:  # un administrateur installe un espion, puis agit le lendemain sous le compte de son supérieur
            jours = (0, 1)
            apres_midi = minuit + timedelta(hours=15, minutes=h.randint(0, 60))
            actes.append(self.noter("device", apres_midi, e.identifiant, e.poste, "Connect"))
            actes.append(self.copier(apres_midi + timedelta(minutes=4), e, "exe"))
            actes.append(self.noter("device", apres_midi + timedelta(minutes=9), e.identifiant, e.poste, "Disconnect"))
            chez_chef = apres_midi + timedelta(hours=2)
            actes.append(self.noter("logon", chez_chef, e.identifiant, chef.poste, "Logon"))
            actes.append(self.noter("device", chez_chef + timedelta(minutes=5), e.identifiant, chef.poste, "Connect"))
            fin = chez_chef + timedelta(minutes=12)  # deux actes dans la même seconde
            actes.append(self.noter("device", fin, e.identifiant, chef.poste, "Disconnect"))
            actes.append(self.noter("logon", fin, e.identifiant, chef.poste, "Logoff"))
            lendemain = minuit + timedelta(days=1, hours=18, minutes=h.randint(10, 80))
            actes.append(self.noter("logon", lendemain, chef.identifiant, chef.poste, "Logon"))
            actes.append(self.noter("logon", lendemain + timedelta(minutes=15), chef.identifiant, chef.poste, "Logoff"))
        return actes, debut + timedelta(days=jours[-1])


def creer_employes(h: random.Random) -> list[Employe]:
    employes = []
    for n in range(1, NB_EMPLOYES + 1):
        fonction = "President" if n == 1 else "Manager" if n <= 5 else "ITAdmin" if n <= 13 else FONCTIONS[n % len(FONCTIONS)]
        responsable = None if n == 1 else 1 if n <= 5 else 2 + n % 4
        employes.append(Employe(n, fonction, responsable, h.uniform(7.5, 9.5), h.uniform(8, 9.5), usb=n > 5 and n % 3 == 0))
    return employes


def ecrire(chemin: Path, lignes, fin_de_ligne: str = "\r\n") -> None:
    chemin.parent.mkdir(parents=True, exist_ok=True)
    with open(chemin, "w", encoding="utf-8", newline="") as flux:
        csv.writer(flux, lineterminator=fin_de_ligne).writerows(lignes)


def generer(sortie: Path, conf: dict, graine: int = 1) -> dict:
    """Écrit `sortie`/brut et `sortie`/conf.json. Rend la configuration, avec les nombres exacts attendus."""
    g = Generateur(graine)
    employes = creer_employes(g.hasard)
    reserve = {
        1: [e for e in employes if e.numero > 13 and not e.usb], 2: [e for e in employes if e.numero > 13 and e.usb],
        3: [e for e in employes if e.fonction == "ITAdmin"],
    }
    for jour in DEPARTS_ORDINAIRES:
        reserve[1].pop().depart = date.fromisoformat(jour)

    brut, corrige = sortie / "brut", []
    nb_actes = 0
    for scenario, jour in INCIDENTS:
        e = reserve[scenario].pop(0)
        actes, e.depart = g.incident(scenario, date.fromisoformat(jour), e, employes[e.responsable - 1])
        nb_actes += len(actes)
        instants = [datetime.strptime(a[2], "%m/%d/%Y %H:%M:%S") for a in actes]
        actes = [a for _, a in sorted(zip(instants, actes), key=lambda couple: couple[0])]
        # Lignes d'autres journaux, à ignorer : navigation (7 colonnes) et e-mail (12 colonnes).
        actes.insert(0, ["http", g.identifiant(), actes[0][2], e.identifiant, e.poste, "http://exemple.test/a", "un deux, trois"])
        actes.append(["email", g.identifiant(), actes[-1][2], e.identifiant, e.poste, "a@exemple.test", "", "", "b@exemple.test", "1200", "0", "mots"])
        detail = f"r4.2-{scenario}-{e.identifiant}.csv"
        ecrire(brut / "answers" / f"r4.2-{scenario}" / detail, actes)
        corrige.append(["4.2", scenario, detail, e.identifiant, *(t.strftime("%m/%d/%Y %H:%M:%S") for t in (min(instants), max(instants)))])
    corrige.append(["5.2", 1, "r5.2-1-ZZZ0001.csv", "ZZZ0001", "03/01/2010 08:00:00", "03/02/2010 08:00:00"])  # autre version, à filtrer
    ecrire(brut / "answers" / "insiders.csv", [["dataset", "scenario", "details", "user", "start", "end"], *corrige], "\n")

    for n in range((FIN - DEBUT).days + 1):
        jour = DEBUT + timedelta(days=n)
        for e in employes:
            if e.depart is None or jour <= e.depart:
                g.journee_normale(jour, e, employes)
    for table, colonnes in (("logon", ["activity"]), ("device", ["activity"]), ("file", ["filename", "content"])):
        lignes = [ligne for _, ligne in sorted(g.lignes[table], key=lambda couple: (couple[0], couple[1][0]))]
        ecrire(brut / f"{table}.csv", [["id", "date", "user", "pc", *colonnes], *lignes])
    for mois in MOIS:  # l'annuaire du mois M décrit la fin du mois M
        presents = [e for e in employes if e.depart is None or f"{e.depart:%Y-%m}" > mois]
        ecrire(brut / "LDAP" / f"{mois}.csv", [COLONNES_LDAP, *(
            [e.nom, e.identifiant, f"{e.nom.replace(' ', '.')}@exemple.test", e.fonction, "1", f"{1 + e.numero % 4} - Unite",
             f"{e.numero % 7} - Service", "" if e.numero % 9 == 0 else f"{e.numero % 5} - Equipe",
             employes[e.responsable - 1].nom if e.responsable else ""] for e in presents)], "\n")

    conf = {**conf, "attendu": {
        "lignes": {table: len(lignes) for table, lignes in g.lignes.items()},
        "periode": [f"{DEBUT}T00:00:00", f"{FIN}T23:59:59"],
        "employes": NB_EMPLOYES,
        "annuaire": [len(MOIS), sum(e.depart is not None for e in employes), 0, 0],
        "postes": [NB_EMPLOYES, 0, len(POSTES_PARTAGES)],
        "corrige": [nb_actes, len(INCIDENTS)],
    }}
    (sortie / "conf.json").write_text(json.dumps(conf, ensure_ascii=False, indent=2), encoding="utf-8")
    return conf


if __name__ == "__main__":
    analyseur = argparse.ArgumentParser(description="Crée le jeu d'essai fictif")
    analyseur.add_argument("--sortie", type=Path, required=True)
    analyseur.add_argument("--conf", type=Path, default=Path("conf/essai.json"))
    analyseur.add_argument("--graine", type=int, default=1)
    options = analyseur.parse_args()
    attendu = generer(options.sortie, json.loads(options.conf.read_text(encoding="utf-8")), options.graine)["attendu"]
    print("jeu d'essai écrit dans", options.sortie, ":", attendu)
