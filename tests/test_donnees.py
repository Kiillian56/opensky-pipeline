"""Vérifie les fichiers versionnés dans data/ : aucune donnée personnelle, format attendu."""
import json
from pathlib import Path

import pytest

from pipeline.validation import DonneeInvalide, est_commercial, valider_position, valider_vol

FICHIERS_BRUTS = sorted(Path("data/brut").glob("*/*.jsonl"))
RELEVES = Path("data/simulation/releves.jsonl")


def test_la_couche_brute_couvre_30_jours_par_aeroport():
    for aeroport in ("LFPG", "LFQQ"):
        assert len(list(Path("data/brut", aeroport).glob("*.jsonl"))) >= 30


@pytest.mark.parametrize("fichier", FICHIERS_BRUTS, ids=lambda f: f"{f.parent.name}/{f.name}")
def test_couche_brute_sans_avion_prive(fichier):
    for ligne in fichier.read_text(encoding="utf-8").splitlines():
        assert est_commercial(json.loads(ligne)["callsign"]), ligne


def test_la_couche_brute_se_charge_presque_entierement():
    total = rejets = 0
    for fichier in FICHIERS_BRUTS:
        for ligne in fichier.read_text(encoding="utf-8").splitlines():
            total += 1
            try:
                valider_vol(ligne)
            except DonneeInvalide:
                rejets += 1
    assert total > 0 and rejets / total < 0.01


def test_releves_de_simulation_commerciaux_et_presque_tous_valides():
    total, raisons = 0, []
    for ligne in RELEVES.read_text(encoding="utf-8").splitlines():
        for message in json.loads(ligne):
            total += 1
            assert est_commercial(message["indicatif"])
            try:
                valider_position(json.dumps(message))
            except DonneeInvalide as erreur:
                raisons.append(str(erreur))
    # Les relevés réels contiennent deux altitudes aberrantes (plus de 25 km) :
    # elles doivent partir dans le topic de rejets.
    assert len(raisons) < total * 0.01
    assert all(raison.startswith("altitude_m hors limites") for raison in raisons)
