import json
from datetime import datetime, timezone

import pytest

from pipeline.indicateurs import resumer
from pipeline.producteur import MESSAGES_INVALIDES, vers_message
from pipeline.validation import DonneeInvalide, valider_position


def test_vers_message_nomme_les_champs_de_l_api():
    etat = ["39856a", "AFR1234 ", "France", 1797238032, 1797238033, 2.35, 48.85,
            10668.0, False, 230.5, 90.0, -1.5, None, 10900.0, "1000", False, 0]
    message = vers_message(etat)
    assert message["indicatif"] == "AFR1234"
    assert (message["latitude"], message["longitude"]) == (48.85, 2.35)
    assert message["horodatage"] == "2026-12-14T08:47:12+00:00"
    assert valider_position(json.dumps(message))


@pytest.mark.parametrize("message", MESSAGES_INVALIDES)
def test_les_faux_messages_de_la_simulation_sont_bien_rejetes(message):
    with pytest.raises(DonneeInvalide):
        valider_position(json.dumps(message))


def position(au_sol, altitude, vitesse, heure):
    return {"au_sol": au_sol, "altitude_m": altitude, "vitesse_ms": vitesse,
            "horodatage": datetime(2026, 12, 14, heure, tzinfo=timezone.utc)}


def test_resumer():
    resume = resumer([
        position(False, 10000, 250, 9),
        position(False, 6000, None, 10),
        position(True, None, 5, 8),
    ])
    assert resume == {
        "derniere_position": "2026-12-14T10:00:00+00:00",
        "avions_en_vol": 2,
        "avions_au_sol": 1,
        "altitude_moyenne_m": 8000,
        "vitesse_max_ms": 250,
    }
