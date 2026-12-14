import json
from datetime import timedelta

import pytest

from pipeline.validation import DonneeInvalide, est_commercial, valider_position, valider_vol

VOL = {
    "icao24": "440080", "callsign": "EJU568H ", "firstSeen": 1794609998,
    "lastSeen": 1794614368, "estDepartureAirport": "LFMN", "estArrivalAirport": "LFPG",
}
POSITION = {
    "icao24": "39856a", "horodatage": "2026-12-14T09:07:12+00:00", "indicatif": "AFR1234",
    "pays": "France", "latitude": 49.5, "longitude": 2.5, "altitude_m": 10000.0,
    "au_sol": False, "vitesse_ms": 230.0, "cap_deg": 180.0, "taux_vertical_ms": 0,
}


@pytest.mark.parametrize("indicatif", ["AFR1234", "EZY45AB", "BEL7QJ", " RYR8 "])
def test_indicatif_de_compagnie_accepte(indicatif):
    assert est_commercial(indicatif)


@pytest.mark.parametrize("indicatif", ["FGABC", "N123AB", "DEABC", "", None, 42])
def test_avion_prive_ecarte(indicatif):
    assert not est_commercial(indicatif)


def test_vol_nettoye():
    vol = valider_vol(json.dumps(VOL))
    assert vol["indicatif"] == "EJU568H"
    assert vol["depart"] == "LFMN"
    assert vol["dernier_contact"] - vol["premier_contact"] == timedelta(seconds=4370)
    assert vol["premier_contact"].tzinfo is not None


def test_depart_sans_code_oaci_devient_null():
    vol = valider_vol(json.dumps({**VOL, "estDepartureAirport": "CN-0284"}))
    assert vol["depart"] is None


@pytest.mark.parametrize("modification, raison", [
    ({"icao24": "zz12"}, "icao24"),
    ({"callsign": "FGABC"}, "non commercial"),
    ({"estArrivalAirport": None}, "arrivée"),
    ({"firstSeen": "hier"}, "firstSeen"),
    ({"lastSeen": VOL["firstSeen"] - 60}, "durée"),
    ({"lastSeen": VOL["firstSeen"] + 21 * 3600}, "durée"),
])
def test_vol_rejete(modification, raison):
    with pytest.raises(DonneeInvalide, match=raison):
        valider_vol(json.dumps({**VOL, **modification}))


def test_position_valide():
    position = valider_position(json.dumps(POSITION).encode())
    assert position["icao24"] == "39856a"
    assert position["horodatage"].tzinfo is not None


@pytest.mark.parametrize("contenu, raison", [
    (b"pas du json", "JSON"),
    (b"[1, 2]", "objet"),
    (json.dumps({**POSITION, "latitude": 120}).encode(), "latitude"),
    (json.dumps({**POSITION, "icao24": "pas-un-code"}).encode(), "icao24"),
    (json.dumps({**POSITION, "au_sol": "non"}).encode(), "au_sol"),
    (json.dumps({**POSITION, "horodatage": "2026-12-14T09:07:12"}).encode(), "fuseau"),
    (json.dumps({**POSITION, "horodatage": "2099-01-01T00:00:00+00:00"}).encode(), "futur"),
])
def test_position_rejetee(contenu, raison):
    with pytest.raises(DonneeInvalide, match=raison):
        valider_position(contenu)
