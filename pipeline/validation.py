"""Contrôle et nettoyage des données avant leur écriture dans PostgreSQL."""

import json
import re
from datetime import datetime, timedelta, timezone

ICAO24 = re.compile(r"[0-9a-f]{6}")
CODE_OACI = re.compile(r"[A-Z]{4}")
# Vol commercial : code compagnie OACI (3 lettres) puis numéro, ex. AFR1234.
VOL_COMMERCIAL = re.compile(r"[A-Z]{3}[0-9][A-Z0-9]{0,4}")
# Le plus long vol commercial du monde dure environ 19 h. Au-delà, OpenSky a
# sans doute fusionné plusieurs vols du même avion.
DUREE_MAX_VOL = timedelta(hours=20)

# Champ : (minimum, maximum, obligatoire). Les bornes larges repèrent les valeurs aberrantes.
NOMBRES = {
    "latitude": (-90, 90, True),
    "longitude": (-180, 180, True),
    "altitude_m": (-500, 25_000, False),
    "vitesse_ms": (0, 1_000, False),
    "cap_deg": (0, 360, False),
    "taux_vertical_ms": (-200, 200, False),
}


class DonneeInvalide(Exception):
    """La donnée ne peut pas être chargée ; le texte de l'erreur donne la raison."""


def est_commercial(indicatif) -> bool:
    """Faux pour les avions privés, dont l'indicatif est souvent l'immatriculation.

    Ils sont écartés dès la collecte pour ne conserver aucune donnée personnelle.
    """
    return isinstance(indicatif, str) and bool(VOL_COMMERCIAL.fullmatch(indicatif.strip()))


def lire_objet(contenu: bytes | str | None) -> dict:
    try:
        objet = json.loads(contenu)
    except (TypeError, ValueError) as erreur:
        raise DonneeInvalide("JSON illisible") from erreur
    if not isinstance(objet, dict):
        raise DonneeInvalide("objet JSON attendu")
    return objet


def valider_vol(contenu: str) -> dict:
    """Nettoie un vol de la couche brute, ou lève DonneeInvalide."""
    vol = lire_objet(contenu)
    if not ICAO24.fullmatch(str(vol.get("icao24"))):
        raise DonneeInvalide("icao24 absent ou mal formé")
    if not est_commercial(vol.get("callsign")):
        raise DonneeInvalide("indicatif absent ou non commercial")
    if not CODE_OACI.fullmatch(str(vol.get("estArrivalAirport"))):
        raise DonneeInvalide("aéroport d'arrivée absent ou mal formé")

    premier_contact = lire_epoch(vol.get("firstSeen"), "firstSeen")
    dernier_contact = lire_epoch(vol.get("lastSeen"), "lastSeen")
    duree = dernier_contact - premier_contact
    if not timedelta(0) < duree <= DUREE_MAX_VOL:
        raise DonneeInvalide(f"durée de vol aberrante : {duree}")

    # OpenSky invente un code (ex. CN-0284) pour les terrains sans code OACI.
    depart = str(vol.get("estDepartureAirport"))
    return {
        "icao24": vol["icao24"],
        "premier_contact": premier_contact,
        "dernier_contact": dernier_contact,
        "indicatif": vol["callsign"].strip(),
        "depart": depart if CODE_OACI.fullmatch(depart) else None,
        "arrivee": vol["estArrivalAirport"],
    }


def lire_epoch(valeur, champ: str) -> datetime:
    if isinstance(valeur, bool) or not isinstance(valeur, int):
        raise DonneeInvalide(f"{champ} absent ou non entier")
    try:
        return datetime.fromtimestamp(valeur, timezone.utc)
    except (ValueError, OverflowError, OSError) as erreur:
        raise DonneeInvalide(f"{champ} hors limites") from erreur


def valider_position(contenu: bytes | None) -> dict:
    """Renvoie la position prête à insérer, ou lève DonneeInvalide."""
    position = lire_objet(contenu)

    if not ICAO24.fullmatch(str(position.get("icao24"))):
        raise DonneeInvalide("icao24 absent ou mal formé")
    if not isinstance(position.get("indicatif"), str) or not position["indicatif"]:
        raise DonneeInvalide("indicatif absent")
    if not isinstance(position.get("pays"), (str, type(None))):
        raise DonneeInvalide("pays non textuel")
    if not isinstance(position.get("au_sol"), bool):
        raise DonneeInvalide("au_sol absent ou non booléen")

    for champ, (minimum, maximum, obligatoire) in NOMBRES.items():
        valeur = position.get(champ)
        if valeur is None:
            if obligatoire:
                raise DonneeInvalide(f"{champ} absent")
        elif isinstance(valeur, bool) or not isinstance(valeur, (int, float)):
            raise DonneeInvalide(f"{champ} non numérique")
        elif not minimum <= valeur <= maximum:
            raise DonneeInvalide(f"{champ} hors limites : {valeur}")

    return {
        "icao24": position["icao24"],
        "horodatage": lire_horodatage(position.get("horodatage")),
        "indicatif": position["indicatif"],
        "pays": position.get("pays"),
        "au_sol": position["au_sol"],
        **{champ: position.get(champ) for champ in NOMBRES},
    }


def lire_horodatage(valeur) -> datetime:
    try:
        horodatage = datetime.fromisoformat(valeur)
    except (TypeError, ValueError) as erreur:
        raise DonneeInvalide("horodatage absent ou mal formé") from erreur
    if horodatage.tzinfo is None:
        raise DonneeInvalide("horodatage sans fuseau horaire")
    if horodatage > datetime.now(timezone.utc) + timedelta(minutes=5):
        raise DonneeInvalide("horodatage dans le futur")
    return horodatage
