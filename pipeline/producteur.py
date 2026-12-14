"""Producteur : publie les positions des avions dans Kafka.

Par défaut, il interroge OpenSky à intervalle régulier. Avec --simulation, il rejoue des
relevés enregistrés, sans réseau.
"""

import argparse
import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer

from pipeline.config import KAFKA_SERVEURS, TOPIC_POSITIONS, demarrer_service
from pipeline.opensky import ClientOpenSky, ErreurOpenSky
from pipeline.validation import est_commercial

# Nord de la France, de Paris à Lille (8 degrés carrés, donc 1 crédit par relevé).
ZONE = {"lamin": 48.5, "lomin": 1.5, "lamax": 51.2, "lomax": 4.5}

# Simulation : une ligne par relevé, chaque ligne contient la liste des messages publiés.
RELEVES_ENREGISTRES = Path("data/simulation/releves.jsonl")
PAUSE_SIMULATION_S = 5
# Faux messages ajoutés à la simulation pour montrer le topic de rejets.
MESSAGES_INVALIDES = [
    {"icao24": "abcdef", "indicatif": "TEST1", "au_sol": False, "latitude": 120, "longitude": 3},
    {"icao24": "pas-un-code", "indicatif": "TEST2", "au_sol": False},
]

log = logging.getLogger(__name__)


def vers_message(etat: list) -> dict:
    """Nomme les champs du tableau renvoyé par /states/all. Unités : m, m/s, degrés."""
    horodatage = etat[3]
    if horodatage is not None:
        horodatage = datetime.fromtimestamp(horodatage, timezone.utc).isoformat()
    return {
        "icao24": etat[0],
        "horodatage": horodatage,
        "indicatif": (etat[1] or "").strip(),
        "pays": etat[2],
        "latitude": etat[6],
        "longitude": etat[5],
        "altitude_m": etat[7],
        "au_sol": etat[8],
        "vitesse_ms": etat[9],
        "cap_deg": etat[10],
        "taux_vertical_ms": etat[11],
    }


def relever(client: ClientOpenSky) -> list[dict]:
    etats = client.get("/states/all", ZONE)["states"] or []
    messages = [vers_message(etat) for etat in etats]
    commerciaux = [m for m in messages if est_commercial(m["indicatif"])]
    log.info("%d avions relevés, %d vols commerciaux", len(messages), len(commerciaux))
    return commerciaux


def signaler_echec(erreur, message) -> None:
    if erreur is not None:
        log.error("Message non livré à Kafka : %s", erreur)


def publier(producteur: Producer, messages: list[dict]) -> None:
    for message in messages:
        # Clé = icao24 : les positions d'un même avion vont dans la même partition,
        # donc elles sont lues dans l'ordre.
        producteur.produce(
            TOPIC_POSITIONS,
            key=message["icao24"],
            value=json.dumps(message),
            on_delivery=signaler_echec,
        )
    producteur.flush()


def simuler(producteur: Producer) -> None:
    """Rejoue une fois les relevés enregistrés, avec leurs horodatages d'origine."""
    publier(producteur, MESSAGES_INVALIDES)
    lignes = RELEVES_ENREGISTRES.read_text(encoding="utf-8").splitlines()
    for numero, ligne in enumerate(lignes, start=1):
        messages = json.loads(ligne)
        publier(producteur, messages)
        log.info("Simulation : relevé %d/%d, %d positions", numero, len(lignes), len(messages))
        time.sleep(PAUSE_SIMULATION_S)
    log.info("Simulation terminée")


def suivre_opensky(producteur: Producer) -> None:
    """Interroge OpenSky à intervalle régulier, sans fin."""
    intervalle = int(os.environ.get("INTERVALLE_S", "300"))
    client = ClientOpenSky(
        os.environ.get("OPENSKY_CLIENT_ID", ""),
        os.environ.get("OPENSKY_CLIENT_SECRET", ""),
    )
    while True:
        try:
            publier(producteur, relever(client))
        except ErreurOpenSky as erreur:
            log.error("Relevé ignoré : %s", erreur)
        time.sleep(intervalle)


def main() -> None:
    demarrer_service()
    arguments = argparse.ArgumentParser(description=__doc__)
    arguments.add_argument(
        "--simulation", action="store_true", help="rejoue des relevés enregistrés, sans réseau"
    )
    simulation = arguments.parse_args().simulation
    producteur = Producer(
        {
            "bootstrap.servers": KAFKA_SERVEURS,
            # Pas de doublon ni de désordre si Kafka oblige à renvoyer un message.
            "enable.idempotence": True,
        }
    )
    if simulation:
        simuler(producteur)
    else:
        suivre_opensky(producteur)


if __name__ == "__main__":
    main()
