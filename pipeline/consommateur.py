"""Consommateur : lit les positions dans Kafka, les écrit dans PostgreSQL, met Redis à jour."""

import json
import logging

import psycopg
import redis
from confluent_kafka import Consumer, KafkaException, Message, Producer

from pipeline.config import (
    KAFKA_SERVEURS,
    REDIS_HOTE,
    TOPIC_POSITIONS,
    TOPIC_REJETS,
    demarrer_service,
)
from pipeline.indicateurs import rafraichir
from pipeline.validation import DonneeInvalide, valider_position

TAILLE_LOT = 500

# Idempotent : une position déjà enregistrée (même avion, même instant) est ignorée.
INSERTION = """
    INSERT INTO positions (icao24, horodatage, indicatif, pays, latitude, longitude,
                           altitude_m, au_sol, vitesse_ms, cap_deg, taux_vertical_ms)
    VALUES (%(icao24)s, %(horodatage)s, %(indicatif)s, %(pays)s, %(latitude)s, %(longitude)s,
            %(altitude_m)s, %(au_sol)s, %(vitesse_ms)s, %(cap_deg)s, %(taux_vertical_ms)s)
    ON CONFLICT (icao24, horodatage) DO NOTHING
"""

log = logging.getLogger(__name__)


def ecrire(connexion: psycopg.Connection, position: dict) -> int:
    """Insère une position. Renvoie 1 si elle est nouvelle, 0 si c'est un doublon."""
    try:
        # Point de sauvegarde : une ligne refusée n'annule pas le reste du lot.
        with connexion.transaction():
            return connexion.execute(INSERTION, position).rowcount
    except (psycopg.DataError, psycopg.IntegrityError) as erreur:
        raise DonneeInvalide(f"refusé par PostgreSQL : {erreur}") from erreur


def rejeter(producteur: Producer, message: Message, raison: str) -> None:
    contenu = message.value()
    rejet = {
        "raison": raison,
        "partition": message.partition(),
        "offset": message.offset(),
        "contenu": contenu.decode("utf-8", "replace") if contenu is not None else None,
    }
    producteur.produce(TOPIC_REJETS, key=message.key(), value=json.dumps(rejet))


def traiter_lot(
    connexion: psycopg.Connection, producteur: Producer, messages: list[Message]
) -> None:
    nouvelles = rejets = 0
    with connexion.transaction():
        for message in messages:
            if message.error():
                raise KafkaException(message.error())
            try:
                nouvelles += ecrire(connexion, valider_position(message.value()))
            except DonneeInvalide as erreur:
                rejeter(producteur, message, str(erreur))
                rejets += 1
    if producteur.flush(30) > 0:
        raise RuntimeError("Rejets non livrés à Kafka")
    log.info(
        "%d messages : %d nouveaux, %d doublons, %d rejets",
        len(messages), nouvelles, len(messages) - nouvelles - rejets, rejets,
    )


def main() -> None:
    demarrer_service()
    consommateur = Consumer(
        {
            "bootstrap.servers": KAFKA_SERVEURS,
            "group.id": "positions-postgres",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    producteur = Producer({"bootstrap.servers": KAFKA_SERVEURS})
    cache = redis.Redis(host=REDIS_HOTE)
    consommateur.subscribe([TOPIC_POSITIONS])
    try:
        with psycopg.connect(autocommit=True) as connexion:
            rafraichir(connexion, cache)  # Redis a pu être vidé pendant l'arrêt
            while True:
                messages = consommateur.consume(TAILLE_LOT, timeout=1)
                if messages:
                    traiter_lot(connexion, producteur, messages)
                    rafraichir(connexion, cache)
                    # Offset validé APRÈS les écritures. En cas de panne entre les deux,
                    # le lot est relu : ON CONFLICT ignore les lignes déjà écrites et
                    # Redis est recalculé à l'identique.
                    consommateur.commit(asynchronous=False)
    finally:
        consommateur.close()


if __name__ == "__main__":
    main()
