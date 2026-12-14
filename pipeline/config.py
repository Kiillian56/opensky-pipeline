"""Réglages communs aux services."""

import logging
import os
import signal
import sys

KAFKA_SERVEURS = os.environ.get("KAFKA_SERVEURS", "localhost:9092")
REDIS_HOTE = os.environ.get("REDIS_HOTE", "localhost")
TOPIC_POSITIONS = "positions"
TOPIC_REJETS = "positions_rejets"


def demarrer_service() -> None:
    """Configure les logs et transforme l'arrêt Docker (SIGTERM) en sortie propre."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    # sys.exit lève SystemExit : les blocs finally s'exécutent avant l'arrêt.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
