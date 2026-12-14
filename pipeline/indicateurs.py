"""Indicateurs du moment, stockés dans Redis pour le tableau de bord.

Tout est recalculé depuis PostgreSQL après chaque lot, puis remplacé en une seule
transaction Redis. Aucun compteur n'est incrémenté : relire un message deux fois, ou
repartir d'un Redis vide, donne toujours le même résultat.
"""

import json

import psycopg
import redis
from psycopg.rows import dict_row

POSITIONS = "positions:dernieres"  # hash : icao24 -> dernière position (JSON)
CLASSEMENT = "classement:compagnies"  # ensemble trié : compagnie -> avions vus en 24 h
RESUME = "indicateurs"  # hash : nom -> valeur

# Les périodes partent de la dernière position reçue et non de l'heure actuelle :
# le résultat est le même quand on rejoue des données anciennes.
DERNIERES_POSITIONS = """
    SELECT DISTINCT ON (icao24)
           icao24, horodatage, indicatif, pays, latitude, longitude,
           altitude_m, au_sol, vitesse_ms
    FROM positions
    WHERE horodatage > (SELECT max(horodatage) FROM positions) - INTERVAL '10 minutes'
    ORDER BY icao24, horodatage DESC
"""
AVIONS_PAR_COMPAGNIE = """
    SELECT left(indicatif, 3), count(DISTINCT icao24)
    FROM positions
    WHERE horodatage > (SELECT max(horodatage) FROM positions) - INTERVAL '24 hours'
    GROUP BY 1
"""


def resumer(positions: list[dict]) -> dict:
    en_vol = [p for p in positions if not p["au_sol"]]
    altitudes = [p["altitude_m"] for p in en_vol if p["altitude_m"] is not None]
    vitesses = [p["vitesse_ms"] for p in en_vol if p["vitesse_ms"] is not None]
    return {
        "derniere_position": max(p["horodatage"] for p in positions).isoformat(),
        "avions_en_vol": len(en_vol),
        "avions_au_sol": len(positions) - len(en_vol),
        "altitude_moyenne_m": round(sum(altitudes) / len(altitudes)) if altitudes else 0,
        "vitesse_max_ms": max(vitesses, default=0),
    }


def rafraichir(connexion: psycopg.Connection, cache: redis.Redis) -> None:
    """Recalcule tous les indicateurs depuis PostgreSQL et les remplace dans Redis."""
    with connexion.cursor(row_factory=dict_row) as curseur:
        positions = curseur.execute(DERNIERES_POSITIONS).fetchall()
    if not positions:
        return
    classement = dict(connexion.execute(AVIONS_PAR_COMPAGNIE).fetchall())

    # MULTI/EXEC : le tableau de bord ne voit jamais un état à moitié mis à jour.
    with cache.pipeline(transaction=True) as transaction:
        transaction.delete(POSITIONS, CLASSEMENT, RESUME)
        transaction.hset(
            POSITIONS,
            mapping={p["icao24"]: json.dumps(p, default=str) for p in positions},
        )
        transaction.zadd(CLASSEMENT, classement)
        transaction.hset(RESUME, mapping=resumer(positions))
        transaction.execute()
