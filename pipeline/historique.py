"""Chargement par lots : 30 jours d'arrivées, de l'API vers PostgreSQL.

1. télécharger : API -> couche brute (un fichier JSON Lines par aéroport et par jour) ;
2. charger : couche brute -> nettoyage -> PostgreSQL.
"""

import json
import logging
import os
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import psycopg

from pipeline.config import demarrer_service
from pipeline.opensky import AucunResultat, ClientOpenSky, ErreurOpenSky
from pipeline.validation import DonneeInvalide, est_commercial, valider_vol

AEROPORTS = ("LFQQ", "LFPG")  # Lille, Paris-Charles-de-Gaulle
NB_JOURS = 30
COUCHE_BRUTE = Path("data/brut")

INSERTION_VOL = """
    INSERT INTO vols (icao24, premier_contact, dernier_contact, indicatif, depart, arrivee)
    VALUES (%(icao24)s, %(premier_contact)s, %(dernier_contact)s, %(indicatif)s,
            %(depart)s, %(arrivee)s)
    ON CONFLICT (icao24, premier_contact) DO NOTHING
"""
INSERTION_REJET = """
    INSERT INTO rejets (fichier, ligne, raison, contenu) VALUES (%s, %s, %s, %s)
    ON CONFLICT (fichier, ligne) DO NOTHING
"""

log = logging.getLogger(__name__)


def telecharger(client: ClientOpenSky, aeroport: str) -> None:
    """Enregistre les jours manquants dans la couche brute, du plus ancien au plus récent."""
    # OpenSky consolide les vols la nuit : on s'arrête à avant-hier pour n'avoir que
    # des jours complets. Un fichier présent n'a donc jamais besoin d'être retéléchargé.
    dernier_jour = datetime.now(timezone.utc).date() - timedelta(days=2)
    for recul in reversed(range(NB_JOURS)):
        jour = dernier_jour - timedelta(days=recul)
        fichier = COUCHE_BRUTE / aeroport / f"{jour}.jsonl"
        if fichier.exists():
            continue
        debut = int(datetime.combine(jour, time(), timezone.utc).timestamp())
        try:
            vols = client.get(
                "/flights/arrival",
                {"airport": aeroport, "begin": debut, "end": debut + 86_399},
            )
        except AucunResultat:
            vols = []
        commerciaux = [vol for vol in vols if est_commercial(vol["callsign"])]
        fichier.parent.mkdir(parents=True, exist_ok=True)
        # Écriture puis renommage : un arrêt brutal ne laisse pas de fichier incomplet.
        temporaire = fichier.with_suffix(".tmp")
        temporaire.write_text(
            "".join(json.dumps(vol) + "\n" for vol in commerciaux), encoding="utf-8"
        )
        temporaire.replace(fichier)
        log.info("%s %s : %d vols téléchargés", aeroport, jour, len(commerciaux))


def dernier_jour_charge(connexion: psycopg.Connection, aeroport: str) -> date:
    """Jour (UTC) du dernier vol chargé, ou une date très ancienne si la table est vide."""
    dernier = connexion.execute(
        "SELECT max(dernier_contact) FROM vols WHERE arrivee = %s", (aeroport,)
    ).fetchone()[0]
    return dernier.astimezone(timezone.utc).date() if dernier else date.min


def charger(connexion: psycopg.Connection, aeroport: str) -> None:
    """Charge les fichiers bruts à partir du dernier jour déjà présent dans PostgreSQL."""
    reprise = dernier_jour_charge(connexion, aeroport)
    fichiers = [
        fichier
        for fichier in sorted((COUCHE_BRUTE / aeroport).glob("*.jsonl"))
        if date.fromisoformat(fichier.stem) >= reprise
    ]
    nouveaux = doublons = rejets = 0
    for fichier in fichiers:
        # Un fichier est chargé en entier ou pas du tout : la reprise est sûre.
        with connexion.transaction(), fichier.open(encoding="utf-8") as lignes:
            for numero, ligne in enumerate(lignes, start=1):
                try:
                    insere = connexion.execute(INSERTION_VOL, valider_vol(ligne)).rowcount
                except DonneeInvalide as erreur:
                    emplacement = f"{aeroport}/{fichier.name}"
                    connexion.execute(
                        INSERTION_REJET, (emplacement, numero, str(erreur), ligne.strip())
                    )
                    rejets += 1
                else:
                    nouveaux += insere
                    doublons += 1 - insere
    log.info(
        "%s : %d fichiers lus, %d nouveaux vols, %d doublons, %d rejets",
        aeroport, len(fichiers), nouveaux, doublons, rejets,
    )


def main() -> None:
    demarrer_service()
    client_id = os.environ.get("OPENSKY_CLIENT_ID", "")
    client = ClientOpenSky(client_id, os.environ.get("OPENSKY_CLIENT_SECRET", ""))
    if not client_id:
        log.warning("Pas d'identifiants OpenSky : seule la couche brute locale est chargée")
    with psycopg.connect(autocommit=True) as connexion:
        for aeroport in AEROPORTS:
            if client_id:
                try:
                    telecharger(client, aeroport)
                except ErreurOpenSky as erreur:
                    # Les jours déjà reçus sont chargés, la suite le sera au prochain lancement.
                    log.error("%s : téléchargement interrompu : %s", aeroport, erreur)
            charger(connexion, aeroport)


if __name__ == "__main__":
    main()
