"""Client de l'API REST OpenSky : authentification, délai maximal, nouvelles tentatives."""

import logging
import time

import requests

URL_API = "https://opensky-network.org/api"
URL_JETON = (
    "https://auth.opensky-network.org/auth/realms/opensky-network"
    "/protocol/openid-connect/token"
)
DELAI_MAX_S = 30
NB_TENTATIVES = 5
ATTENTE_MAX_S = 600

log = logging.getLogger(__name__)


class ErreurOpenSky(Exception):
    """L'API n'a pas donné de réponse exploitable."""


class AucunResultat(ErreurOpenSky):
    """L'API répond 404 quand aucun vol ne correspond à la demande."""


class ClientOpenSky:
    def __init__(self, client_id: str = "", client_secret: str = ""):
        self._client_id = client_id
        self._client_secret = client_secret
        self._jeton = None
        self._expiration = 0.0

    def get(self, chemin: str, parametres: dict):
        """Renvoie le JSON de la réponse. Réessaie sur 429, 5xx et panne réseau."""
        for tentative in range(1, NB_TENTATIVES + 1):
            attente = 2**tentative
            try:
                reponse = requests.get(
                    URL_API + chemin,
                    params=parametres,
                    headers=self._entetes(),
                    timeout=DELAI_MAX_S,
                )
                reponse.raise_for_status()
                return reponse.json()
            except requests.HTTPError as erreur:
                code = erreur.response.status_code
                if code == 401 and self._client_id:
                    self._jeton = None  # jeton périmé : on en redemande un
                elif code == 429:
                    # Quota épuisé : l'API indique combien de temps attendre.
                    entetes = erreur.response.headers
                    attente = int(entetes.get("X-Rate-Limit-Retry-After-Seconds", attente))
                    if attente > ATTENTE_MAX_S:
                        raise ErreurOpenSky(
                            f"quota épuisé, réessayer dans {attente} s"
                        ) from erreur
                elif code == 404:
                    raise AucunResultat(chemin) from erreur
                elif code < 500:
                    raise ErreurOpenSky(f"{chemin} : HTTP {code}") from erreur
                raison = f"HTTP {code}"
            except requests.RequestException as erreur:
                raison = type(erreur).__name__
            if tentative < NB_TENTATIVES:
                log.warning("%s : %s, nouvel essai dans %d s", chemin, raison, attente)
                time.sleep(attente)
        raise ErreurOpenSky(f"{chemin} : abandon après {NB_TENTATIVES} essais ({raison})")

    def _entetes(self) -> dict:
        if not self._client_id:
            return {}  # accès anonyme
        if self._jeton is None or time.monotonic() >= self._expiration:
            reponse = requests.post(
                URL_JETON,
                data={
                    "grant_type": "client_credentials",
                    "client_id": self._client_id,
                    "client_secret": self._client_secret,
                },
                timeout=DELAI_MAX_S,
            )
            reponse.raise_for_status()
            corps = reponse.json()
            self._jeton = corps["access_token"]
            # Renouvelé une minute avant l'échéance, par sécurité.
            self._expiration = time.monotonic() + corps["expires_in"] - 60
        return {"Authorization": f"Bearer {self._jeton}"}
