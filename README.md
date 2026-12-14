# Pipeline OpenSky

Trafic aérien commercial au-dessus du nord de la France : chargement par lots, flux Kafka,
PostgreSQL, Redis et tableau de bord Streamlit.

Projet final du module Bases de données relationnelles et NoSQL, M1 IASI 2026-2027.
Toan Truong et Killian Lamour.

## Lancer le projet

Il faut seulement Docker, avec Docker Compose.

```
cp .env.example .env
docker compose up --build
```

Le tableau de bord est sur <http://localhost:8501>.

Tel quel, le projet démarre en **mode simulation** : aucun compte ni accès à OpenSky n'est
nécessaire. Le producteur rejoue 19 relevés réels, un toutes les 5 secondes, et l'historique
est chargé depuis les fichiers de `data/brut`. Seul le fond de carte a besoin d'Internet.

Pour suivre OpenSky **en direct**, vider la ligne `PRODUCTEUR_OPTIONS=` dans `.env`, puis
relancer `docker compose up`. Aucune clé n'est nécessaire.

Une **clé API** ne sert qu'à télécharger de nouveaux jours d'historique. Chacun utilise la
sienne :

1. créer un compte gratuit sur <https://opensky-network.org> ;
2. créer un client API depuis la page du compte et télécharger `credentials.json` ;
3. recopier dans `.env` la valeur de `clientId` dans `OPENSKY_CLIENT_ID` et celle de
   `clientSecret` dans `OPENSKY_CLIENT_SECRET` ;
4. lancer `docker compose run --rm historique`.

`.env` et `credentials.json` sont ignorés par git : ne jamais écrire une clé ailleurs.

Commandes utiles :

| Action | Commande |
|---|---|
| Relancer l'historique | `docker compose run --rm historique` |
| Suivre le flux | `docker compose logs -f producteur consommateur` |
| Voir les rejets du flux | `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic positions_rejets --from-beginning --timeout-ms 5000` |
| Voir les rejets de l'historique | `docker compose exec postgres psql -U opensky -c "SELECT fichier, ligne, raison FROM rejets LIMIT 10"` |
| Arrêter | `docker compose down` (ajouter `-v` pour effacer les données) |
| Lancer les tests | `docker compose run --rm --no-deps -v ./tests:/app/tests:ro -v ./data:/app/data:ro historique python -m pytest -p no:cacheprovider tests` |

## Cadrage

### L'API

[OpenSky Network](https://openskynetwork.github.io/opensky-api/rest.html) diffuse les signaux
ADS-B émis par les avions et captés par des récepteurs au sol. URL de base :
`https://opensky-network.org/api`.

| | Flux | Historique |
|---|---|---|
| Route | `/states/all` | `/flights/arrival` |
| Contenu | position, altitude et vitesse des avions | vols arrivés à un aéroport |
| Mise à jour | toutes les 5 à 10 secondes | une fois par nuit |
| Notre collecte | toutes les 5 minutes, de Paris à Lille | 30 jours, Lille et Roissy |
| Coût | 1 crédit par relevé (zone de moins de 25 degrés carrés) | 30 crédits par jour et par aéroport (mesuré) |

Limites : 400 crédits par jour sans compte, 4 000 avec un compte gratuit. L'historique exige
un compte. Au-delà du quota, l'API répond 429 et indique le délai à attendre.

Les quatre conditions du sujet :

1. **Gratuite et documentée** : oui.
2. **Collecte périodique** : oui, voir ci-dessus.
3. **Historique interrogeable** : oui, testé jusqu'à 35 jours en arrière.
4. **Aucune donnée personnelle** : l'indicatif d'un avion privé est souvent son
   immatriculation, qui permet de retrouver son propriétaire. Nous ne gardons que les
   indicatifs de compagnie (3 lettres puis un chiffre, comme `AFR1234`). Les autres sont
   écartés dès la collecte, y compris de la couche brute.

### Clés naturelles

- **Position** : `(icao24, horodatage)`. `icao24` est l'identifiant unique du transpondeur de
  l'avion, qui ne peut être qu'à un endroit à un instant donné.
- **Vol** : `(icao24, premier_contact)`. Un avion ne décolle pas deux fois au même instant.

### Tables PostgreSQL

Extrait de [sql/schema.sql](sql/schema.sql), qui contient aussi les index :

```sql
CREATE TABLE positions (
    icao24           CHAR(6)          NOT NULL CHECK (icao24 ~ '^[0-9a-f]{6}$'),
    horodatage       TIMESTAMPTZ      NOT NULL,
    indicatif        VARCHAR(8)       NOT NULL,
    pays             TEXT,
    latitude         DOUBLE PRECISION NOT NULL CHECK (latitude  BETWEEN  -90 AND  90),
    longitude        DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    altitude_m       DOUBLE PRECISION,
    au_sol           BOOLEAN          NOT NULL,
    vitesse_ms       DOUBLE PRECISION CHECK (vitesse_ms >= 0),
    cap_deg          DOUBLE PRECISION CHECK (cap_deg BETWEEN 0 AND 360),
    taux_vertical_ms DOUBLE PRECISION,
    PRIMARY KEY (icao24, horodatage)
);

CREATE TABLE vols (
    icao24          CHAR(6)     NOT NULL CHECK (icao24 ~ '^[0-9a-f]{6}$'),
    premier_contact TIMESTAMPTZ NOT NULL,
    dernier_contact TIMESTAMPTZ NOT NULL,
    indicatif       VARCHAR(8)  NOT NULL,
    depart          CHAR(4),    -- NULL : aéroport de départ non identifié par OpenSky
    arrivee         CHAR(4)     NOT NULL,
    PRIMARY KEY (icao24, premier_contact),
    CHECK (dernier_contact > premier_contact)
);

CREATE TABLE rejets (
    fichier   TEXT        NOT NULL,
    ligne     INTEGER     NOT NULL,
    raison    TEXT        NOT NULL,
    contenu   TEXT        NOT NULL,
    rejete_le TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (fichier, ligne)
);
```

Le flux et l'historique ne décrivent pas la même chose (des positions d'un côté, des vols de
l'autre), d'où deux tables. Elles ont en commun `icao24`.

### Structures Redis

| Clé | Type | Contenu | Pourquoi ce type |
|---|---|---|---|
| `positions:dernieres` | hash | `icao24` → dernière position en JSON | une seule valeur par avion |
| `classement:compagnies` | ensemble trié | compagnie → avions vus en 24 h | le classement est déjà trié |
| `indicateurs` | hash | avions en vol, au sol, altitude moyenne, vitesse maximale | lu en une seule commande |

### Clé Kafka

La clé est `icao24` : Kafka garantit l'ordre dans une partition, et l'ordre qui compte est
celui des positions successives d'un même avion.

## Fonctionnement

```
API /flights/arrival -> data/brut (JSON Lines) -> nettoyage -> PostgreSQL
                                                           \-> table rejets

API /states/all -> producteur -> Kafka -> consommateur -> PostgreSQL -> Redis
(ou simulation)                                       \-> topic positions_rejets

PostgreSQL et Redis -> Streamlit
```

| Fichier | Rôle |
|---|---|
| `pipeline/opensky.py` | appels à l'API : jeton, délai maximal, nouvelles tentatives sur 429 et 5xx |
| `pipeline/historique.py` | chargement par lots |
| `pipeline/producteur.py` | publication dans Kafka, en direct ou en simulation |
| `pipeline/consommateur.py` | écriture dans PostgreSQL et envoi des rejets |
| `pipeline/indicateurs.py` | calcul des indicateurs Redis |
| `pipeline/validation.py` | règles de validation et de nettoyage |
| `pipeline/tableau_de_bord.py` | les deux vues Streamlit |
| `pipeline/config.py` | réglages communs |
| `sql/schema.sql` | tables et index PostgreSQL |
| `data/brut/` | couche brute de l'historique, un fichier par aéroport et par jour |
| `data/simulation/` | relevés rejoués en mode simulation |

### Nettoyage de l'historique

- Les dates, données en secondes Unix, deviennent des `TIMESTAMPTZ` en UTC.
- Les indicatifs sont débarrassés de leurs espaces.
- Un aéroport de départ inconnu, ou sans vrai code OACI (`CN-0284`), devient `NULL`.
- Un vol de plus de 20 heures est rejeté : le plus long vol commercial dure environ 19 heures.

### Doublons et reprises après panne

**Flux.** Le consommateur travaille dans cet ordre : écriture dans PostgreSQL, mise à jour de
Redis, puis validation de l'offset. S'il s'arrête avant la validation, Kafka lui renvoie les
mêmes messages :

- **PostgreSQL** ignore les positions déjà présentes (`ON CONFLICT DO NOTHING`) ;
- **Redis** n'est jamais incrémenté : tout est recalculé depuis PostgreSQL et remplacé en une
  transaction. Le résultat est le même après une relecture ou si Redis a été vidé ;
- **le topic de rejets** peut contenir deux fois le même message. Sa partition et son offset
  d'origine, inclus dans le rejet, permettent de le repérer.

**Historique.** Chaque jour est un fichier, téléchargé une seule fois. Le chargement reprend au
jour du dernier vol présent dans PostgreSQL, et chaque fichier est chargé en entier ou pas du
tout. On s'arrête à l'avant-veille pour ne prendre que des jours complets.

### Tests

Le dossier `tests/` contient 93 tests pytest, lancés avec la commande ci-dessus :

- `test_validation.py` : règles de nettoyage et de rejet des vols et des positions ;
- `test_traitements.py` : conversion des relevés de l'API, faux messages de la simulation,
  calcul des indicateurs Redis ;
- `test_donnees.py` : la couche brute couvre 30 jours par aéroport, ne contient que des vols
  commerciaux et se charge presque entièrement. Les relevés de simulation contiennent deux
  altitudes aberrantes (plus de 25 km), qui partent bien dans le topic de rejets.

### Limites connues

- La couverture dépend des récepteurs : certains avions au sol ou à basse altitude manquent.
- Les aéroports de départ sont estimés par OpenSky. Environ 10 % sont inconnus.
- La simulation garde les horodatages d'origine. Le tableau de bord signale donc des données
  anciennes, ce qui est normal.

## Répartition du travail

**Toan Truong**

- Choix de l'API avec Killian, création du compte OpenSky et vérification de l'accès.
- Tests manuels : message invalide, rechargement de l'historique sans doublon, panne et
  reprise de PostgreSQL, les deux pages du tableau de bord.
- Ajout de noms de compagnies dans le tableau de bord.

**Killian Lamour**

- Choix de l'API avec Toan, création et gestion du dépôt GitHub.
- Tableau de bord : filtre par compagnie dans la vue directe ; moyenne par jour de la
  semaine, section « Qualité des données » (rejets du lot, provenances inconnues) et export
  CSV dans l'historique.
- Tests automatiques du dossier `tests/`.
- Tests manuels : lancement complet avec Docker en mode simulation, vérification des deux
  pages du tableau de bord (filtre, jours de la semaine, qualité des données, export CSV),
  exécution des 93 tests pytest, lecture du topic de rejets, redémarrage du consommateur
  sans doublon dans PostgreSQL.

## Utilisation de l'IA

Claude Code (Anthropic) a écrit la première version du code et de ce README. Il a aussi servi
à comparer les API et à tester le pipeline : pannes, messages invalides, doublons. Une IA a
aussi aidé à écrire les ajouts au tableau de bord et les tests automatiques. Les tests faits
par les membres et leurs modifications sont indiqués dans la répartition du travail.

Toan Truong a relu le code généré.
