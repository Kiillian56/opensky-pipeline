-- Exécuté par PostgreSQL au premier démarrage (volume vide).

-- Une ligne = la position d'un avion à un instant donné (flux Kafka).
-- Clé naturelle : un avion ne peut avoir qu'une position par horodatage.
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

-- La clé primaire commence par icao24 : cet index sert aux requêtes par période.
CREATE INDEX positions_horodatage_idx ON positions (horodatage);

-- Une ligne = un vol terminé (historique chargé par lots).
-- Clé naturelle : un avion ne peut pas décoller deux fois au même instant.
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

-- Sert à trouver le dernier vol chargé par aéroport et aux requêtes par période.
CREATE INDEX vols_arrivee_idx ON vols (arrivee, dernier_contact);

-- Lignes de l'historique refusées au nettoyage.
-- Clé naturelle : l'emplacement dans la couche brute, donc pas de doublon si on relance.
CREATE TABLE rejets (
    fichier   TEXT        NOT NULL,
    ligne     INTEGER     NOT NULL,
    raison    TEXT        NOT NULL,
    contenu   TEXT        NOT NULL,
    rejete_le TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (fichier, ligne)
);
