-- Séance 3 · connecté en INTEGRATION (oracle-free-integration), F5.
-- Une observation météo par lieu et par instant, typée, dédupliquée. Alimentée depuis staging.meteo_raw.
CREATE TABLE meteo (
    id              NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    latitude        NUMBER(8,4)    NOT NULL,
    longitude       NUMBER(8,4)    NOT NULL,
    observed_at     TIMESTAMP WITH TIME ZONE NOT NULL,   -- l'instant de la mesure, en UTC
    temperature_c   NUMBER(5,1)    NOT NULL,
    wind_kmh        NUMBER(5,1)    NOT NULL,
    staging_id      NUMBER         NOT NULL,             -- la ligne de staging d'où vient cette version
    ingested_at     TIMESTAMP WITH TIME ZONE NOT NULL,   -- quand staging l'a reçue
    transformed_at  TIMESTAMP WITH TIME ZONE DEFAULT SYSTIMESTAMP NOT NULL,
    CONSTRAINT uq_meteo_obs UNIQUE (latitude, longitude, observed_at)   -- la clé métier
);
