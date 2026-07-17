-- Esquema neutral del colector (Neon Postgres).
-- Nombres genéricos a propósito: no revelan el tema del estudio.

CREATE TABLE IF NOT EXISTS entities (
    id        serial PRIMARY KEY,
    ext_ref   text UNIQUE,          -- identificador externo opaco (se siembra en privado)
    label     text NOT NULL,        -- término de consulta
    cohort    text                  -- agrupador neutral
);

CREATE TABLE IF NOT EXISTS interest_series (
    id            serial PRIMARY KEY,
    entity_id     int REFERENCES entities(id) ON DELETE CASCADE,
    geo           text NOT NULL DEFAULT 'GLOBAL',
    window_start  date NOT NULL,
    window_end    date NOT NULL,
    pre_mean      numeric,
    during_mean   numeric,
    lift          numeric,
    peak          int,
    peak_date     date,
    series        jsonb,            -- serie diaria completa
    captured_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (entity_id, geo, window_start, window_end)
);

-- Índice para localizar entidades pendientes rápido.
CREATE INDEX IF NOT EXISTS idx_interest_entity_geo
    ON interest_series (entity_id, geo, window_start, window_end);
