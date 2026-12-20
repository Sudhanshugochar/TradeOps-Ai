CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE commodities (
    commodity_id     TEXT PRIMARY KEY,
    commodity_name   TEXT NOT NULL UNIQUE,
    category         TEXT NOT NULL,
    measurement_unit TEXT NOT NULL
);

CREATE TABLE ports (
    port_id    TEXT PRIMARY KEY,
    port_name  TEXT NOT NULL,
    country    TEXT NOT NULL,
    latitude   NUMERIC(9,6) NOT NULL CHECK (latitude  BETWEEN -90  AND 90),
    longitude  NUMERIC(9,6) NOT NULL CHECK (longitude BETWEEN -180 AND 180)
);

CREATE TABLE suppliers (
    supplier_id           TEXT PRIMARY KEY,
    supplier_name         TEXT NOT NULL,
    country               TEXT NOT NULL,
    performance_score     NUMERIC(5,2) CHECK (performance_score BETWEEN 0 AND 100),
    total_shipments       INT DEFAULT 0,
    on_time_delivery_rate NUMERIC(5,2)
);

CREATE TABLE commodity_prices (
    price_id              BIGSERIAL PRIMARY KEY,
    commodity_id          TEXT NOT NULL REFERENCES commodities,
    price                 NUMERIC(18,4) NOT NULL,
    currency              TEXT NOT NULL,
    observation_timestamp TIMESTAMPTZ NOT NULL,
    source                TEXT NOT NULL,
    batch_id              TEXT,
    UNIQUE (commodity_id, observation_timestamp, source)
);
CREATE INDEX idx_prices_commodity_time
    ON commodity_prices (commodity_id, observation_timestamp DESC);

CREATE TABLE shipments (
    shipment_id           TEXT PRIMARY KEY,
    commodity_id          TEXT NOT NULL REFERENCES commodities,
    supplier_id           TEXT NOT NULL REFERENCES suppliers,
    vessel_id             TEXT,
    origin_port_id        TEXT NOT NULL REFERENCES ports,
    destination_port_id   TEXT NOT NULL REFERENCES ports,
    quantity              NUMERIC(18,2),
    cargo_value           NUMERIC(18,2),
    departure_date        TIMESTAMPTZ,
    expected_arrival_date TIMESTAMPTZ,
    actual_arrival_date   TIMESTAMPTZ,
    status                TEXT NOT NULL CHECK (status IN
        ('Scheduled','Loading','Departed','In Transit','At Port','Delayed','Delivered','Cancelled')),
    CHECK (expected_arrival_date IS NULL OR departure_date IS NULL OR expected_arrival_date > departure_date),
    CHECK (actual_arrival_date   IS NULL OR departure_date IS NULL OR actual_arrival_date   >= departure_date)
);
CREATE INDEX idx_shipments_status ON shipments (status);

CREATE TABLE shipment_events (
    event_id        BIGSERIAL PRIMARY KEY,
    shipment_id     TEXT NOT NULL REFERENCES shipments ON DELETE CASCADE,
    event_type      TEXT NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    latitude        NUMERIC(9,6),
    longitude       NUMERIC(9,6),
    description     TEXT
);

CREATE TABLE weather_observations (
    weather_id            BIGSERIAL PRIMARY KEY,
    port_id               TEXT NOT NULL REFERENCES ports,
    wind_speed            NUMERIC(6,2),
    rainfall              NUMERIC(6,2),
    wave_height           NUMERIC(5,2),
    weather_condition     TEXT,
    observation_timestamp TIMESTAMPTZ NOT NULL,
    UNIQUE (port_id, observation_timestamp)
);

CREATE TABLE risk_assessments (
    risk_id               BIGSERIAL PRIMARY KEY,
    shipment_id           TEXT NOT NULL REFERENCES shipments,
    weather_risk          NUMERIC(5,2) CHECK (weather_risk  BETWEEN 0 AND 100),
    delay_risk            NUMERIC(5,2) CHECK (delay_risk    BETWEEN 0 AND 100),
    port_risk             NUMERIC(5,2) CHECK (port_risk     BETWEEN 0 AND 100),
    market_risk           NUMERIC(5,2) CHECK (market_risk   BETWEEN 0 AND 100),
    supplier_risk         NUMERIC(5,2) CHECK (supplier_risk BETWEEN 0 AND 100),
    overall_risk_score    NUMERIC(5,2) CHECK (overall_risk_score BETWEEN 0 AND 100),
    risk_level            TEXT CHECK (risk_level IN ('Low','Medium','High')),
    calculation_timestamp TIMESTAMPTZ DEFAULT now(),
    risk_model_version    TEXT
);

CREATE TABLE documents (
    document_id      BIGSERIAL PRIMARY KEY,
    document_name    TEXT NOT NULL,
    document_type    TEXT,
    s3_path          TEXT,
    upload_timestamp TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE document_embeddings (
    embedding_id     BIGSERIAL PRIMARY KEY,
    document_id      BIGINT REFERENCES documents ON DELETE CASCADE,
    page_number      INT,
    chunk_text       TEXT NOT NULL,
    embedding_vector VECTOR(384),
    metadata         JSONB
);

CREATE TABLE sync_watermarks (
    table_name     TEXT PRIMARY KEY,
    last_synced_at TIMESTAMPTZ,
    last_batch_id  TEXT
);
