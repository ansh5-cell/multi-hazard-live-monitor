-- Phase 8: star schema for analytics.
--
--                 dim_date
--                    |
--   dim_region -- fact_hazard_events -- dim_hazard_type
--
-- The fact table has one row per hazard event (its latest version). The
-- dimension tables describe where, what, and when, and are what you filter
-- and group by. Every dimension row has a small number "surrogate key".

-- WHEN: one row per calendar day (UTC), 2000 to 2035
CREATE TABLE IF NOT EXISTS dim_date (
    date_key     INTEGER PRIMARY KEY,   -- 20261221 for 2026-12-21: readable and sortable
    full_date    DATE NOT NULL UNIQUE,
    year         SMALLINT NOT NULL,
    quarter      SMALLINT NOT NULL,
    month        SMALLINT NOT NULL,
    month_name   TEXT NOT NULL,
    day_of_month SMALLINT NOT NULL,
    day_of_week  SMALLINT NOT NULL,     -- 1 = Monday ... 7 = Sunday (ISO)
    day_name     TEXT NOT NULL,
    is_weekend   BOOLEAN NOT NULL
);

INSERT INTO dim_date
SELECT
    to_char(day, 'YYYYMMDD')::INTEGER,
    day::DATE,
    extract(year FROM day),
    extract(quarter FROM day),
    extract(month FROM day),
    trim(to_char(day, 'Month')),
    extract(day FROM day),
    extract(isodow FROM day),
    trim(to_char(day, 'Day')),
    extract(isodow FROM day) IN (6, 7)
FROM generate_series('2000-01-01'::DATE, '2035-12-31'::DATE, interval '1 day') AS day
ON CONFLICT (date_key) DO NOTHING;

-- WHERE: the 56 Census states and territories plus our special regions
CREATE TABLE IF NOT EXISTS dim_region (
    region_key    SERIAL PRIMARY KEY,
    region_code   TEXT NOT NULL UNIQUE,  -- what hazard_events.region holds: CA, Marine, ...
    region_name   TEXT NOT NULL,
    region_type   TEXT NOT NULL,         -- state, district, territory, marine, outside, unknown
    census_region TEXT NOT NULL          -- Northeast, Midwest, South, West (Census Bureau groups)
);

INSERT INTO dim_region (region_code, region_name, region_type, census_region) VALUES
    ('AL', 'Alabama', 'state', 'South'),
    ('AK', 'Alaska', 'state', 'West'),
    ('AZ', 'Arizona', 'state', 'West'),
    ('AR', 'Arkansas', 'state', 'South'),
    ('CA', 'California', 'state', 'West'),
    ('CO', 'Colorado', 'state', 'West'),
    ('CT', 'Connecticut', 'state', 'Northeast'),
    ('DE', 'Delaware', 'state', 'South'),
    ('DC', 'District of Columbia', 'district', 'South'),
    ('FL', 'Florida', 'state', 'South'),
    ('GA', 'Georgia', 'state', 'South'),
    ('HI', 'Hawaii', 'state', 'West'),
    ('ID', 'Idaho', 'state', 'West'),
    ('IL', 'Illinois', 'state', 'Midwest'),
    ('IN', 'Indiana', 'state', 'Midwest'),
    ('IA', 'Iowa', 'state', 'Midwest'),
    ('KS', 'Kansas', 'state', 'Midwest'),
    ('KY', 'Kentucky', 'state', 'South'),
    ('LA', 'Louisiana', 'state', 'South'),
    ('ME', 'Maine', 'state', 'Northeast'),
    ('MD', 'Maryland', 'state', 'South'),
    ('MA', 'Massachusetts', 'state', 'Northeast'),
    ('MI', 'Michigan', 'state', 'Midwest'),
    ('MN', 'Minnesota', 'state', 'Midwest'),
    ('MS', 'Mississippi', 'state', 'South'),
    ('MO', 'Missouri', 'state', 'Midwest'),
    ('MT', 'Montana', 'state', 'West'),
    ('NE', 'Nebraska', 'state', 'Midwest'),
    ('NV', 'Nevada', 'state', 'West'),
    ('NH', 'New Hampshire', 'state', 'Northeast'),
    ('NJ', 'New Jersey', 'state', 'Northeast'),
    ('NM', 'New Mexico', 'state', 'West'),
    ('NY', 'New York', 'state', 'Northeast'),
    ('NC', 'North Carolina', 'state', 'South'),
    ('ND', 'North Dakota', 'state', 'Midwest'),
    ('OH', 'Ohio', 'state', 'Midwest'),
    ('OK', 'Oklahoma', 'state', 'South'),
    ('OR', 'Oregon', 'state', 'West'),
    ('PA', 'Pennsylvania', 'state', 'Northeast'),
    ('RI', 'Rhode Island', 'state', 'Northeast'),
    ('SC', 'South Carolina', 'state', 'South'),
    ('SD', 'South Dakota', 'state', 'Midwest'),
    ('TN', 'Tennessee', 'state', 'South'),
    ('TX', 'Texas', 'state', 'South'),
    ('UT', 'Utah', 'state', 'West'),
    ('VT', 'Vermont', 'state', 'Northeast'),
    ('VA', 'Virginia', 'state', 'South'),
    ('WA', 'Washington', 'state', 'West'),
    ('WV', 'West Virginia', 'state', 'South'),
    ('WI', 'Wisconsin', 'state', 'Midwest'),
    ('WY', 'Wyoming', 'state', 'West'),
    ('AS', 'American Samoa', 'territory', 'Territories'),
    ('GU', 'Guam', 'territory', 'Territories'),
    ('MP', 'Northern Mariana Islands', 'territory', 'Territories'),
    ('PR', 'Puerto Rico', 'territory', 'Territories'),
    ('VI', 'U.S. Virgin Islands', 'territory', 'Territories'),
    ('Marine', 'Marine (coastal and offshore waters)', 'marine', 'Marine'),
    ('Outside US', 'Outside the United States', 'outside', 'Outside US'),
    ('Unknown', 'Region not known', 'unknown', 'Unknown')
ON CONFLICT (region_code) DO NOTHING;

-- WHAT: the three hazard types and where they come from
CREATE TABLE IF NOT EXISTS dim_hazard_type (
    hazard_type_key SERIAL PRIMARY KEY,
    hazard_type     TEXT NOT NULL UNIQUE,
    source          TEXT NOT NULL,
    source_name     TEXT NOT NULL,
    description     TEXT NOT NULL
);

INSERT INTO dim_hazard_type (hazard_type, source, source_name, description) VALUES
    ('earthquake', 'usgs', 'U.S. Geological Survey', 'Earthquakes worldwide from the past-day feed'),
    ('weather_alert', 'nws', 'National Weather Service', 'Active US weather watches, warnings, and advisories'),
    ('wildfire', 'firms', 'NASA FIRMS (VIIRS NOAA-21)', 'Satellite fire detections over North America')
ON CONFLICT (hazard_type) DO NOTHING;

-- The facts: one row per event, pointing at one row in each dimension
CREATE TABLE IF NOT EXISTS fact_hazard_events (
    event_id         TEXT PRIMARY KEY,   -- same id as hazard_events, so updates overwrite
    date_key         INTEGER  NOT NULL REFERENCES dim_date (date_key),
    region_key       INTEGER  NOT NULL REFERENCES dim_region (region_key),
    hazard_type_key  INTEGER  NOT NULL REFERENCES dim_hazard_type (hazard_type_key),
    -- "Degenerate dimension": a describing value too small for its own table
    -- (the NWS alert name, like "Wind Advisory"; empty for other sources)
    alert_name       TEXT,
    event_time       TIMESTAMPTZ NOT NULL,
    event_hour_utc   SMALLINT NOT NULL,
    latitude         DOUBLE PRECISION NOT NULL,
    longitude        DOUBLE PRECISION NOT NULL,
    -- Measures: the numbers you add up, average, or count
    severity         SMALLINT NOT NULL,
    magnitude        NUMERIC,            -- earthquakes only
    fire_power_mw    NUMERIC,            -- wildfires only (FRP, megawatts)
    duration_hours   NUMERIC,            -- weather alerts only (issued until it ends)
    revision_count   INTEGER NOT NULL,
    is_cancelled     BOOLEAN NOT NULL,
    in_cluster       BOOLEAN NOT NULL,
    loaded_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS fact_hazard_events_date_idx ON fact_hazard_events (date_key);
CREATE INDEX IF NOT EXISTS fact_hazard_events_region_idx ON fact_hazard_events (region_key);
CREATE INDEX IF NOT EXISTS hazard_events_last_written_idx ON hazard_events (last_written_at);
CREATE INDEX IF NOT EXISTS cluster_members_added_idx ON cluster_members (added_at);

-- Remembers how far the loader got (its "high-water mark")
CREATE TABLE IF NOT EXISTS star_load_state (
    loader_name   TEXT PRIMARY KEY,
    loaded_up_to  TIMESTAMPTZ NOT NULL
);
