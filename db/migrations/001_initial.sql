CREATE TABLE IF NOT EXISTS country_cache (
  country_code CHAR(2) PRIMARY KEY,
  status TEXT NOT NULL CHECK (status IN ('discovering', 'partial', 'complete')),
  expected_count BIGINT,
  next_start_row BIGINT NOT NULL DEFAULT 0,
  last_error TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  completed_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS discovery_jobs (
  id UUID PRIMARY KEY,
  country_code CHAR(2) NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'complete', 'partial', 'failed')),
  refresh BOOLEAN NOT NULL DEFAULT FALSE,
  from_cache BOOLEAN NOT NULL DEFAULT FALSE,
  provider_requests INTEGER NOT NULL DEFAULT 0,
  duplicate_count BIGINT NOT NULL DEFAULT 0,
  places_count BIGINT NOT NULL DEFAULT 0,
  error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  started_at TIMESTAMPTZ,
  finished_at TIMESTAMPTZ,
  heartbeat_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS discovery_jobs_country_created_idx
  ON discovery_jobs (country_code, created_at DESC);

CREATE UNIQUE INDEX IF NOT EXISTS discovery_jobs_one_active_country_idx
  ON discovery_jobs (country_code)
  WHERE status IN ('queued', 'running');

CREATE TABLE IF NOT EXISTS places (
  country_code CHAR(2) NOT NULL REFERENCES country_cache (country_code),
  geoname_id BIGINT NOT NULL,
  name TEXT NOT NULL,
  region TEXT,
  latitude DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
  longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
  population BIGINT NOT NULL DEFAULT 0 CHECK (population >= 0),
  feature_code TEXT NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (country_code, geoname_id)
);

CREATE INDEX IF NOT EXISTS places_country_name_idx
  ON places (country_code, name);
