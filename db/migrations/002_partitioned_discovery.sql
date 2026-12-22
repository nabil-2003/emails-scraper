ALTER TABLE discovery_jobs RENAME TO discovery_jobs_legacy;

CREATE TABLE countries (
  country_code CHAR(2) PRIMARY KEY,
  country_name TEXT NOT NULL,
  north DOUBLE PRECISION,
  south DOUBLE PRECISION,
  east DOUBLE PRECISION,
  west DOUBLE PRECISION,
  published_job_id UUID,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE discovery_jobs (
  id UUID PRIMARY KEY,
  country_code CHAR(2) NOT NULL REFERENCES countries(country_code),
  status TEXT NOT NULL CHECK (
    status IN ('queued', 'running', 'complete', 'complete_with_anomalies', 'partial', 'failed')
  ),
  phase TEXT NOT NULL DEFAULT 'queued',
  refresh BOOLEAN NOT NULL DEFAULT FALSE,
  cache_status TEXT NOT NULL DEFAULT 'miss',
  provider_reported_total BIGINT,
  retrieved_raw_records BIGINT NOT NULL DEFAULT 0,
  valid_locations BIGINT NOT NULL DEFAULT 0,
  foreign_records BIGINT NOT NULL DEFAULT 0,
  invalid_records BIGINT NOT NULL DEFAULT 0,
  duplicate_records BIGINT NOT NULL DEFAULT 0,
  api_request_count BIGINT NOT NULL DEFAULT 0,
  error TEXT,
  reconciliation JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  started_at TIMESTAMPTZ,
  finished_at TIMESTAMPTZ,
  heartbeat_at TIMESTAMPTZ
);

ALTER TABLE countries
  ADD CONSTRAINT countries_published_job_fk
  FOREIGN KEY (published_job_id) REFERENCES discovery_jobs(id);

CREATE INDEX discovery_jobs_country_created_v2_idx
  ON discovery_jobs (country_code, created_at DESC);
CREATE UNIQUE INDEX discovery_jobs_one_active_country_v2_idx
  ON discovery_jobs (country_code)
  WHERE status IN ('queued', 'running');

CREATE TABLE administrative_regions (
  country_code CHAR(2) NOT NULL REFERENCES countries(country_code),
  discovery_job_id UUID NOT NULL REFERENCES discovery_jobs(id) ON DELETE CASCADE,
  geoname_id BIGINT NOT NULL,
  admin_level SMALLINT NOT NULL,
  admin_code TEXT,
  parent_codes JSONB NOT NULL DEFAULT '{}'::jsonb,
  name TEXT NOT NULL,
  country_name TEXT,
  PRIMARY KEY (discovery_job_id, geoname_id)
);
CREATE INDEX administrative_regions_country_level_idx
  ON administrative_regions (country_code, admin_level, admin_code);

CREATE TABLE discovery_partitions (
  id BIGSERIAL PRIMARY KEY,
  discovery_job_id UUID NOT NULL REFERENCES discovery_jobs(id) ON DELETE CASCADE,
  partition_key TEXT NOT NULL,
  parent_key TEXT,
  partition_type TEXT NOT NULL CHECK (partition_type IN ('administrative', 'spatial')),
  query JSONB NOT NULL,
  status TEXT NOT NULL CHECK (
    status IN ('pending', 'running', 'complete', 'expanded', 'failed', 'unresolved')
  ),
  reported_count BIGINT,
  next_start_row BIGINT NOT NULL DEFAULT 0,
  raw_records BIGINT NOT NULL DEFAULT 0,
  valid_records BIGINT NOT NULL DEFAULT 0,
  foreign_records BIGINT NOT NULL DEFAULT 0,
  invalid_records BIGINT NOT NULL DEFAULT 0,
  duplicate_records BIGINT NOT NULL DEFAULT 0,
  error TEXT,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (discovery_job_id, partition_key)
);
CREATE INDEX discovery_partitions_job_status_idx
  ON discovery_partitions (discovery_job_id, status);

CREATE TABLE populated_places (
  discovery_job_id UUID NOT NULL REFERENCES discovery_jobs(id) ON DELETE CASCADE,
  country_code CHAR(2) NOT NULL REFERENCES countries(country_code),
  geoname_id BIGINT NOT NULL,
  name TEXT NOT NULL,
  toponym_name TEXT,
  country_name TEXT,
  latitude DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
  longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
  population BIGINT,
  feature_class TEXT NOT NULL,
  feature_code TEXT NOT NULL,
  admin_code1 TEXT,
  admin_code2 TEXT,
  admin_code3 TEXT,
  admin_code4 TEXT,
  admin_name1 TEXT,
  provider_record JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (discovery_job_id, geoname_id)
);
CREATE INDEX populated_places_country_job_name_idx
  ON populated_places (country_code, discovery_job_id, name);
CREATE INDEX populated_places_country_job_geo_idx
  ON populated_places (country_code, discovery_job_id, latitude, longitude);

CREATE TABLE discovery_anomalies (
  id BIGSERIAL PRIMARY KEY,
  discovery_job_id UUID NOT NULL REFERENCES discovery_jobs(id) ON DELETE CASCADE,
  partition_key TEXT,
  anomaly_type TEXT NOT NULL,
  geoname_id BIGINT,
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX discovery_anomalies_job_idx
  ON discovery_anomalies (discovery_job_id, anomaly_type);
