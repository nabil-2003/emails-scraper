CREATE SCHEMA IF NOT EXISTS search_planner;

CREATE TABLE IF NOT EXISTS search_planner.schema_migrations (
  version TEXT PRIMARY KEY,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE search_planner.search_plans (
  plan_id UUID PRIMARY KEY,
  request_hash TEXT NOT NULL UNIQUE,
  country_code CHAR(2) NOT NULL,
  country_input TEXT NOT NULL,
  country_name TEXT,
  keywords JSONB NOT NULL,
  city_input TEXT,
  city_key TEXT,
  status TEXT NOT NULL CHECK (
    status IN ('queued', 'processing', 'paused', 'needs_resolution', 'complete', 'failed')
  ),
  phase TEXT NOT NULL DEFAULT 'queued',
  pause_requested BOOLEAN NOT NULL DEFAULT FALSE,
  geographic_job_id UUID,
  geographic_reconciliation JSONB,
  geographic_city_result JSONB,
  geographic_location_total BIGINT,
  imported_location_count BIGINT NOT NULL DEFAULT 0,
  duplicate_location_count BIGINT NOT NULL DEFAULT 0,
  generation_cursor BIGINT NOT NULL DEFAULT 0,
  generated_job_count BIGINT NOT NULL DEFAULT 0,
  duplicate_job_count BIGINT NOT NULL DEFAULT 0,
  anomaly_count BIGINT NOT NULL DEFAULT 0,
  last_error JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  finished_at TIMESTAMPTZ
);

CREATE INDEX search_plans_status_updated_idx
  ON search_planner.search_plans (status, updated_at);

CREATE TABLE search_planner.planning_checkpoints (
  plan_id UUID NOT NULL REFERENCES search_planner.search_plans(plan_id) ON DELETE CASCADE,
  checkpoint_key TEXT NOT NULL,
  cursor_value BIGINT NOT NULL DEFAULT 0,
  state JSONB NOT NULL DEFAULT '{}'::jsonb,
  status TEXT NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending', 'running', 'complete')),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (plan_id, checkpoint_key)
);

CREATE TABLE search_planner.plan_locations (
  plan_id UUID NOT NULL REFERENCES search_planner.search_plans(plan_id) ON DELETE CASCADE,
  location_kind TEXT NOT NULL
    CHECK (location_kind IN ('country_place', 'city', 'neighborhood')),
  geoname_id BIGINT NOT NULL,
  name TEXT NOT NULL,
  region_name TEXT,
  region_code TEXT,
  country_code CHAR(2) NOT NULL,
  country_name TEXT,
  latitude DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
  longitude DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
  bounding_box JSONB,
  population BIGINT,
  feature_code TEXT,
  provider_record JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (plan_id, location_kind, geoname_id)
);

CREATE INDEX plan_locations_population_order_idx
  ON search_planner.plan_locations
    (plan_id, population DESC NULLS LAST, name, region_name, geoname_id);

CREATE TABLE search_planner.search_jobs (
  job_id UUID PRIMARY KEY,
  plan_id UUID NOT NULL REFERENCES search_planner.search_plans(plan_id) ON DELETE CASCADE,
  dedupe_key TEXT NOT NULL,
  keyword_order INTEGER NOT NULL,
  keyword TEXT NOT NULL,
  search_query TEXT NOT NULL,
  country_code CHAR(2) NOT NULL,
  city_name TEXT,
  region_name TEXT,
  region_code TEXT,
  geoname_id BIGINT,
  latitude DOUBLE PRECISION CHECK (latitude BETWEEN -90 AND 90),
  longitude DOUBLE PRECISION CHECK (longitude BETWEEN -180 AND 180),
  bounding_box JSONB,
  population BIGINT,
  priority BIGINT,
  parent_job_id UUID REFERENCES search_planner.search_jobs(job_id),
  search_scope TEXT NOT NULL CHECK (
    search_scope IN ('populated_place', 'whole_city', 'neighborhood', 'geographic_subdivision')
  ),
  status TEXT NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending', 'running', 'succeeded', 'failed')),
  attempt_count INTEGER NOT NULL DEFAULT 0,
  lease_owner TEXT,
  lease_expires_at TIMESTAMPTZ,
  result JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (plan_id, dedupe_key)
);

CREATE INDEX search_jobs_claim_idx
  ON search_planner.search_jobs (plan_id, status, lease_expires_at);
CREATE INDEX search_jobs_priority_idx
  ON search_planner.search_jobs
    (plan_id, priority DESC NULLS LAST, city_name, region_name, geoname_id, keyword_order);

CREATE TABLE search_planner.plan_anomalies (
  plan_id UUID NOT NULL REFERENCES search_planner.search_plans(plan_id) ON DELETE CASCADE,
  source_offset BIGINT NOT NULL,
  anomaly_type TEXT NOT NULL,
  partition_key TEXT,
  geoname_id BIGINT,
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  provider_created_at TIMESTAMPTZ,
  imported_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (plan_id, source_offset)
);

CREATE INDEX plan_anomalies_type_idx
  ON search_planner.plan_anomalies (plan_id, anomaly_type);
