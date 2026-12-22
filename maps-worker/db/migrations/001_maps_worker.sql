CREATE SCHEMA IF NOT EXISTS maps_worker;

CREATE TABLE IF NOT EXISTS maps_worker.schema_migrations (
  version TEXT PRIMARY KEY,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS maps_worker.worker_state (
  singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
  status TEXT NOT NULL DEFAULT 'idle'
    CHECK (status IN ('idle', 'running', 'paused', 'blocked', 'interrupted', 'failed')),
  plan_id UUID,
  worker_id TEXT NOT NULL,
  current_execution_id UUID,
  retry_failed_on_start BOOLEAN NOT NULL DEFAULT FALSE,
  last_error JSONB,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS maps_worker.executions (
  execution_id UUID PRIMARY KEY,
  plan_id UUID NOT NULL,
  search_job_id UUID NOT NULL UNIQUE,
  search_query TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'running'
    CHECK (status IN (
      'running', 'paused', 'interrupted', 'waiting_lease', 'complete',
      'partial', 'blocked', 'failed', 'lease_lost'
    )),
  termination_reason TEXT,
  completeness_uncertain BOOLEAN NOT NULL DEFAULT TRUE,
  scroll_iterations BIGINT NOT NULL DEFAULT 0,
  duplicate_listings BIGINT NOT NULL DEFAULT 0,
  businesses_discovered BIGINT NOT NULL DEFAULT 0,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  restart_count INTEGER NOT NULL DEFAULT 0,
  worker_id TEXT NOT NULL,
  lease_seconds INTEGER NOT NULL,
  lease_expires_at TIMESTAMPTZ,
  claimed_job JSONB NOT NULL,
  provider_restriction TEXT,
  error JSONB,
  started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  last_started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  finished_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS maps_worker_executions_plan_status_idx
  ON maps_worker.executions (plan_id, status, updated_at);

CREATE TABLE IF NOT EXISTS maps_worker.businesses (
  business_id UUID PRIMARY KEY,
  execution_id UUID NOT NULL REFERENCES maps_worker.executions(execution_id) ON DELETE CASCADE,
  search_job_id UUID NOT NULL,
  listing_id TEXT NOT NULL,
  place_id TEXT,
  company_name TEXT NOT NULL,
  google_maps_url TEXT NOT NULL,
  website TEXT,
  phone_number TEXT,
  address TEXT,
  business_category TEXT,
  latitude DOUBLE PRECISION CHECK (latitude BETWEEN -90 AND 90),
  longitude DOUBLE PRECISION CHECK (longitude BETWEEN -180 AND 180),
  source_query TEXT NOT NULL,
  extracted_at TIMESTAMPTZ NOT NULL,
  raw_details JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (execution_id, listing_id),
  CHECK ((latitude IS NULL) = (longitude IS NULL))
);

CREATE INDEX IF NOT EXISTS maps_worker_businesses_execution_idx
  ON maps_worker.businesses (execution_id, extracted_at, business_id);
