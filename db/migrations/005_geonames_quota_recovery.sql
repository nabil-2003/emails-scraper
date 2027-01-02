ALTER TABLE discovery_jobs
  DROP CONSTRAINT IF EXISTS discovery_jobs_status_check,
  DROP CONSTRAINT IF EXISTS discovery_jobs_status_check1;

ALTER TABLE discovery_jobs
  ADD CONSTRAINT discovery_jobs_status_check
  CHECK (status IN (
    'queued', 'running', 'waiting_quota', 'complete',
    'complete_with_anomalies', 'partial', 'failed'
  ));

ALTER TABLE discovery_jobs
  ADD COLUMN quota_account_key CHAR(64),
  ADD COLUMN quota_reason TEXT,
  ADD COLUMN quota_period TEXT,
  ADD COLUMN quota_provider_code INTEGER,
  ADD COLUMN quota_retry_at TIMESTAMPTZ,
  ADD COLUMN quota_wait_started_at TIMESTAMPTZ;

ALTER TABLE discovery_jobs
  ADD CONSTRAINT discovery_jobs_quota_wait_check
  CHECK (
    (status = 'waiting_quota' AND quota_account_key IS NOT NULL AND quota_retry_at IS NOT NULL)
    OR status <> 'waiting_quota'
  );

DROP INDEX discovery_jobs_one_active_country_v2_idx;
CREATE UNIQUE INDEX discovery_jobs_one_active_country_v2_idx
  ON discovery_jobs (country_code)
  WHERE status IN ('queued', 'running', 'waiting_quota');

CREATE TABLE geonames_account_cooldowns (
  account_key CHAR(64) PRIMARY KEY,
  retry_at TIMESTAMPTZ NOT NULL,
  quota_reason TEXT NOT NULL,
  quota_period TEXT NOT NULL,
  provider_code INTEGER,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX geonames_account_cooldowns_retry_idx
  ON geonames_account_cooldowns (retry_at);

ALTER TABLE administrative_regions
  ADD COLUMN pagination_key TEXT NOT NULL DEFAULT '',
  ADD COLUMN page_start_row BIGINT NOT NULL DEFAULT 0,
  ADD COLUMN page_item_index INTEGER NOT NULL DEFAULT 0;

CREATE INDEX administrative_regions_job_cursor_idx
  ON administrative_regions (discovery_job_id, pagination_key, page_start_row, page_item_index);

CREATE TABLE discovery_admin_cursors (
  discovery_job_id UUID NOT NULL REFERENCES discovery_jobs(id) ON DELETE CASCADE,
  cursor_key TEXT NOT NULL,
  query JSONB NOT NULL,
  reported_count BIGINT,
  next_start_row BIGINT NOT NULL DEFAULT 0,
  complete BOOLEAN NOT NULL DEFAULT FALSE,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (discovery_job_id, cursor_key)
);

CREATE TABLE city_discovery_jobs (
  id UUID PRIMARY KEY,
  country_key TEXT NOT NULL,
  city_key TEXT NOT NULL,
  country_code CHAR(2),
  city_query TEXT NOT NULL,
  status TEXT NOT NULL CHECK (
    status IN ('queued', 'running', 'waiting_quota', 'complete', 'failed')
  ),
  phase TEXT NOT NULL DEFAULT 'candidates',
  candidate_total BIGINT,
  candidate_next_start BIGINT NOT NULL DEFAULT 0,
  candidate_complete BOOLEAN NOT NULL DEFAULT FALSE,
  child_total BIGINT,
  child_next_start BIGINT NOT NULL DEFAULT 0,
  child_complete BOOLEAN NOT NULL DEFAULT FALSE,
  provider_request_count INTEGER NOT NULL DEFAULT 0,
  resolved_city JSONB,
  result JSONB,
  quota_account_key CHAR(64),
  quota_reason TEXT,
  quota_period TEXT,
  quota_provider_code INTEGER,
  quota_retry_at TIMESTAMPTZ,
  quota_wait_started_at TIMESTAMPTZ,
  error TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  finished_at TIMESTAMPTZ,
  CHECK (
    (status = 'waiting_quota' AND quota_account_key IS NOT NULL AND quota_retry_at IS NOT NULL)
    OR status <> 'waiting_quota'
  )
);

CREATE UNIQUE INDEX city_discovery_jobs_one_active_idx
  ON city_discovery_jobs (country_key, city_key)
  WHERE status IN ('queued', 'running', 'waiting_quota');

CREATE INDEX city_discovery_jobs_quota_retry_idx
  ON city_discovery_jobs (quota_retry_at)
  WHERE status = 'waiting_quota';

CREATE TABLE city_discovery_pages (
  city_job_id UUID NOT NULL REFERENCES city_discovery_jobs(id) ON DELETE CASCADE,
  phase TEXT NOT NULL CHECK (phase IN ('candidates', 'children')),
  start_row BIGINT NOT NULL,
  reported_total BIGINT NOT NULL,
  records JSONB NOT NULL,
  PRIMARY KEY (city_job_id, phase, start_row)
);
