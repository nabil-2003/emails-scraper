DO $$
DECLARE status_constraint TEXT;
BEGIN
  SELECT conname INTO status_constraint FROM pg_constraint
  WHERE conrelid = 'discovery_jobs'::regclass AND contype = 'c'
    AND pg_get_constraintdef(oid) LIKE '%status%'
  LIMIT 1;
  IF status_constraint IS NULL THEN
    RAISE EXCEPTION 'discovery_jobs status constraint was not found';
  END IF;
  EXECUTE format('ALTER TABLE discovery_jobs DROP CONSTRAINT %I', status_constraint);
END $$;
ALTER TABLE discovery_jobs ADD CONSTRAINT discovery_jobs_status_check CHECK (
  status IN ('queued', 'running', 'waiting_provider', 'complete',
             'complete_with_anomalies', 'partial', 'failed')
);
ALTER TABLE discovery_jobs ADD COLUMN retry_at TIMESTAMPTZ;
ALTER TABLE discovery_jobs ADD COLUMN provider_key TEXT;
ALTER TABLE discovery_jobs ADD COLUMN provider_code INTEGER;

DROP INDEX discovery_jobs_one_active_country_v2_idx;
CREATE UNIQUE INDEX discovery_jobs_one_active_country_v2_idx
  ON discovery_jobs (country_code)
  WHERE status IN ('queued', 'running', 'waiting_provider');

CREATE TABLE geonames_provider_cooldowns (
  provider_key TEXT PRIMARY KEY,
  retry_at TIMESTAMPTZ NOT NULL,
  provider_code INTEGER,
  reason TEXT NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE administrative_region_pages (
  discovery_job_id UUID NOT NULL REFERENCES discovery_jobs(id) ON DELETE CASCADE,
  partition_key TEXT NOT NULL,
  reported_count BIGINT NOT NULL,
  next_start_row BIGINT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('running', 'complete')),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (discovery_job_id, partition_key)
);

CREATE INDEX administrative_regions_job_level_idx
  ON administrative_regions (discovery_job_id, admin_level);
