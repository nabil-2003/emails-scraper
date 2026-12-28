CREATE TABLE IF NOT EXISTS maps_worker.detail_tasks (
  task_id UUID PRIMARY KEY,
  identity_key TEXT NOT NULL UNIQUE,
  place_id TEXT,
  place_id_reliable BOOLEAN NOT NULL DEFAULT FALSE,
  company_name TEXT NOT NULL,
  google_maps_url TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending'
    CHECK (status IN (
      'pending', 'running', 'website_found', 'website_absent',
      'retry_pending', 'blocked', 'failed'
    )),
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  lease_owner TEXT,
  lease_expires_at TIMESTAMPTZ,
  lease_generation BIGINT NOT NULL DEFAULT 0,
  website TEXT,
  phone_number TEXT,
  address TEXT,
  business_category TEXT,
  failure_reason TEXT,
  last_error JSONB,
  result JSONB NOT NULL DEFAULT '{}'::jsonb,
  latency_ms INTEGER,
  navigation_failures INTEGER NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  started_at TIMESTAMPTZ,
  finished_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS maps_worker_detail_tasks_claim_idx
  ON maps_worker.detail_tasks (status, next_attempt_at, created_at);

CREATE INDEX IF NOT EXISTS maps_worker_detail_tasks_lease_idx
  ON maps_worker.detail_tasks (status, lease_expires_at);

CREATE TABLE IF NOT EXISTS maps_worker.detail_task_members (
  task_id UUID NOT NULL REFERENCES maps_worker.detail_tasks(task_id) ON DELETE CASCADE,
  business_id UUID NOT NULL,
  execution_id UUID NOT NULL,
  search_job_id UUID NOT NULL,
  plan_id UUID,
  cache_hit BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (task_id, business_id)
);

CREATE INDEX IF NOT EXISTS maps_worker_detail_members_search_idx
  ON maps_worker.detail_task_members (search_job_id, execution_id, plan_id);
