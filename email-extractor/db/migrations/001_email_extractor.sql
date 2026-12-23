CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS email_extractor.jobs (
  job_id UUID PRIMARY KEY,
  idempotency_key TEXT UNIQUE,
  mode TEXT NOT NULL CHECK (mode IN ('incremental', 'backfill')),
  filters JSONB NOT NULL DEFAULT '{}'::jsonb,
  batch_size INTEGER NOT NULL CHECK (batch_size BETWEEN 1 AND 10000),
  status TEXT NOT NULL DEFAULT 'queued'
    CHECK (status IN ('queued', 'running', 'paused', 'completed', 'failed')),
  checkpoint JSONB NOT NULL DEFAULT '{}'::jsonb,
  metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
  error JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  started_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  finished_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS email_extractor_jobs_status_idx
  ON email_extractor.jobs (status, created_at);

CREATE TABLE IF NOT EXISTS email_extractor.website_tasks (
  task_id UUID PRIMARY KEY,
  job_id UUID NOT NULL REFERENCES email_extractor.jobs(job_id) ON DELETE CASCADE,
  website_id UUID NOT NULL,
  normalized_url TEXT NOT NULL,
  hostname TEXT NOT NULL,
  registered_domain TEXT,
  is_social BOOLEAN NOT NULL DEFAULT FALSE,
  businesses JSONB NOT NULL DEFAULT '[]'::jsonb,
  status TEXT NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending', 'running', 'completed', 'failed', 'deferred', 'skipped')),
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  lease_owner TEXT,
  lease_expires_at TIMESTAMPTZ,
  termination_reason TEXT,
  failure_reason TEXT,
  last_error TEXT,
  pages_discovered INTEGER NOT NULL DEFAULT 0,
  pages_completed INTEGER NOT NULL DEFAULT 0,
  pages_failed INTEGER NOT NULL DEFAULT 0,
  emails_found INTEGER NOT NULL DEFAULT 0,
  checkpoint JSONB NOT NULL DEFAULT '{}'::jsonb,
  metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
  started_at TIMESTAMPTZ,
  finished_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (job_id, website_id)
);

CREATE INDEX IF NOT EXISTS email_extractor_website_tasks_claim_idx
  ON email_extractor.website_tasks (job_id, status, next_attempt_at);
CREATE INDEX IF NOT EXISTS email_extractor_website_tasks_website_idx
  ON email_extractor.website_tasks (website_id, created_at DESC);
CREATE INDEX IF NOT EXISTS email_extractor_website_tasks_lease_idx
  ON email_extractor.website_tasks (status, lease_expires_at);

CREATE TABLE IF NOT EXISTS email_extractor.page_tasks (
  page_task_id UUID PRIMARY KEY,
  job_id UUID NOT NULL REFERENCES email_extractor.jobs(job_id) ON DELETE CASCADE,
  website_task_id UUID NOT NULL REFERENCES email_extractor.website_tasks(task_id) ON DELETE CASCADE,
  website_id UUID NOT NULL,
  url TEXT NOT NULL,
  normalized_url TEXT NOT NULL,
  parent_url TEXT,
  depth INTEGER NOT NULL DEFAULT 0,
  priority INTEGER NOT NULL DEFAULT 0,
  page_kind TEXT NOT NULL DEFAULT 'other',
  discovery_reason TEXT,
  anchor_text TEXT,
  status TEXT NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending', 'running', 'completed', 'failed', 'skipped', 'deferred')),
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  lease_owner TEXT,
  lease_expires_at TIMESTAMPTZ,
  http_status INTEGER,
  content_type TEXT,
  final_url TEXT,
  redirect_chain JSONB NOT NULL DEFAULT '[]'::jsonb,
  fetch_method TEXT CHECK (fetch_method IN ('http', 'browser', 'cache', 'none')),
  cache_hit BOOLEAN NOT NULL DEFAULT FALSE,
  is_js_rendered BOOLEAN NOT NULL DEFAULT FALSE,
  response_bytes INTEGER,
  elapsed_ms INTEGER,
  failure_reason TEXT,
  error_message TEXT,
  extracted_count INTEGER NOT NULL DEFAULT 0,
  discovered_count INTEGER NOT NULL DEFAULT 0,
  metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
  discovered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  fetched_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (job_id, website_id, normalized_url)
);

CREATE INDEX IF NOT EXISTS email_extractor_page_tasks_claim_idx
  ON email_extractor.page_tasks (website_task_id, status, next_attempt_at, priority DESC);
CREATE INDEX IF NOT EXISTS email_extractor_page_tasks_job_idx
  ON email_extractor.page_tasks (job_id, status);
CREATE INDEX IF NOT EXISTS email_extractor_page_tasks_website_idx
  ON email_extractor.page_tasks (website_id, created_at DESC);
CREATE INDEX IF NOT EXISTS email_extractor_page_tasks_lease_idx
  ON email_extractor.page_tasks (status, lease_expires_at);

CREATE TABLE IF NOT EXISTS email_extractor.crawl_cache (
  cache_key TEXT PRIMARY KEY,
  normalized_url TEXT NOT NULL UNIQUE,
  availability TEXT NOT NULL
    CHECK (availability IN ('available', 'unavailable', 'restricted', 'blocked')),
  http_status INTEGER,
  final_url TEXT,
  redirect_chain JSONB NOT NULL DEFAULT '[]'::jsonb,
  content_type TEXT,
  fetch_method TEXT,
  html TEXT,
  html_bytes INTEGER,
  content_hash TEXT,
  extraction JSONB NOT NULL DEFAULT '{}'::jsonb,
  failure_reason TEXT,
  error_message TEXT,
  transient_failure BOOLEAN NOT NULL DEFAULT FALSE,
  consecutive_failures INTEGER NOT NULL DEFAULT 0,
  last_success_at TIMESTAMPTZ,
  last_checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  expires_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS email_extractor_crawl_cache_fresh_idx
  ON email_extractor.crawl_cache (availability, expires_at);

CREATE TABLE IF NOT EXISTS email_extractor.dns_cache (
  hostname TEXT NOT NULL,
  record_type TEXT NOT NULL CHECK (record_type IN ('addr', 'mx')),
  records JSONB NOT NULL DEFAULT '[]'::jsonb,
  status TEXT NOT NULL CHECK (status IN ('ok', 'nxdomain', 'nodata', 'tempfail', 'error')),
  reason TEXT,
  expires_at TIMESTAMPTZ NOT NULL,
  transient BOOLEAN NOT NULL DEFAULT FALSE,
  last_checked_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  last_success_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (hostname, record_type)
);

CREATE INDEX IF NOT EXISTS email_extractor_dns_cache_expiry_idx
  ON email_extractor.dns_cache (expires_at);

CREATE TABLE IF NOT EXISTS email_extractor.emails (
  email_id UUID PRIMARY KEY,
  normalized_email TEXT NOT NULL UNIQUE,
  original_value TEXT,
  local_part TEXT NOT NULL,
  domain TEXT NOT NULL,
  registered_domain TEXT,
  is_external_provider BOOLEAN NOT NULL DEFAULT FALSE,
  role TEXT NOT NULL DEFAULT 'personal',
  validation_status TEXT NOT NULL DEFAULT 'pending'
    CHECK (validation_status IN (
      'pending', 'syntax_valid', 'domain_valid', 'invalid_syntax', 'invalid_domain',
      'no_mail_route', 'null_mx', 'temporary_failure'
    )),
  validation_reason TEXT,
  syntax_valid BOOLEAN NOT NULL DEFAULT TRUE,
  dns_status TEXT,
  mx_status TEXT,
  mail_route TEXT,
  mx_records JSONB NOT NULL DEFAULT '[]'::jsonb,
  validated_at TIMESTAMPTZ,
  next_validation_at TIMESTAMPTZ,
  quality_score DOUBLE PRECISION NOT NULL DEFAULT 0,
  first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS emails_status_idx
  ON email_extractor.emails (validation_status);
CREATE INDEX IF NOT EXISTS emails_domain_idx
  ON email_extractor.emails (domain);
CREATE INDEX IF NOT EXISTS emails_quality_idx
  ON email_extractor.emails (quality_score DESC);
CREATE INDEX IF NOT EXISTS emails_normalized_trgm_idx
  ON email_extractor.emails USING gin (normalized_email gin_trgm_ops);

CREATE TABLE IF NOT EXISTS email_extractor.email_validations (
  validation_id BIGSERIAL PRIMARY KEY,
  email_id UUID NOT NULL REFERENCES email_extractor.emails(email_id) ON DELETE CASCADE,
  job_id UUID REFERENCES email_extractor.jobs(job_id) ON DELETE SET NULL,
  attempt INTEGER NOT NULL DEFAULT 1,
  status TEXT NOT NULL,
  reason TEXT,
  syntax_valid BOOLEAN NOT NULL,
  domain TEXT,
  dns_status TEXT,
  mx_status TEXT,
  mail_route TEXT,
  mx_records JSONB NOT NULL DEFAULT '[]'::jsonb,
  a_records JSONB NOT NULL DEFAULT '[]'::jsonb,
  temporary BOOLEAN NOT NULL DEFAULT FALSE,
  cache_hit BOOLEAN NOT NULL DEFAULT FALSE,
  duration_ms INTEGER,
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS email_validations_email_idx
  ON email_extractor.email_validations (email_id, created_at DESC);
CREATE INDEX IF NOT EXISTS email_validations_job_idx
  ON email_extractor.email_validations (job_id, created_at DESC);

CREATE TABLE IF NOT EXISTS email_extractor.email_observations (
  observation_id UUID PRIMARY KEY,
  email_id UUID NOT NULL REFERENCES email_extractor.emails(email_id) ON DELETE CASCADE,
  job_id UUID REFERENCES email_extractor.jobs(job_id) ON DELETE SET NULL,
  website_id UUID NOT NULL,
  website_task_id UUID REFERENCES email_extractor.website_tasks(task_id) ON DELETE SET NULL,
  page_task_id UUID REFERENCES email_extractor.page_tasks(page_task_id) ON DELETE SET NULL,
  source_url TEXT NOT NULL,
  page_final_url TEXT,
  page_kind TEXT,
  original_value TEXT NOT NULL,
  extraction_method TEXT NOT NULL CHECK (extraction_method IN (
    'mailto', 'json_ld', 'structured_data', 'visible_text', 'text_representation', 'rendered_dom'
  )),
  fetch_method TEXT,
  context JSONB NOT NULL DEFAULT '{}'::jsonb,
  discovered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (job_id, website_id, source_url, email_id, extraction_method)
);

CREATE INDEX IF NOT EXISTS email_observations_email_idx
  ON email_extractor.email_observations (email_id, discovered_at DESC);
CREATE INDEX IF NOT EXISTS email_observations_website_idx
  ON email_extractor.email_observations (website_id, discovered_at DESC);
CREATE INDEX IF NOT EXISTS email_observations_job_idx
  ON email_extractor.email_observations (job_id, email_id);
CREATE INDEX IF NOT EXISTS email_observations_url_idx
  ON email_extractor.email_observations (source_url);

CREATE TABLE IF NOT EXISTS email_extractor.website_emails (
  website_id UUID NOT NULL,
  email_id UUID NOT NULL REFERENCES email_extractor.emails(email_id) ON DELETE CASCADE,
  best_source_url TEXT,
  best_page_kind TEXT,
  best_extraction_method TEXT,
  quality_score DOUBLE PRECISION NOT NULL DEFAULT 0,
  observation_count INTEGER NOT NULL DEFAULT 0,
  last_job_id UUID REFERENCES email_extractor.jobs(job_id) ON DELETE SET NULL,
  first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (website_id, email_id)
);

CREATE INDEX IF NOT EXISTS website_emails_email_idx
  ON email_extractor.website_emails (email_id);

CREATE TABLE IF NOT EXISTS email_extractor.business_emails (
  business_id UUID NOT NULL,
  email_id UUID NOT NULL REFERENCES email_extractor.emails(email_id) ON DELETE CASCADE,
  website_id UUID,
  status TEXT NOT NULL CHECK (status IN ('confirmed', 'likely', 'uncertain', 'rejected')),
  association_score DOUBLE PRECISION NOT NULL DEFAULT 0,
  quality_score DOUBLE PRECISION NOT NULL DEFAULT 0,
  evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
  best_source_url TEXT,
  best_page_kind TEXT,
  best_extraction_method TEXT,
  observation_count INTEGER NOT NULL DEFAULT 0,
  last_job_id UUID REFERENCES email_extractor.jobs(job_id) ON DELETE SET NULL,
  first_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (business_id, email_id)
);

CREATE INDEX IF NOT EXISTS business_emails_email_idx
  ON email_extractor.business_emails (email_id);
CREATE INDEX IF NOT EXISTS business_emails_status_idx
  ON email_extractor.business_emails (status, quality_score DESC);
CREATE INDEX IF NOT EXISTS business_emails_website_idx
  ON email_extractor.business_emails (website_id);

CREATE TABLE IF NOT EXISTS email_extractor.anomalies (
  anomaly_id BIGSERIAL PRIMARY KEY,
  job_id UUID REFERENCES email_extractor.jobs(job_id) ON DELETE SET NULL,
  website_id UUID,
  website_task_id UUID REFERENCES email_extractor.website_tasks(task_id) ON DELETE SET NULL,
  page_task_id UUID REFERENCES email_extractor.page_tasks(page_task_id) ON DELETE SET NULL,
  email_id UUID REFERENCES email_extractor.emails(email_id) ON DELETE SET NULL,
  code TEXT NOT NULL,
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS email_extractor_anomalies_job_idx
  ON email_extractor.anomalies (job_id, anomaly_id);
CREATE INDEX IF NOT EXISTS email_extractor_anomalies_website_idx
  ON email_extractor.anomalies (website_id, anomaly_id);
CREATE INDEX IF NOT EXISTS email_extractor_anomalies_code_idx
  ON email_extractor.anomalies (code);

CREATE TABLE IF NOT EXISTS email_extractor.job_checkpoints (
  job_id UUID NOT NULL REFERENCES email_extractor.jobs(job_id) ON DELETE CASCADE,
  checkpoint_key TEXT NOT NULL,
  cursor JSONB NOT NULL DEFAULT '{}'::jsonb,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (job_id, checkpoint_key)
);
