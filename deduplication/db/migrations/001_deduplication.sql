CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE IF NOT EXISTS deduplication.jobs (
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

CREATE INDEX IF NOT EXISTS deduplication_jobs_status_idx
  ON deduplication.jobs (status, created_at);

CREATE TABLE IF NOT EXISTS deduplication.businesses (
  business_id UUID PRIMARY KEY,
  status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'merged')),
  merged_into UUID REFERENCES deduplication.businesses(business_id),
  canonical_name TEXT NOT NULL,
  normalized_name TEXT NOT NULL,
  place_id_primary TEXT,
  place_id_reliable BOOLEAN NOT NULL DEFAULT FALSE,
  country_code TEXT,
  city TEXT,
  normalized_city TEXT,
  address TEXT,
  normalized_address TEXT,
  latitude DOUBLE PRECISION,
  longitude DOUBLE PRECISION,
  coordinate_reliability TEXT NOT NULL DEFAULT 'missing'
    CHECK (coordinate_reliability IN ('reliable', 'unreliable', 'missing')),
  phone_primary TEXT,
  website_url_primary TEXT,
  website_host_primary TEXT,
  website_domain_primary TEXT,
  category TEXT,
  first_observed_at TIMESTAMPTZ,
  last_observed_at TIMESTAMPTZ,
  observation_count INTEGER NOT NULL DEFAULT 0,
  source_execution_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
  source_plan_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
  source_coverage_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
  search_keywords JSONB NOT NULL DEFAULT '[]'::jsonb,
  alternate_names JSONB NOT NULL DEFAULT '[]'::jsonb,
  conflicts JSONB NOT NULL DEFAULT '[]'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CHECK (status <> 'merged' OR merged_into IS NOT NULL),
  CHECK (merged_into IS NULL OR merged_into <> business_id)
);

CREATE INDEX IF NOT EXISTS deduplication_businesses_country_city_idx
  ON deduplication.businesses (country_code, normalized_city, status);
CREATE INDEX IF NOT EXISTS deduplication_businesses_name_trgm_idx
  ON deduplication.businesses USING gin (normalized_name gin_trgm_ops);
CREATE INDEX IF NOT EXISTS deduplication_businesses_geo_idx
  ON deduplication.businesses (country_code, latitude, longitude);
CREATE INDEX IF NOT EXISTS deduplication_businesses_phone_idx
  ON deduplication.businesses (phone_primary);
CREATE INDEX IF NOT EXISTS deduplication_businesses_website_url_idx
  ON deduplication.businesses (website_url_primary);
CREATE INDEX IF NOT EXISTS deduplication_businesses_website_host_idx
  ON deduplication.businesses (website_host_primary);

CREATE TABLE IF NOT EXISTS deduplication.source_observations (
  observation_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  source_system TEXT NOT NULL DEFAULT 'm04',
  source_business_id UUID NOT NULL,
  source_execution_id UUID NOT NULL,
  source_search_job_id UUID,
  source_plan_id UUID,
  coverage_id UUID,
  listing_id TEXT,
  place_id_raw TEXT,
  place_id_normalized TEXT,
  place_id_reliable BOOLEAN NOT NULL DEFAULT FALSE,
  company_name_raw TEXT,
  company_name_normalized TEXT,
  phone_raw TEXT,
  phone_normalized TEXT,
  website_raw TEXT,
  website_url_normalized TEXT,
  website_host TEXT,
  website_registered_domain TEXT,
  address_raw TEXT,
  address_normalized TEXT,
  latitude_raw DOUBLE PRECISION,
  longitude_raw DOUBLE PRECISION,
  latitude_normalized DOUBLE PRECISION,
  longitude_normalized DOUBLE PRECISION,
  coordinate_reliability TEXT NOT NULL DEFAULT 'missing'
    CHECK (coordinate_reliability IN ('reliable', 'unreliable', 'missing')),
  country_code TEXT,
  city TEXT,
  city_normalized TEXT,
  category_raw TEXT,
  search_query TEXT,
  source_keyword TEXT,
  source_keywords JSONB NOT NULL DEFAULT '[]'::jsonb,
  extracted_at TIMESTAMPTZ,
  raw_details JSONB NOT NULL DEFAULT '{}'::jsonb,
  raw_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  business_id UUID REFERENCES deduplication.businesses(business_id),
  ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  ingested_job_id UUID REFERENCES deduplication.jobs(job_id),
  UNIQUE (source_system, source_business_id)
);

CREATE INDEX IF NOT EXISTS deduplication_observations_business_idx
  ON deduplication.source_observations (business_id);
CREATE INDEX IF NOT EXISTS deduplication_observations_place_idx
  ON deduplication.source_observations (place_id_normalized);
CREATE INDEX IF NOT EXISTS deduplication_observations_phone_idx
  ON deduplication.source_observations (phone_normalized);
CREATE INDEX IF NOT EXISTS deduplication_observations_website_idx
  ON deduplication.source_observations (website_url_normalized);
CREATE INDEX IF NOT EXISTS deduplication_observations_execution_idx
  ON deduplication.source_observations (source_execution_id);
CREATE INDEX IF NOT EXISTS deduplication_observations_plan_idx
  ON deduplication.source_observations (source_plan_id);
CREATE INDEX IF NOT EXISTS deduplication_observations_coverage_idx
  ON deduplication.source_observations (coverage_id);

CREATE TABLE IF NOT EXISTS deduplication.business_identifiers (
  identifier_id BIGSERIAL PRIMARY KEY,
  business_id UUID NOT NULL REFERENCES deduplication.businesses(business_id) ON DELETE CASCADE,
  identifier_type TEXT NOT NULL CHECK (identifier_type IN (
    'place_id', 'phone', 'website_url', 'website_host', 'website_domain', 'address', 'name'
  )),
  normalized_value TEXT NOT NULL,
  original_value TEXT,
  reliability TEXT NOT NULL DEFAULT 'verified' CHECK (reliability IN ('verified', 'unverified')),
  source_observation_id UUID REFERENCES deduplication.source_observations(observation_id),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  UNIQUE (business_id, identifier_type, normalized_value)
);

CREATE UNIQUE INDEX IF NOT EXISTS deduplication_identifiers_place_unique
  ON deduplication.business_identifiers (normalized_value)
  WHERE identifier_type = 'place_id' AND reliability = 'verified';
CREATE INDEX IF NOT EXISTS deduplication_identifiers_lookup_idx
  ON deduplication.business_identifiers (identifier_type, normalized_value);

CREATE TABLE IF NOT EXISTS deduplication.websites (
  website_id UUID PRIMARY KEY,
  normalized_url TEXT NOT NULL UNIQUE,
  hostname TEXT NOT NULL,
  registered_domain TEXT,
  scheme TEXT,
  path TEXT,
  query TEXT,
  is_social BOOLEAN NOT NULL DEFAULT FALSE,
  extraction_status TEXT NOT NULL DEFAULT 'pending'
    CHECK (extraction_status IN ('pending', 'claimed', 'extracted', 'failed')),
  first_observed_at TIMESTAMPTZ,
  last_observed_at TIMESTAMPTZ,
  observation_count INTEGER NOT NULL DEFAULT 0,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS deduplication_websites_domain_idx
  ON deduplication.websites (registered_domain);
CREATE INDEX IF NOT EXISTS deduplication_websites_host_idx
  ON deduplication.websites (hostname);

CREATE TABLE IF NOT EXISTS deduplication.business_websites (
  business_id UUID NOT NULL REFERENCES deduplication.businesses(business_id) ON DELETE CASCADE,
  website_id UUID NOT NULL REFERENCES deduplication.websites(website_id) ON DELETE CASCADE,
  raw_url TEXT,
  normalized_url TEXT NOT NULL,
  is_primary BOOLEAN NOT NULL DEFAULT FALSE,
  first_source_observation_id UUID REFERENCES deduplication.source_observations(observation_id),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (business_id, website_id)
);

CREATE INDEX IF NOT EXISTS deduplication_business_websites_website_idx
  ON deduplication.business_websites (website_id);

CREATE TABLE IF NOT EXISTS deduplication.match_candidates (
  candidate_id UUID PRIMARY KEY,
  job_id UUID REFERENCES deduplication.jobs(job_id),
  business_a_id UUID NOT NULL REFERENCES deduplication.businesses(business_id),
  business_b_id UUID NOT NULL REFERENCES deduplication.businesses(business_id),
  outcome TEXT NOT NULL CHECK (outcome IN ('automatic_merge', 'ambiguous', 'distinct')),
  score DOUBLE PRECISION NOT NULL,
  evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
  reason TEXT NOT NULL,
  algorithm_version TEXT NOT NULL,
  decision_id UUID,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  CHECK (business_a_id < business_b_id),
  UNIQUE (business_a_id, business_b_id, algorithm_version)
);

CREATE INDEX IF NOT EXISTS deduplication_candidates_a_idx
  ON deduplication.match_candidates (business_a_id, created_at DESC);
CREATE INDEX IF NOT EXISTS deduplication_candidates_b_idx
  ON deduplication.match_candidates (business_b_id, created_at DESC);
CREATE INDEX IF NOT EXISTS deduplication_candidates_job_idx
  ON deduplication.match_candidates (job_id);

CREATE TABLE IF NOT EXISTS deduplication.merge_decisions (
  decision_id UUID PRIMARY KEY,
  job_id UUID REFERENCES deduplication.jobs(job_id),
  action TEXT NOT NULL CHECK (action IN ('merge', 'revert')),
  status TEXT NOT NULL CHECK (status IN ('active', 'reverted', 'completed')),
  target_business_id UUID NOT NULL REFERENCES deduplication.businesses(business_id),
  merged_business_id UUID NOT NULL REFERENCES deduplication.businesses(business_id),
  score DOUBLE PRECISION,
  evidence JSONB NOT NULL DEFAULT '{}'::jsonb,
  reason TEXT NOT NULL,
  algorithm_version TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  reverted_at TIMESTAMPTZ,
  reverted_by_decision_id UUID REFERENCES deduplication.merge_decisions(decision_id),
  CHECK (target_business_id <> merged_business_id)
);

CREATE INDEX IF NOT EXISTS deduplication_decisions_target_idx
  ON deduplication.merge_decisions (target_business_id, created_at DESC);
CREATE INDEX IF NOT EXISTS deduplication_decisions_merged_idx
  ON deduplication.merge_decisions (merged_business_id, created_at DESC);
CREATE INDEX IF NOT EXISTS deduplication_decisions_job_idx
  ON deduplication.merge_decisions (job_id);

CREATE TABLE IF NOT EXISTS deduplication.anomalies (
  anomaly_id BIGSERIAL PRIMARY KEY,
  job_id UUID REFERENCES deduplication.jobs(job_id),
  observation_id UUID REFERENCES deduplication.source_observations(observation_id),
  business_id UUID REFERENCES deduplication.businesses(business_id),
  code TEXT NOT NULL,
  details JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS deduplication_anomalies_job_idx
  ON deduplication.anomalies (job_id, anomaly_id);
CREATE INDEX IF NOT EXISTS deduplication_anomalies_code_idx
  ON deduplication.anomalies (code);

CREATE TABLE IF NOT EXISTS deduplication.job_checkpoints (
  job_id UUID NOT NULL REFERENCES deduplication.jobs(job_id) ON DELETE CASCADE,
  checkpoint_key TEXT NOT NULL,
  cursor JSONB NOT NULL DEFAULT '{}'::jsonb,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (job_id, checkpoint_key)
);
