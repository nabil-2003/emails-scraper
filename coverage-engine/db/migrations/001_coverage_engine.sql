CREATE SCHEMA IF NOT EXISTS coverage_engine;
CREATE TABLE IF NOT EXISTS coverage_engine.schema_migrations (
  version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS coverage_engine.sessions (
  coverage_id UUID PRIMARY KEY, request_hash TEXT NOT NULL UNIQUE,
  country TEXT NOT NULL, city TEXT NOT NULL, keywords JSONB NOT NULL,
  city_data JSONB, status TEXT NOT NULL DEFAULT 'running',
  convergence_reason TEXT, error JSONB, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(), finished_at TIMESTAMPTZ);
CREATE TABLE IF NOT EXISTS coverage_engine.zones (
  zone_id UUID PRIMARY KEY, coverage_id UUID NOT NULL REFERENCES coverage_engine.sessions,
  parent_zone_id UUID REFERENCES coverage_engine.zones,
  keyword TEXT NOT NULL, kind TEXT NOT NULL, label TEXT NOT NULL,
  search_query TEXT NOT NULL,
  bounds JSONB, center JSONB NOT NULL, zoom INTEGER NOT NULL,
  priority DOUBLE PRECISION NOT NULL DEFAULT 0, depth INTEGER NOT NULL DEFAULT 0,
  low_yield_streak INTEGER NOT NULL DEFAULT 0, fingerprint TEXT NOT NULL,
  plan_id UUID, job_id UUID, execution_id UUID,
  status TEXT NOT NULL DEFAULT 'queued', reused BOOLEAN NOT NULL DEFAULT FALSE,
  metrics JSONB, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(coverage_id,fingerprint));
CREATE INDEX IF NOT EXISTS coverage_zone_queue ON coverage_engine.zones
  (coverage_id,status,priority DESC,created_at);
CREATE TABLE IF NOT EXISTS coverage_engine.identities (
  coverage_id UUID NOT NULL REFERENCES coverage_engine.sessions,
  listing_id TEXT NOT NULL, website TEXT, latitude DOUBLE PRECISION,
  longitude DOUBLE PRECISION, first_zone_id UUID REFERENCES coverage_engine.zones,
  PRIMARY KEY(coverage_id,listing_id));
CREATE TABLE IF NOT EXISTS coverage_engine.websites (
  coverage_id UUID NOT NULL REFERENCES coverage_engine.sessions,
  website TEXT NOT NULL, first_zone_id UUID REFERENCES coverage_engine.zones,
  PRIMARY KEY(coverage_id,website));
CREATE TABLE IF NOT EXISTS coverage_engine.anomalies (
  anomaly_id BIGSERIAL PRIMARY KEY, coverage_id UUID NOT NULL REFERENCES coverage_engine.sessions,
  zone_id UUID REFERENCES coverage_engine.zones, code TEXT NOT NULL,
  details JSONB NOT NULL DEFAULT '{}'::jsonb, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
