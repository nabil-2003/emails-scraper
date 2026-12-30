CREATE TABLE IF NOT EXISTS copilot_scheduler.dependency_backoff (
  service TEXT PRIMARY KEY,
  next_probe_at TIMESTAMPTZ NOT NULL,
  probe_until TIMESTAMPTZ,
  last_error JSONB,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
