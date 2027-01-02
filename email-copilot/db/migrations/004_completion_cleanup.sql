CREATE TABLE IF NOT EXISTS email_copilot.completion_cleanup (
  external_id TEXT PRIMARY KEY REFERENCES email_copilot.external_copilots(external_id),
  phase TEXT NOT NULL DEFAULT 'cache' CHECK (phase IN ('cache', 'pages', 'websites', 'checkpoints', 'done')),
  cache_rows BIGINT NOT NULL DEFAULT 0,
  page_rows BIGINT NOT NULL DEFAULT 0,
  website_rows BIGINT NOT NULL DEFAULT 0,
  checkpoint_rows BIGINT NOT NULL DEFAULT 0,
  started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  finished_at TIMESTAMPTZ
);
