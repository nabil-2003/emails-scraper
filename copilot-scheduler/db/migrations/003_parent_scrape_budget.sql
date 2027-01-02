CREATE TABLE IF NOT EXISTS copilot_scheduler.parent_scrape_budgets (
  scheduling_group TEXT PRIMARY KEY,
  budget_ms BIGINT NOT NULL CHECK (budget_ms > 0),
  consumed_ms BIGINT NOT NULL DEFAULT 0 CHECK (consumed_ms >= 0),
  last_confirmed_at TIMESTAMPTZ,
  last_owner_id TEXT,
  exhausted_at TIMESTAMPTZ,
  completion_attempts INTEGER NOT NULL DEFAULT 0,
  completion_retry_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS copilot_scheduler_scrape_budget_due_idx
  ON copilot_scheduler.parent_scrape_budgets (completion_retry_at, scheduling_group)
  WHERE exhausted_at IS NOT NULL;
