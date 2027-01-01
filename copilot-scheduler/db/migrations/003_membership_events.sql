CREATE TABLE IF NOT EXISTS copilot_scheduler.membership_sync_state (
  name TEXT PRIMARY KEY,
  cursor_copilot_id TEXT,
  cursor_business_id UUID,
  completed_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
ALTER TABLE copilot_scheduler.copilot_business_members
  ADD COLUMN IF NOT EXISTS membership_origin TEXT NOT NULL DEFAULT 'direct'
  CHECK (membership_origin IN ('direct', 'merge'));
CREATE TABLE IF NOT EXISTS copilot_scheduler.membership_merge_links (
  copilot_id TEXT NOT NULL REFERENCES copilot_scheduler.copilots(copilot_id) ON DELETE CASCADE,
  source_business_id UUID NOT NULL,
  target_business_id UUID NOT NULL,
  PRIMARY KEY (copilot_id, source_business_id)
);
CREATE INDEX IF NOT EXISTS copilot_scheduler_merge_links_target_idx
  ON copilot_scheduler.membership_merge_links (copilot_id, target_business_id);
INSERT INTO copilot_scheduler.membership_sync_state (name)
VALUES ('initial') ON CONFLICT DO NOTHING;
INSERT INTO copilot_scheduler.membership_sync_state (name, completed_at)
VALUES ('audit', NOW()) ON CONFLICT DO NOTHING;
