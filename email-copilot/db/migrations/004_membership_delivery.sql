CREATE TABLE IF NOT EXISTS email_copilot.processed_membership_events (
  event_id UUID PRIMARY KEY,
  copilot_id TEXT NOT NULL,
  business_id UUID NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS email_copilot_processed_membership_copilot_idx
  ON email_copilot.processed_membership_events (copilot_id, processed_at);

ALTER TABLE email_copilot.delivery_candidates
  DROP CONSTRAINT IF EXISTS delivery_candidates_status_check;
ALTER TABLE email_copilot.delivery_candidates
  ADD CONSTRAINT delivery_candidates_status_check
  CHECK (status IN ('pending', 'batched', 'acknowledged', 'held_partial',
                   'invalidated', 'quota_skipped', 'failed'));
ALTER TABLE email_copilot.delivery_batches
  DROP CONSTRAINT IF EXISTS delivery_batches_status_check;
ALTER TABLE email_copilot.delivery_batches
  ADD CONSTRAINT delivery_batches_status_check
  CHECK (status IN ('pending', 'acknowledged', 'partial', 'retry', 'failed', 'cancelled'));

CREATE INDEX IF NOT EXISTS email_copilot_candidates_child_business_idx
  ON email_copilot.delivery_candidates (child_id, business_id)
  WHERE status <> 'acknowledged';
CREATE INDEX IF NOT EXISTS email_copilot_candidates_parent_business_idx
  ON email_copilot.delivery_candidates (external_id, business_id);
CREATE INDEX IF NOT EXISTS email_copilot_children_m08_idx
  ON email_copilot.child_copilots (m08_copilot_id)
  WHERE m08_copilot_id IS NOT NULL;
