ALTER TABLE email_copilot.delivery_candidates
  DROP CONSTRAINT IF EXISTS delivery_candidates_status_check;

ALTER TABLE email_copilot.delivery_candidates
  ADD CONSTRAINT delivery_candidates_status_check
  CHECK (status IN ('pending', 'batched', 'acknowledged', 'held_partial', 'failed'));

ALTER TABLE email_copilot.delivery_batches
  DROP CONSTRAINT IF EXISTS delivery_batches_status_check;

ALTER TABLE email_copilot.delivery_batches
  ADD CONSTRAINT delivery_batches_status_check
  CHECK (status IN ('pending', 'acknowledged', 'partial', 'retry', 'failed'));
