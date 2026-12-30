ALTER TABLE email_copilot.external_copilots
  ADD COLUMN IF NOT EXISTS quota_exhausted_at TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS quota_limit INTEGER,
  ADD COLUMN IF NOT EXISTS quota_imported INTEGER,
  ADD COLUMN IF NOT EXISTS quota_remaining INTEGER;

ALTER TABLE email_copilot.delivery_batches
  ADD COLUMN IF NOT EXISTS quota_rejected INTEGER;
