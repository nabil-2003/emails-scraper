CREATE TABLE IF NOT EXISTS deduplication.business_outbox (
  event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  event_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
  schema_version SMALLINT NOT NULL DEFAULT 1 CHECK (schema_version = 1),
  business_id UUID NOT NULL,
  merged_into UUID,
  change_kind TEXT NOT NULL,
  occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  attempts INTEGER NOT NULL DEFAULT 0,
  claim_token UUID,
  lease_expires_at TIMESTAMPTZ,
  published_at TIMESTAMPTZ,
  last_error TEXT
);
CREATE INDEX IF NOT EXISTS deduplication_business_outbox_pending_idx
  ON deduplication.business_outbox (next_attempt_at, event_sequence)
  WHERE published_at IS NULL;

CREATE OR REPLACE FUNCTION deduplication.record_business_change()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'INSERT' OR
     ROW(NEW.status, NEW.merged_into, NEW.canonical_name, NEW.website_url_primary,
         NEW.country_code, NEW.city)
       IS DISTINCT FROM
     ROW(OLD.status, OLD.merged_into, OLD.canonical_name, OLD.website_url_primary,
         OLD.country_code, OLD.city) THEN
    INSERT INTO deduplication.business_outbox
      (business_id, merged_into, change_kind)
    VALUES (NEW.business_id, NEW.merged_into,
      CASE WHEN TG_OP = 'INSERT' THEN 'created'
           WHEN NEW.status = 'merged' THEN 'merged' ELSE 'updated' END);
  END IF;
  RETURN NEW;
END;
$$;
DROP TRIGGER IF EXISTS deduplication_business_changed ON deduplication.businesses;
CREATE TRIGGER deduplication_business_changed
  AFTER INSERT OR UPDATE ON deduplication.businesses
  FOR EACH ROW EXECUTE FUNCTION deduplication.record_business_change();
