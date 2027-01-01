CREATE TABLE IF NOT EXISTS email_extractor.lead_outbox (
  event_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  event_sequence BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
  schema_version SMALLINT NOT NULL DEFAULT 1 CHECK (schema_version = 1),
  event_type TEXT NOT NULL DEFAULT 'm07.lead.changed',
  business_id UUID NOT NULL,
  email_id UUID NOT NULL,
  website_id UUID,
  job_id UUID,
  change_kind TEXT NOT NULL CHECK (change_kind IN ('created', 'updated', 'removed')),
  eligible BOOLEAN NOT NULL,
  occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  attempts INTEGER NOT NULL DEFAULT 0,
  claim_token UUID,
  lease_expires_at TIMESTAMPTZ,
  published_at TIMESTAMPTZ,
  last_error TEXT
);

CREATE INDEX IF NOT EXISTS email_extractor_lead_outbox_pending_idx
  ON email_extractor.lead_outbox (next_attempt_at, event_sequence)
  WHERE published_at IS NULL;

CREATE OR REPLACE FUNCTION email_extractor.record_lead_change(
  p_business_id UUID, p_email_id UUID, p_website_id UUID, p_job_id UUID,
  p_change_kind TEXT, p_eligible BOOLEAN
) RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
  -- M07 publishes only for active M06 businesses. M06 owns business status
  -- changes and must supply its own event when that status changes.
  IF EXISTS (SELECT 1 FROM deduplication.businesses
             WHERE business_id = p_business_id AND status = 'active') THEN
    INSERT INTO email_extractor.lead_outbox
      (business_id, email_id, website_id, job_id, change_kind, eligible)
    VALUES (p_business_id, p_email_id, p_website_id, p_job_id, p_change_kind, p_eligible);
  END IF;
END;
$$;

CREATE OR REPLACE FUNCTION email_extractor.business_email_lead_event()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
  email_row email_extractor.emails%ROWTYPE;
  was_eligible BOOLEAN;
  is_eligible BOOLEAN;
  material BOOLEAN;
  business_id UUID;
  v_email_id UUID;
  website_id UUID;
  job_id UUID;
BEGIN
  IF TG_OP = 'INSERT' THEN
    IF NEW.status NOT IN ('confirmed', 'likely') THEN RETURN NEW; END IF;
    business_id := NEW.business_id; v_email_id := NEW.email_id;
    website_id := NEW.website_id; job_id := NEW.last_job_id;
  ELSIF TG_OP = 'DELETE' THEN
    IF OLD.status NOT IN ('confirmed', 'likely') THEN RETURN OLD; END IF;
    business_id := OLD.business_id; v_email_id := OLD.email_id;
    website_id := OLD.website_id; job_id := OLD.last_job_id;
  ELSE
    IF OLD.status NOT IN ('confirmed', 'likely')
      AND NEW.status NOT IN ('confirmed', 'likely') THEN RETURN NEW; END IF;
    business_id := NEW.business_id; v_email_id := NEW.email_id;
    website_id := NEW.website_id; job_id := NEW.last_job_id;
  END IF;
  -- Serialize association insertion with validation updates. Otherwise both
  -- triggers can observe the other transaction's old state and emit no event.
  SELECT * INTO email_row FROM email_extractor.emails
  WHERE emails.email_id = v_email_id FOR SHARE;
  IF NOT FOUND THEN
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
  END IF;
  was_eligible := FALSE;
  is_eligible := FALSE;
  IF TG_OP <> 'INSERT' THEN
    was_eligible := OLD.status IN ('confirmed', 'likely')
      AND email_row.validation_status = 'domain_valid'
      AND email_row.role NOT IN ('no_reply', 'technical');
  END IF;
  IF TG_OP <> 'DELETE' THEN
    is_eligible := NEW.status IN ('confirmed', 'likely')
      AND email_row.validation_status = 'domain_valid'
      AND email_row.role NOT IN ('no_reply', 'technical');
  END IF;
  IF NOT was_eligible AND NOT is_eligible THEN
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
  END IF;
  IF TG_OP = 'UPDATE' THEN
    material := ROW(NEW.status, NEW.website_id, NEW.association_score,
      NEW.quality_score, NEW.evidence, NEW.best_source_url, NEW.best_page_kind,
      NEW.best_extraction_method)
      IS DISTINCT FROM ROW(OLD.status, OLD.website_id, OLD.association_score,
      OLD.quality_score, OLD.evidence, OLD.best_source_url, OLD.best_page_kind,
      OLD.best_extraction_method);
    IF NOT material THEN RETURN NEW; END IF;
  END IF;
  PERFORM email_extractor.record_lead_change(
    business_id, v_email_id, website_id, job_id,
    CASE WHEN NOT was_eligible THEN 'created'
         WHEN NOT is_eligible THEN 'removed' ELSE 'updated' END,
    is_eligible
  );
  IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
  RETURN NEW;
END;
$$;

CREATE OR REPLACE TRIGGER email_extractor_business_email_lead_event
AFTER INSERT OR UPDATE OR DELETE ON email_extractor.business_emails
FOR EACH ROW EXECUTE FUNCTION email_extractor.business_email_lead_event();

CREATE OR REPLACE FUNCTION email_extractor.email_lead_event()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
DECLARE
  old_eligible BOOLEAN;
  new_eligible BOOLEAN;
BEGIN
  IF NOT (ROW(NEW.validation_status, NEW.role, NEW.quality_score,
       NEW.normalized_email, NEW.original_value, NEW.local_part, NEW.domain,
       NEW.registered_domain, NEW.is_external_provider, NEW.validation_reason,
       NEW.syntax_valid, NEW.dns_status, NEW.mx_status, NEW.mail_route, NEW.mx_records)
    IS DISTINCT FROM
      ROW(OLD.validation_status, OLD.role, OLD.quality_score,
       OLD.normalized_email, OLD.original_value, OLD.local_part, OLD.domain,
       OLD.registered_domain, OLD.is_external_provider, OLD.validation_reason,
       OLD.syntax_valid, OLD.dns_status, OLD.mx_status, OLD.mail_route, OLD.mx_records))
  THEN RETURN NEW; END IF;
  old_eligible := OLD.validation_status = 'domain_valid'
    AND OLD.role NOT IN ('no_reply', 'technical');
  new_eligible := NEW.validation_status = 'domain_valid'
    AND NEW.role NOT IN ('no_reply', 'technical');
  IF old_eligible OR new_eligible THEN
    INSERT INTO email_extractor.lead_outbox
      (business_id, email_id, website_id, job_id, change_kind, eligible)
    SELECT be.business_id, NEW.email_id, be.website_id, be.last_job_id,
      CASE WHEN NOT old_eligible THEN 'created'
           WHEN NOT new_eligible THEN 'removed' ELSE 'updated' END,
      new_eligible
    FROM email_extractor.business_emails be
    JOIN deduplication.businesses b ON b.business_id = be.business_id
      AND b.status = 'active'
    WHERE be.email_id = NEW.email_id AND be.status IN ('confirmed', 'likely');
  END IF;
  RETURN NEW;
END;
$$;

CREATE OR REPLACE TRIGGER email_extractor_email_lead_event
AFTER UPDATE ON email_extractor.emails
FOR EACH ROW EXECUTE FUNCTION email_extractor.email_lead_event();
