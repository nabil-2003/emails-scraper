CREATE TABLE IF NOT EXISTS copilot_scheduler.lead_member_revisions (
  copilot_id TEXT PRIMARY KEY REFERENCES copilot_scheduler.copilots(copilot_id) ON DELETE CASCADE,
  revision BIGINT NOT NULL DEFAULT 0
);

CREATE OR REPLACE FUNCTION copilot_scheduler.bump_lead_member_revision()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN
    INSERT INTO copilot_scheduler.lead_member_revisions (copilot_id, revision)
    SELECT DISTINCT old_rows.copilot_id, 1 FROM old_rows
    WHERE EXISTS (SELECT 1 FROM copilot_scheduler.copilots c WHERE c.copilot_id = old_rows.copilot_id)
    ON CONFLICT (copilot_id) DO UPDATE
      SET revision = copilot_scheduler.lead_member_revisions.revision + 1;
  ELSE
    INSERT INTO copilot_scheduler.lead_member_revisions (copilot_id, revision)
    SELECT DISTINCT copilot_id, 1 FROM new_rows
    ON CONFLICT (copilot_id) DO UPDATE
      SET revision = copilot_scheduler.lead_member_revisions.revision + 1;
  END IF;
  RETURN NULL;
END $$;

DROP TRIGGER IF EXISTS lead_member_revision_insert ON copilot_scheduler.copilot_lead_members;
CREATE TRIGGER lead_member_revision_insert AFTER INSERT ON copilot_scheduler.copilot_lead_members
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT
  EXECUTE FUNCTION copilot_scheduler.bump_lead_member_revision();
DROP TRIGGER IF EXISTS lead_member_revision_update ON copilot_scheduler.copilot_lead_members;
CREATE TRIGGER lead_member_revision_update AFTER UPDATE ON copilot_scheduler.copilot_lead_members
  REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT
  EXECUTE FUNCTION copilot_scheduler.bump_lead_member_revision();
DROP TRIGGER IF EXISTS lead_member_revision_delete ON copilot_scheduler.copilot_lead_members;
CREATE TRIGGER lead_member_revision_delete AFTER DELETE ON copilot_scheduler.copilot_lead_members
  REFERENCING OLD TABLE AS old_rows FOR EACH STATEMENT
  EXECUTE FUNCTION copilot_scheduler.bump_lead_member_revision();
