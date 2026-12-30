CREATE INDEX IF NOT EXISTS email_extractor_jobs_dispatch_idx
  ON email_extractor.jobs (updated_at, job_id)
  WHERE status IN ('queued', 'running');
