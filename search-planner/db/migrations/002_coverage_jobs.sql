ALTER TABLE search_planner.search_jobs
  ADD COLUMN IF NOT EXISTS requested_viewport JSONB;
