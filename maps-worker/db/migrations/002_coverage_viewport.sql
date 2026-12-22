ALTER TABLE maps_worker.executions
  ADD COLUMN IF NOT EXISTS actual_viewport TEXT;
