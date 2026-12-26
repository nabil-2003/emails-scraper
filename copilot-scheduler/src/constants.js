'use strict';

const SCHEMA = 'copilot_scheduler';

const COPILOT_STATUSES = [
  'queued', 'running', 'pausing', 'paused', 'waiting_for_resources',
  'waiting_for_dependencies', 'blocked', 'retrying', 'draining',
  'completed', 'failed', 'cancelled'
];

const TERMINAL_STATUSES = new Set(['completed', 'failed', 'cancelled']);
const ACTIVE_DISCOVERY_STAGE_STATUSES = new Set(['pending', 'waiting_for_dependencies', 'running', 'paused', 'draining']);
const STAGES = ['geographic', 'search_plan', 'coverage', 'deduplication', 'extraction'];

const ROUTING_KEYS = {
  scheduler: 'copilot.schedule',
  geographic: 'geographic.discover',
  searchPlan: 'search.plan',
  coverage: 'coverage.execute',
  deduplication: 'dedup.sync',
  extraction: 'extraction.extract',
  reconcile: 'reconcile.run'
};

const QUEUES = {
  scheduler: 'm08.scheduler',
  geographic: 'm08.geographic',
  searchPlan: 'm08.search-plan',
  coverage: 'm08.coverage',
  deduplication: 'm08.dedup',
  extraction: 'm08.extraction',
  reconcile: 'm08.reconcile',
  retry: 'm08.retry',
  dlq: 'm08.dlq'
};

const MESSAGE_SCHEMA_VERSION = 1;

module.exports = {
  SCHEMA,
  COPILOT_STATUSES,
  TERMINAL_STATUSES,
  ACTIVE_DISCOVERY_STAGE_STATUSES,
  STAGES,
  ROUTING_KEYS,
  QUEUES,
  MESSAGE_SCHEMA_VERSION
};
