'use strict';

// Called by M05 with the zone's persisted plan. M04 reclaims expired M03 leases
// and resumes its existing execution; this never creates a new search job.
async function ensureZoneWorker({ api, workerUrl, plannerUrl, planId, authorized = async () => true }) {
  if (!await authorized()) return { waiting: true, reason: 'SCHEDULER_LEASE_REQUIRED' };
  const worker = await api(workerUrl, '/worker/status');
  if (worker.active) {
    if (worker.planId && worker.planId !== planId) return { waiting: true, reason: 'WORKER_OWNED_BY_OTHER_PLAN' };
    return { active: true };
  }
  if (worker.status === 'blocked') {
    throw new Error('COVERAGE_WORKER_BLOCKED: inspect the provider restriction before resuming');
  }
  if (plannerUrl) {
    const plan = await api(plannerUrl, `/plans/${planId}`);
    if (plan.status === 'paused') await api(plannerUrl, `/plans/${planId}/resume`, {});
  }
  try {
    if (!await authorized()) return { waiting: true, reason: 'SCHEDULER_LEASE_REQUIRED' };
    await api(workerUrl, '/worker/start', { planId });
    return { resumed: true };
  } catch (error) {
    if (String(error.message).startsWith('409 ')) return { waiting: true, reason: 'WORKER_START_CONFLICT' };
    throw error;
  }
}
module.exports = { ensureZoneWorker };
