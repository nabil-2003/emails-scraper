'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createTestService } = require('./helpers');

test('slow enrichment cannot delay cooperative lease finalization or Maps reassignment', async () => {
  const c = createTestService();
  const a = await c.service.registerCopilot({ country: 'MA', keyword: 'dentist' });
  const b = await c.service.registerCopilot({ country: 'MA', keyword: 'orthodontist' });
  const enrichment = await c.service.registerCopilot({ country: 'BE', keyword: 'dentist' });
  const now = c.clock.now();
  await c.service.scheduler.tick(now);
  const lease = await c.repository.getActiveLeaseForCopilot(a.copilotId);
  assert.ok(lease);
  await c.repository.markLeaseReleasing({ leaseId: lease.leaseId, ownerId: c.service.ownerId,
    reason: 'round_robin_quantum_expired', now });

  let unblock;
  let entered;
  const blocked = new Promise(resolve => { unblock = resolve; });
  const started = new Promise(resolve => { entered = resolve; });
  const originalAdvance = c.service.pipeline.advance;
  c.service.pipeline.advance = async args => {
    if (args.copilotId === enrichment.copilotId && args.enrichmentOnly) {
      entered();
      await blocked;
      return { status: 'running' };
    }
    return args.enrichmentOnly ? { status: 'running' } : originalAdvance(args);
  };
  c.service.pipeline.handleReleasing = async (_copilot, releasingLease) => {
    await c.repository.finalizeLease({ leaseId: releasingLease.leaseId,
      copilotStatus: 'paused', reason: 'round_robin_quantum_expired', now });
    return { status: 'finalized', reason: 'worker_released' };
  };

  const cycle = c.service.enrich({ now });
  await started;
  assert.equal(c.service.enrich({ now }), cycle);
  let timeout;
  try {
    const tick = c.service.tick({ now, reason: 'release_during_enrichment' });
    const outcome = await Promise.race([
      tick.then(() => 'completed'),
      new Promise(resolve => { timeout = setTimeout(() => resolve('blocked'), 1000); })
    ]);
    assert.equal(outcome, 'completed');
    assert.equal((await c.repository.getLease(lease.leaseId)).state, 'released');
    const rotation = await c.service.tick({ now, reason: 'rotate_during_enrichment' });
    assert.ok(rotation.actions.some(action => action.type === 'lease_acquired' &&
      action.copilotId === b.copilotId));
    assert.equal(await c.repository.getActiveLeaseForCopilot(enrichment.copilotId), null);
  } finally {
    clearTimeout(timeout);
    unblock();
    await cycle;
  }
});
