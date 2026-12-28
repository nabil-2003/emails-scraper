'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  createTestService,
  createFixedClock,
  testConfig
} = require('./helpers');

function at(clock) {
  return clock.now();
}

test('M08 accepts country names and ISO codes through M01 normalization', async () => {
  const { service } = createTestService({ clock: createFixedClock('2026-01-01T00:00:00.000Z') });
  const netherlands = await service.registerCopilot({ country: 'Netherlands', keyword: 'gardening' });
  assert.equal(netherlands.country, 'NL');
  const france = await service.registerCopilot({ country: 'fr', city: 'Paris', keyword: 'gardening' });
  assert.equal(france.country, 'FR');
  const morocco = await service.registerCopilot({ country: 'MA', keyword: 'gardening' });
  assert.equal(morocco.country, 'MA');
  await assert.rejects(
    () => service.registerCopilot({ country: 'Not A Real Country', keyword: 'gardening' }),
    /Unsupported country/
  );
});

test('a parent scheduling group does not take the next quantum ahead of another parent', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository } = createTestService({
    clock,
    config: testConfig({ leaseMs: 3600000 })
  });
  const amsterdam = await service.registerCopilot({
    country: 'NL', city: 'Amsterdam', keyword: 'gardening',
    completionConditions: { schedulingGroup: 'm09:42' }
  });
  const rotterdam = await service.registerCopilot({
    country: 'NL', city: 'Rotterdam', keyword: 'gardening',
    completionConditions: { schedulingGroup: 'm09:42' }
  });
  const paris = await service.registerCopilot({
    country: 'FR', city: 'Paris', keyword: 'gardening',
    completionConditions: { schedulingGroup: 'm09:43' }
  });
  await service.scheduler.tick(at(clock));
  const holder = await repository.getActiveLeaseForCopilot(amsterdam.copilotId);
  assert.equal(holder.state, 'active');
  clock.advance(600000 + 1);
  const rotated = await service.scheduler.tick(at(clock));
  const preemption = rotated.actions.find((action) => action.type === 'preemption_requested');
  assert.equal(preemption.copilotId, amsterdam.copilotId);
  assert.equal(preemption.waitingCopilotId, paris.copilotId);
  assert.notEqual(preemption.waitingCopilotId, rotterdam.copilotId);
});

test('sibling waiters do not expire a quantum when no other parent is waiting', async () => {
  const clock = createFixedClock('2026-01-01T00:00:00.000Z');
  const { service, repository } = createTestService({
    clock,
    config: testConfig({ leaseMs: 3600000 })
  });
  const amsterdam = await service.registerCopilot({
    country: 'NL', city: 'Amsterdam', keyword: 'gardening',
    completionConditions: { schedulingGroup: 'm09:42' }
  });
  await service.registerCopilot({
    country: 'NL', city: 'Rotterdam', keyword: 'gardening',
    completionConditions: { schedulingGroup: 'm09:42' }
  });
  await service.scheduler.tick(at(clock));
  clock.advance(600000 + 1);
  const extended = await service.scheduler.tick(at(clock));
  assert.equal(extended.actions.some((action) => action.type === 'preemption_requested'), false);
  assert.ok(extended.actions.some((action) => action.type === 'quantum_extended' && action.copilotId === amsterdam.copilotId));
  const lease = await repository.getActiveLeaseForCopilot(amsterdam.copilotId);
  assert.equal(lease.state, 'active');
});
