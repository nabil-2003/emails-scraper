'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const { detectSystemSnapshot, profileResources } = require('../scripts/resource-profiler');

const GiB = 1024 ** 3;

function checkFeasible(profile) {
  assert.equal(profile.feasible, true, profile.reason);
  assert.ok(profile.budgetsMiB.totalAllocated <= profile.detected.usableMemoryMiB);
  assert.ok(profile.budgetsMiB.nodeHeap >= Math.ceil(1.96 * 1024 / 0.85));
  for (const name of ['EXTRACTOR_HTTP', 'EXTRACTOR_DNS']) {
    assert.ok(Number(profile.env[`${name}_MIN_CONCURRENCY`]) <=
      Number(profile.env[`${name}_CONCURRENCY`]));
  }
  assert.ok(Number(profile.env.EXTRACTOR_BROWSER_CONCURRENCY) >= 1);
  assert.ok(Number(profile.env.MAPS_DETAIL_CONCURRENCY) >= 1);
}

test('Oracle 4.2 GiB available proxy reserves measured heap before concurrency', () => {
  // Actual total RAM and running-container measurements were not provided.
  const withMeasuredStack = profileResources({ hostCpus: 4,
    hostTotalBytes: 8 * GiB, availableBytes: 4.2 * GiB,
    runningCoreServicesBytes: 2.2 * GiB });
  checkFeasible(withMeasuredStack);
  assert.ok(Number(withMeasuredStack.env.EXTRACTOR_NODE_OPTIONS.match(/size=(\d+)/)[1]) > 128);
  const withoutStackEvidence = profileResources({ hostCpus: 4,
    hostTotalBytes: 8 * GiB, availableBytes: 4.2 * GiB });
  assert.equal(withoutStackEvidence.feasible, false);
  assert.match(withoutStackEvidence.reason, /cannot cover the measured M07 heap/);
});

test('constrained cgroups reduce or reject allocation without forced minimums', () => {
  const adequate = profileResources({ hostCpus: 32, cgroupCpuQuota: 2,
    hostTotalBytes: 64 * GiB, availableBytes: 40 * GiB,
    cgroupMemoryLimitBytes: 8 * GiB, cgroupMemoryUsedBytes: 2 * GiB,
    runningCoreServicesBytes: 2 * GiB });
  checkFeasible(adequate);
  assert.equal(adequate.detected.effectiveCpus, 2);
  const small = profileResources({ hostCpus: 32, cgroupCpuQuota: 2,
    hostTotalBytes: 64 * GiB, availableBytes: 40 * GiB,
    cgroupMemoryLimitBytes: 4 * GiB, cgroupMemoryUsedBytes: GiB });
  assert.equal(small.feasible, false);
  assert.deepEqual(small.env, {});
});

test('already running workload is credited only up to measured used memory', () => {
  const profile = profileResources({ hostCpus: 4,
    hostTotalBytes: 8 * GiB, availableBytes: 4.2 * GiB,
    runningCoreServicesBytes: 2.2 * GiB,
    runningMapsBytes: GiB, runningExtractorBytes: 2 * GiB });
  checkFeasible(profile);
  assert.ok(profile.budgetsMiB.runningCoreServices +
    profile.budgetsMiB.runningMaps + profile.budgetsMiB.runningExtractor <=
    profile.detected.existingUsedMiB + 1);
  assert.ok(profile.budgetsMiB.runningExtractor < 2 * 1024,
    'stale or out-of-cgroup stats cannot create available memory');
});

test('larger hardware expands concurrency while charging additional heap and browser memory', () => {
  const medium = profileResources({ hostCpus: 4, hostTotalBytes: 12 * GiB,
    availableBytes: 10 * GiB });
  const large = profileResources({ hostCpus: 32, hostTotalBytes: 64 * GiB,
    availableBytes: 56 * GiB });
  checkFeasible(medium);
  checkFeasible(large);
  assert.ok(Number(large.env.EXTRACTOR_HTTP_CONCURRENCY) > Number(medium.env.EXTRACTOR_HTTP_CONCURRENCY));
  assert.ok(large.budgetsMiB.nodeHeap > medium.budgetsMiB.nodeHeap);
  assert.ok(large.budgetsMiB.m07Allocated > medium.budgetsMiB.m07Allocated);
});

test('different cold-start hosts fit without unmeasured service credits or fail explicitly', () => {
  const fixtures = [
    { hostCpus: 6, hostTotalBytes: 8 * GiB, availableBytes: 6 * GiB },
    { hostCpus: 3, hostTotalBytes: 8 * GiB, availableBytes: 6.5 * GiB },
    { hostCpus: 12, hostTotalBytes: 16 * GiB, availableBytes: 12 * GiB },
    { hostCpus: 2, hostTotalBytes: 6 * GiB, availableBytes: 4.5 * GiB }
  ];
  for (const snapshot of fixtures) {
    const profile = profileResources(snapshot);
    assert.equal(profile.budgetsMiB?.runningCoreServices || 0, 0);
    if (profile.feasible) checkFeasible(profile);
    else {
      assert.deepEqual(profile.env, {});
      assert.match(profile.reason, /cannot cover the measured M07 heap/);
    }
  }
  checkFeasible(profileResources(fixtures[0]));
});

test('automatic local detection produces an accountable budget', () => {
  const snapshot = detectSystemSnapshot();
  const profile = profileResources(snapshot);
  assert.ok(snapshot.hostCpus > 0 && snapshot.hostTotalBytes > 0);
  if (profile.feasible) checkFeasible(profile);
  else assert.match(profile.reason, /cannot cover/);
});
