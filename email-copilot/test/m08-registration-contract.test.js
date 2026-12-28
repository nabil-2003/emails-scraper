'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createService } = require('../src/service');
const { createRemoteClient } = require('../src/client');
const { createMockEmailCopilot } = require('../src/mock-backend');
const { createMemoryRepository } = require('./memory-repository');
const { createApp } = require('../../copilot-scheduler/src/app');

function registrationConfig() {
  return {
    enabled: true,
    apiKey: 'super-secret-key',
    baseUrl: 'http://mock.local',
    requestTimeoutMs: 1000,
    statusPollIntervalMs: 0,
    pollIntervalMs: 1000,
    deliveryBatchSize: 100,
    leadPageSize: 50,
    leadPagesPerTick: 10,
    retryBaseMs: 1000,
    retryMaxDelayMs: 60000,
    includeSocial: true,
    schedulerUrl: 'http://scheduler',
    extractorUrl: 'http://extractor'
  };
}

function recordingScheduler() {
  return {
    calls: [],
    async registerCopilot(body) {
      this.calls.push(body);
      return { copilotId: body.copilotId, created: true, status: 'queued' };
    },
    async getCopilot(id) {
      return { copilotId: id, status: 'queued', startedAt: null, finishedAt: null };
    },
    async listLeads() {
      return { items: [], total: 0, nextAfterEmailId: null };
    },
    async pauseCopilot() {
      return { accepted: true };
    },
    async resumeCopilot() {
      return { accepted: true };
    }
  };
}

async function registerThroughService() {
  const repository = createMemoryRepository();
  const now = new Date('2026-01-01T00:00:00.000Z');
  repository.state.externals.set('99', {
    externalId: '99',
    remoteStatus: 'active',
    remoteStoppedAt: null,
    searchQuery: 'Dentists',
    targetAudience: { searchQuery: 'Dentists', country: 'MA', city: '' },
    subscriptionId: null,
    createdAt: now,
    updatedAt: now
  });
  repository.state.children.set('m09:99:MA:*', {
    childId: 'm09:99:MA:*',
    externalId: '99',
    scopeKey: 'MA|*',
    countryCode: 'MA',
    countryInput: 'MA',
    city: '',
    cityKey: null,
    keyword: 'Dentists',
    sourceQuery: 'Dentists',
    schedulingGroup: 'm09:99',
    m08CopilotId: null,
    status: 'pending',
    remotePaused: false,
    leadCursor: {}
  });
  const config = registrationConfig();
  const mock = createMockEmailCopilot({
    apiKey: config.apiKey,
    now: () => now,
    copilots: [
      {
        id: 42,
        status: 'active',
        targetAudience: { searchQuery: 'Gardening', country: 'Netherlands', city: '', locations: [] },
        subscription: { id: 7, planId: 'starter', limits: {}, usage: {} }
      },
      {
        id: 43,
        status: 'active',
        targetAudience: { searchQuery: 'Gardening', country: 'France', city: 'Paris', locations: ['Paris'] },
        subscription: { id: 7, planId: 'starter', limits: {}, usage: {} }
      }
    ]
  });
  const scheduler = recordingScheduler();
  const service = createService({
    repository,
    remote: createRemoteClient({ config, fetchImpl: mock.fetchImpl }),
    scheduler,
    config,
    clock: () => now
  });
  await service.tick();
  return scheduler.calls;
}

function byCountry(calls, country) {
  const matches = calls.filter((call) => call.country === country);
  assert.equal(matches.length, 1, `expected one registration for ${country}`);
  return matches[0];
}

async function postToM08(payload) {
  const calls = [];
  const app = createApp({
    logger: false,
    service: {
      async registerCopilot(body) {
        calls.push(body);
        return { created: true, copilotId: body.copilotId || 'schema-accepted' };
      }
    }
  });
  try {
    await app.ready();
    const response = await app.inject({ method: 'POST', url: '/copilots', payload });
    return { statusCode: response.statusCode, body: response.json(), calls };
  } finally {
    await app.close();
  }
}

let pending;
function capturedRegistrations() {
  pending ??= registerThroughService();
  return pending;
}

test('country-wide registration omits the city property entirely', async () => {
  const calls = await capturedRegistrations();
  const parsedCountry = byCountry(calls, 'NL');
  const emptyCity = byCountry(calls, 'MA');
  assert.equal(Object.hasOwn(parsedCountry, 'city'), false);
  assert.equal(Object.hasOwn(emptyCity, 'city'), false);
  assert.equal(parsedCountry.name, 'Gardening NL');
  assert.equal(emptyCity.name, 'Dentists MA');
});

test('city-specific registration preserves the city', async () => {
  const calls = await capturedRegistrations();
  const paris = byCountry(calls, 'FR');
  assert.equal(paris.city, 'Paris');
  assert.equal(paris.name, 'Gardening Paris');
});

test('registration payloads satisfy the real M08 Fastify schema', async () => {
  const calls = await capturedRegistrations();
  const countryWide = byCountry(calls, 'NL');
  const emptyCity = byCountry(calls, 'MA');
  const paris = byCountry(calls, 'FR');

  for (const payload of [countryWide, emptyCity, paris]) {
    const accepted = await postToM08(structuredClone(payload));
    assert.equal(accepted.statusCode, 201);
    assert.equal(accepted.calls.length, 1);
  }

  const rejected = await postToM08({ ...structuredClone(countryWide), city: '' });
  assert.equal(rejected.statusCode, 400);
  assert.equal(rejected.calls.length, 0);
});
