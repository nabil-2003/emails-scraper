'use strict';

const { Pool } = require('pg');

const baseUrl = process.env.SEARCH_PLANNER_URL || 'http://127.0.0.1:3003';
const tests = [
  { country: 'Morocco', keywords: ['Dentists'] },
  { country: 'Netherlands', keywords: ['Gardening'] },
  { country: 'Turkey', keywords: ['Plumbing'] },
  { country: 'Morocco', city: 'Casablanca', keywords: ['Dentists'] },
  { country: 'Netherlands', city: 'Amsterdam', keywords: ['Gardening'] },
  { country: 'Turkey', city: 'Istanbul', keywords: ['Plumbing'] },
  {
    country: 'Netherlands',
    city: 'Amsterdam',
    keywords: ['Gardening', 'Dentists'],
    label: 'multiple-keyword city plan'
  }
];

const missing = ['DATABASE_URL'].filter((name) => !process.env[name]);
if (missing.length) {
  console.error(JSON.stringify({
    status: 'blocked',
    reason: 'Live Search Planner verification requires DATABASE_URL.',
    missing
  }, null, 2));
  process.exit(2);
}

async function request(path, options) {
  const response = await fetch(`${baseUrl}${path}`, options);
  const body = await response.json();
  if (!response.ok) {
    throw new Error(`${response.status} ${JSON.stringify(body)}`);
  }
  return body;
}

async function createPlan(input) {
  return request('/plans', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(input)
  });
}

async function waitForPlan(planId) {
  const deadline = Date.now() + 60 * 60 * 1000;
  while (Date.now() < deadline) {
    const plan = await request(`/plans/${planId}`);
    if (['complete', 'failed', 'needs_resolution', 'paused'].includes(plan.status)) {
      return plan;
    }
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
  throw new Error(`Timed out waiting for plan ${planId}`);
}

async function main() {
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  try {
    const health = await request('/health');
    if (health.status !== 'ok') throw new Error('Search Planner health check is not healthy');

    const results = [];
    for (const testCase of tests) {
      const input = {
        country: testCase.country,
        keywords: testCase.keywords,
        ...(testCase.city ? { city: testCase.city } : {})
      };
      const started = Date.now();
      const accepted = await createPlan(input);
      const plan = await waitForPlan(accepted.planId);
      if (plan.status !== 'complete') {
        throw new Error(
          `${testCase.city || testCase.country} plan ended ${plan.status}: ` +
          `${JSON.stringify(plan.lastError || plan.cityResolution)}`
        );
      }
      const expectedJobs = input.keywords.length *
        (testCase.city ? 1 : plan.geographicLocationsImported);
      if (plan.pendingGeographicLocations !== 0 ||
          plan.duplicateJobs !== 0 ||
          plan.searchJobsGenerated !== expectedJobs) {
        throw new Error(`Unexpected location or job totals for plan ${accepted.planId}`);
      }
      const jobsPage = await request(`/plans/${accepted.planId}/jobs?limit=10&offset=0`);
      const anomaliesPage = await request(
        `/plans/${accepted.planId}/anomalies?limit=10&offset=0`
      );
      if (jobsPage.jobs.some(({ coordinates }) =>
        !coordinates ||
        !Number.isFinite(coordinates.latitude) ||
        !Number.isFinite(coordinates.longitude) ||
        coordinates.latitude < -90 ||
        coordinates.latitude > 90 ||
        coordinates.longitude < -180 ||
        coordinates.longitude > 180)) {
        throw new Error(`Plan ${accepted.planId} contains missing or invalid coordinates`);
      }
      if (jobsPage.jobs.some((job) => !input.keywords.includes(job.keyword))) {
        throw new Error(`Plan ${accepted.planId} changed a user-provided keyword`);
      }
      if (testCase.city && jobsPage.jobs.some((job) => job.searchScope !== 'whole_city')) {
        throw new Error('City planning generated neighborhood jobs before an expansion request');
      }
      const repeated = await createPlan(input);
      if (repeated.planId !== accepted.planId || !repeated.idempotent) {
        throw new Error('Duplicate plan request did not reuse its deterministic plan ID');
      }

      results.push({
        label: testCase.label || `${testCase.keywords.join(', ')} - ${testCase.city || testCase.country}`,
        countryCode: plan.countryCode,
        city: plan.city,
        planId: plan.planId,
        status: plan.status,
        geographicLocationsAvailable: plan.geographicLocationsAvailable,
        geographicLocationsImported: plan.geographicLocationsImported,
        pendingGeographicLocations: plan.pendingGeographicLocations,
        pendingLocationsForJobGeneration: plan.pendingLocationsForJobGeneration,
        searchJobsGenerated: plan.searchJobsGenerated,
        pendingJobs: plan.pendingJobs,
        duplicateJobs: plan.duplicateJobs,
        geographicAnomalyCount: plan.geographicAnomalyCount,
        geographicReconciliation: plan.geographicReconciliation,
        first10Anomalies: anomaliesPage.anomalies,
        cityNeighborhoodsAvailable: testCase.city
          ? plan.cityResolution.neighborhoods.length
          : null,
        cityBoundingBox: testCase.city
          ? plan.cityResolution.resolvedCity.boundary
          : null,
        first10Queries: jobsPage.jobs.map((job) => ({
          keyword: job.keyword,
          query: job.searchQuery,
          coordinates: job.coordinates,
          population: job.population,
          priority: job.priority,
          region: job.regionName || job.regionCode,
          scope: job.searchScope
        })),
        idempotentRepeat: repeated.idempotent,
        idempotentAtStart: accepted.idempotent,
        generationDurationMs: accepted.idempotent ? null : Date.now() - started
      });
    }

    const ambiguousInput = {
      country: 'United States',
      city: 'Springfield',
      keywords: ['Dentists']
    };
    const ambiguityStarted = Date.now();
    const ambiguousAccepted = await createPlan(ambiguousInput);
    const ambiguous = await waitForPlan(ambiguousAccepted.planId);
    if (ambiguous.status !== 'needs_resolution' ||
        ambiguous.cityResolution.status !== 'ambiguous' ||
        ambiguous.searchJobsGenerated !== 0) {
      throw new Error('Ambiguous city did not pause planning without creating jobs');
    }

    const planIds = [
      ...results.map((result) => result.planId),
      ambiguous.planId
    ];
    const persisted = await pool.query(
      `SELECT
         COUNT(*)::int AS plans,
         COALESCE(SUM(generated_job_count), 0)::bigint AS jobs,
         COALESCE(SUM(imported_location_count), 0)::bigint AS locations
       FROM search_planner.search_plans
       WHERE plan_id = ANY($1::uuid[])`,
      [planIds]
    );
    if (persisted.rows[0].plans !== planIds.length) {
      throw new Error(`PostgreSQL persisted ${persisted.rows[0].plans} of ${planIds.length} plans`);
    }

    console.log(JSON.stringify({
      status: 'passed',
      provider: 'real Geographic Discovery REST API and PostgreSQL; no Maps/scraper calls',
      countryAndCityPlans: results,
      multipleKeywords: {
        keywords: tests.at(-1).keywords,
        generatedJobs: results.at(-1).searchJobsGenerated
      },
      ambiguousCity: {
        country: ambiguous.countryCode,
        city: ambiguous.city,
        status: ambiguous.status,
        resolutionStatus: ambiguous.cityResolution.status,
        candidates: ambiguous.cityResolution.candidateCount,
        candidatesComplete: ambiguous.cityResolution.candidatesComplete,
        generatedJobs: ambiguous.searchJobsGenerated,
        durationMs: Date.now() - ambiguityStarted
      },
      duplicatePlanRequestsReused: results.every((result) => result.idempotentRepeat),
      postgresPersistence: {
        planCount: persisted.rows[0].plans,
        generatedJobs: Number(persisted.rows[0].jobs),
        importedGeographicLocations: Number(persisted.rows[0].locations)
      },
      note: 'Jobs are search plans only. No Google Maps results were requested or simulated.'
    }, null, 2));
  } finally {
    await pool.end();
  }
}

main().catch((error) => {
  console.error(JSON.stringify({
    status: 'failed',
    message: error.message,
    stack: error.stack
  }, null, 2));
  process.exitCode = 1;
});
