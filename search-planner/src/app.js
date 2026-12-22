'use strict';

const Fastify = require('fastify');
const { PlannerError } = require('./service');

const UUID_PATTERN = '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$';

function createApp({ repository, service, geographic, logger = true }) {
  const app = Fastify({
    logger,
    ajv: { customOptions: { removeAdditional: false } }
  });

  app.get('/health', async (_request, reply) => {
    const checks = { database: 'ok', geographicDiscovery: 'ok' };
    try {
      await repository.ping();
    } catch (error) {
      checks.database = 'unavailable';
      app.log.error({ err: error }, 'Search Planner database health check failed');
    }
    try {
      await geographic.health();
    } catch (error) {
      checks.geographicDiscovery = 'unavailable';
      app.log.error({ err: error }, 'Geographic Discovery health check failed');
    }
    const healthy = Object.values(checks).every((state) => state === 'ok');
    return reply.code(healthy ? 200 : 503).send({
      service: 'search-planner',
      status: healthy ? 'ok' : 'unavailable',
      checks
    });
  });

  app.post('/plans', {
    schema: {
      body: {
        type: 'object',
        additionalProperties: false,
        required: ['keywords', 'country'],
        properties: {
          keywords: {
            type: 'array',
            minItems: 1,
            items: { type: 'string', minLength: 1 }
          },
          country: { type: 'string', minLength: 1 },
          city: { type: 'string', minLength: 1 }
        }
      }
    }
  }, async (request, reply) => {
    const result = await service.createPlan(request.body);
    return reply.code(202).send(result);
  });

  app.get('/plans/:planId', {
    schema: { params: uuidParams('planId') }
  }, async (request, reply) => {
    const plan = await service.getPlan(request.params.planId);
    if (!plan) return notFound(reply, 'PLAN_NOT_FOUND', 'Search plan was not found');
    return plan;
  });

  app.get('/plans/:planId/jobs', {
    schema: {
      params: uuidParams('planId'),
      querystring: paginationSchema()
    }
  }, async (request, reply) => {
    const { limit = 100, offset = 0 } = request.query;
    const result = await service.getJobs(request.params.planId, limit, offset);
    if (!result) return notFound(reply, 'PLAN_NOT_FOUND', 'Search plan was not found');
    return result;
  });

  app.post('/plans/:planId/coverage-jobs', {
    schema: {
      params: uuidParams('planId'),
      body: {
        type: 'object', additionalProperties: false,
        required: ['jobId','fingerprint','keyword','searchQuery','center','zoom'],
        properties: {
          jobId: { type: 'string', pattern: UUID_PATTERN },
          fingerprint: { type: 'string', minLength: 1, maxLength: 200 },
          keyword: { type: 'string', minLength: 1 },
          searchQuery: { type: 'string', minLength: 1 },
          center: { type: 'object', additionalProperties: false,
            required: ['latitude','longitude'], properties: {
              latitude: { type: 'number', minimum: -90, maximum: 90 },
              longitude: { type: 'number', minimum: -180, maximum: 180 }
            } },
          zoom: { type: 'integer', minimum: 2, maximum: 20 },
          priority: { type: 'integer' }
        }
      }
    }
  }, async (request, reply) => {
    const result = await repository.createCoverageJob(request.params.planId, request.body);
    if (!result) return notFound(reply, 'PLAN_OR_KEYWORD_NOT_FOUND', 'Completed city plan or keyword was not found');
    return reply.code(result.created ? 201 : 200).send(result);
  });

  app.get('/plans/:planId/anomalies', {
    schema: {
      params: uuidParams('planId'),
      querystring: paginationSchema()
    }
  }, async (request, reply) => {
    const { limit = 100, offset = 0 } = request.query;
    const result = await service.getAnomalies(request.params.planId, limit, offset);
    if (!result) return notFound(reply, 'PLAN_NOT_FOUND', 'Search plan was not found');
    return result;
  });

  app.post('/plans/:planId/pause', {
    schema: { params: uuidParams('planId') }
  }, async (request, reply) => {
    const plan = await service.pausePlan(request.params.planId);
    if (!plan) return notFound(reply, 'PLAN_NOT_FOUND', 'Search plan was not found or is not pausable');
    return { planId: plan.planId, status: plan.status, pauseRequested: plan.pauseRequested };
  });

  app.post('/plans/:planId/resume', {
    schema: { params: uuidParams('planId') }
  }, async (request, reply) => {
    const plan = await service.resumePlan(request.params.planId);
    if (!plan) return notFound(reply, 'PLAN_NOT_FOUND', 'Search plan was not found');
    return { planId: plan.planId, status: plan.status, phase: plan.phase };
  });

  app.post('/plans/:planId/expand', {
    schema: {
      params: uuidParams('planId'),
      body: {
        oneOf: [
          {
            type: 'object',
            additionalProperties: false,
            required: ['scope'],
            properties: {
              scope: { const: 'neighborhoods' },
              geonameIds: {
                type: 'array',
                uniqueItems: true,
                items: { type: 'integer', minimum: 1 }
              }
            }
          },
          {
            type: 'object',
            additionalProperties: false,
            required: ['scope', 'partitionPath'],
            properties: {
              scope: { const: 'geographic_subdivision' },
              partitionPath: { type: 'string', pattern: '^[01]+$' }
            }
          }
        ]
      }
    }
  }, async (request, reply) => {
    const result = await service.expandPlan(request.params.planId, request.body);
    if (!result) return notFound(reply, 'PLAN_NOT_FOUND', 'Search plan was not found');
    return result;
  });

  app.post('/plans/:planId/jobs/claim', {
    schema: {
      params: uuidParams('planId'),
      body: {
        type: 'object',
        additionalProperties: false,
        required: ['workerId'],
        properties: {
          workerId: { type: 'string', minLength: 1, maxLength: 200 },
          limit: { type: 'integer', minimum: 1, maximum: 1000, default: 100 },
          retryFailed: { type: 'boolean', default: false }
        }
      }
    }
  }, async (request, reply) => {
    const result = await service.claimJobs({
      ...request.body,
      planId: request.params.planId
    });
    if (!result) return notFound(reply, 'PLAN_NOT_FOUND', 'Search plan was not found');
    return result;
  });

  app.post('/jobs/:jobId/result', {
    schema: {
      params: uuidParams('jobId'),
      body: {
        type: 'object',
        additionalProperties: false,
        required: ['workerId', 'status'],
        properties: {
          workerId: { type: 'string', minLength: 1, maxLength: 200 },
          status: { type: 'string', enum: ['succeeded', 'failed'] },
          result: { type: 'object' }
        }
      }
    }
  }, async (request, reply) => service.saveJobResult({
    ...request.body,
    jobId: request.params.jobId
  }));

  app.post('/jobs/:jobId/lease/renew', {
    schema: {
      params: uuidParams('jobId'),
      body: {
        type: 'object',
        additionalProperties: false,
        required: ['workerId'],
        properties: {
          workerId: { type: 'string', minLength: 1, maxLength: 200 }
        }
      }
    }
  }, async (request, reply) => service.renewJobLease({
    jobId: request.params.jobId,
    workerId: request.body.workerId
  }));

  app.setErrorHandler((error, request, reply) => {
    request.log.error({ err: error }, 'Search Planner request failed');
    if (error instanceof PlannerError) {
      return reply.code(error.statusCode).send({
        error: error.code,
        message: error.message
      });
    }
    if (error.validation) {
      return reply.code(400).send({ error: 'INVALID_REQUEST', message: error.message });
    }
    return reply.code(500).send({
      error: 'INTERNAL_ERROR',
      message: 'The request could not be completed'
    });
  });

  return app;
}

function uuidParams(name) {
  return {
    type: 'object',
    required: [name],
    properties: { [name]: { type: 'string', pattern: UUID_PATTERN } }
  };
}

function paginationSchema() {
  return {
    type: 'object',
    additionalProperties: false,
    properties: {
      limit: { type: 'integer', minimum: 1, maximum: 1000, default: 100 },
      offset: { type: 'integer', minimum: 0, default: 0 }
    }
  };
}

function notFound(reply, error, message) {
  return reply.code(404).send({ error, message });
}

module.exports = { createApp };
