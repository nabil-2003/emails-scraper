'use strict';

const Fastify = require('fastify');
const { WorkerServiceError } = require('./service');

const UUID_PATTERN = '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$';

function createApp({ repository, planner, service, logger = true }) {
  const app = Fastify({
    logger,
    ajv: { customOptions: { removeAdditional: false } }
  });

  app.get('/health', async (_request, reply) => {
    const checks = { database: 'ok', searchPlanner: 'ok' };
    try {
      await repository.ping();
    } catch (error) {
      checks.database = 'unavailable';
      app.log.error({ err: error }, 'Maps Worker database health check failed');
    }
    try {
      const health = await planner.health();
      if (health.status !== 'ok') checks.searchPlanner = 'unavailable';
    } catch (error) {
      checks.searchPlanner = 'unavailable';
      app.log.error({ err: error }, 'Search Planner health check failed');
    }
    const healthy = Object.values(checks).every((state) => state === 'ok');
    return reply.code(healthy ? 200 : 503).send({
      service: 'maps-worker',
      status: healthy ? 'ok' : 'unavailable',
      checks
    });
  });

  app.post('/worker/start', {
    schema: {
      body: {
        type: 'object',
        additionalProperties: false,
        required: ['planId'],
        properties: { planId: { type: 'string', pattern: UUID_PATTERN } }
      }
    }
  }, async (request, reply) => reply.code(202).send(
    await service.start(request.body.planId)
  ));

  app.post('/worker/pause', async () => service.pause());
  app.post('/worker/resume', async () => reply.code(202).send(await service.resume()));
  app.post('/worker/release', async (request) => {
    const planId = request.body && request.body.planId !== undefined ? request.body.planId : null;
    if (planId !== null && typeof planId !== 'string') {
      throw new WorkerServiceError('planId must be a string when provided.', 400);
    }
    return service.release(planId);
  });
  app.post('/worker/detail/pause', {
    schema: { body: { type: 'object', additionalProperties: false, required: ['planIds'],
      properties: { planIds: { type: 'array', minItems: 1, items: { type: 'string', pattern: UUID_PATTERN } } } } }
  }, async request => service.pauseDetails(request.body.planIds));

  app.get('/worker/detail/metrics', async (request) => service.getDetailMetrics({
    planId: request.query.planId || null,
    searchJobId: request.query.searchJobId || null,
    executionId: request.query.executionId || null
  }));

  app.post('/worker/detail/enqueue', async (request) => {
    const body = request.body || {};
    return service.enqueueHistoricalDetails({
      planId: body.planId || null,
      executionId: body.executionId || null,
      searchJobId: body.searchJobId || null
    });
  });

  app.get('/worker/status', async () => service.getStatus());

  app.get('/executions/:executionId', {
    schema: { params: uuidParams('executionId') }
  }, async (request, reply) => {
    const execution = await service.getExecution(request.params.executionId);
    if (!execution) return reply.code(404).send({
      error: 'EXECUTION_NOT_FOUND',
      message: 'Search execution was not found.'
    });
    return execution;
  });

  app.get('/executions/:executionId/businesses', {
    schema: {
      params: uuidParams('executionId'),
      querystring: {
        type: 'object',
        additionalProperties: false,
        properties: {
          limit: { type: 'integer', minimum: 1, maximum: 1000, default: 100 },
          offset: { type: 'integer', minimum: 0, default: 0 }
        }
      }
    }
  }, async (request, reply) => {
    const execution = await service.getExecution(request.params.executionId);
    if (!execution) return reply.code(404).send({
      error: 'EXECUTION_NOT_FOUND',
      message: 'Search execution was not found.'
    });
    const { limit = 100, offset = 0 } = request.query;
    return service.getBusinesses(request.params.executionId, limit, offset);
  });

  app.setErrorHandler((error, request, reply) => {
    request.log.error({ err: error }, 'Maps Worker request failed');
    if (error instanceof WorkerServiceError) {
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
      message: 'The request could not be completed.'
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

module.exports = { createApp };
