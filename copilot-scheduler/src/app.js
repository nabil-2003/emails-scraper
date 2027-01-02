'use strict';

const Fastify = require('fastify');
const { COPILOT_STATUSES } = require('./constants');
const { AppError, ValidationError } = require('./errors');

const UUID_PATTERN = '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$';

const COUNTRY_SCHEMA = { type: 'string', minLength: 2, maxLength: 80 };

const COMPLETION_CONDITIONS_SCHEMA = {
  type: 'object',
  additionalProperties: false,
  properties: {
    includeSocial: { type: 'boolean' },
    allowCompletionWithAnomalies: { type: 'boolean' },
    refresh: { type: 'boolean' },
    schedulingGroup: { type: 'string', minLength: 1, maxLength: 200 }
  }
};

const PAGINATION_PROPERTIES = {
  limit: { type: 'integer', minimum: 1, maximum: 1000 },
  offset: { type: 'integer', minimum: 0 }
};

function parsePagination(query = {}) {
  const limit = Math.min(1000, Math.max(1, Number(query.limit) || 100));
  const offset = Math.max(0, Number(query.offset) || 0);
  return { limit, offset };
}

function idParams(name = 'copilotId') {
  return {
    type: 'object',
    required: [name],
    properties: {
      [name]: { type: 'string', minLength: 1, maxLength: 200 }
    }
  };
}

function paginatedQuery(extra = {}) {
  return {
    type: 'object',
    properties: {
      ...PAGINATION_PROPERTIES,
      ...extra
    }
  };
}

function createApp({ service, logger = true }) {
  const app = Fastify({ logger, ajv: { customOptions: { removeAdditional: false } } });
  const notFound = (reply, code, message) => reply.code(404).send({ error: code, message });

  app.get('/health', async (_request, reply) => {
    try {
      const health = await service.getHealth();
      const code = health.status === 'ok' ? 200 : 503;
      return reply.code(code).send(health);
    } catch (error) {
      return reply.code(503).send({
        status: 'unavailable',
        service: 'copilot-scheduler',
        error: error.message
      });
    }
  });

  app.get('/metrics', async () => service.getSchedulerMetrics());

  // ---------------------------------------------------------------------
  // Scheduler observability
  // ---------------------------------------------------------------------

  app.get('/scheduler/status', async () => service.getSchedulerStatus());
  app.get('/scheduler/metrics', async () => service.getSchedulerMetrics());
  app.get('/scheduler/queue', {
    schema: { querystring: paginatedQuery() }
  }, async (request) => {
    const { limit, offset } = parsePagination(request.query);
    return service.getQueue({ limit, offset });
  });
  app.get('/scheduler/resources', async () => service.getResources());

  // ---------------------------------------------------------------------
  // Copilot registration, listing, detail, and sub-resources
  // ---------------------------------------------------------------------

  app.post('/copilots', {
    schema: {
      body: {
        type: 'object',
        additionalProperties: false,
        properties: {
          copilotId: { type: 'string', minLength: 1, maxLength: 200 },
          idempotencyKey: { type: 'string', minLength: 1, maxLength: 200 },
          name: { type: 'string', minLength: 1, maxLength: 200 },
          country: COUNTRY_SCHEMA,
          city: { type: 'string', minLength: 1, maxLength: 200 },
          keyword: { type: 'string', minLength: 1, maxLength: 300 },
          completionConditions: COMPLETION_CONDITIONS_SCHEMA
        },
        required: ['country', 'keyword']
      }
    }
  }, async (request, reply) => {
    const body = request.body || {};
    const headerKey = request.headers['idempotency-key'];
    const idempotencyKey = body.idempotencyKey ||
      (typeof headerKey === 'string' && headerKey.trim()
        ? headerKey.trim().slice(0, 200)
        : null);
    const result = await service.registerCopilot({
      copilotId: body.copilotId || null,
      idempotencyKey,
      name: body.name || null,
      country: body.country,
      city: body.city || null,
      keyword: body.keyword,
      completionConditions: body.completionConditions || {}
    });
    return reply.code(result.created ? 201 : 200).send(result);
  });

  app.get('/copilots', {
    schema: {
      querystring: paginatedQuery({
        status: { type: 'string', enum: COPILOT_STATUSES },
        country: COUNTRY_SCHEMA,
        city: { type: 'string', minLength: 1, maxLength: 200 },
        keyword: { type: 'string', minLength: 1, maxLength: 300 }
      })
    }
  }, async (request) => {
    const { limit, offset } = parsePagination(request.query);
    return service.listCopilots({
      status: request.query.status || null,
      country: request.query.country || null,
      city: request.query.city || null,
      keyword: request.query.keyword || null,
      limit,
      offset
    });
  });

  app.get('/copilots/:copilotId', {
    schema: { params: idParams() }
  }, async (request, reply) => {
    try {
      return await service.getCopilotDetail(request.params.copilotId);
    } catch (error) {
      if (error instanceof AppError && error.statusCode === 404) {
        return notFound(reply, error.code, error.message);
      }
      throw error;
    }
  });

  app.patch('/copilots/:copilotId', {
    schema: {
      params: idParams(),
      body: {
        type: 'object',
        additionalProperties: false,
        minProperties: 1,
        properties: {
          name: { type: 'string', minLength: 1, maxLength: 200 },
          keyword: { type: 'string', minLength: 1, maxLength: 300 },
          completionConditions: COMPLETION_CONDITIONS_SCHEMA
        }
      }
    }
  }, async (request) => service.updateCopilot(request.params.copilotId, request.body || {}));

  app.delete('/copilots/:copilotId', {
    schema: { params: idParams() }
  }, async (request) => service.deleteCopilot(request.params.copilotId));

  app.get('/copilots/:copilotId/progress', {
    schema: { params: idParams() }
  }, async (request) => service.getCopilotProgress(request.params.copilotId));

  app.get('/copilots/:copilotId/metrics', {
    schema: { params: idParams() }
  }, async (request) => service.getCopilotMetrics(request.params.copilotId));

  app.get('/copilots/:copilotId/stages', {
    schema: { params: idParams() }
  }, async (request) => service.listCopilotStages(request.params.copilotId));

  app.get('/copilots/:copilotId/leads', {
    schema: {
      params: idParams(),
      querystring: paginatedQuery({
        afterEmailId: { type: 'string', pattern: UUID_PATTERN },
        order: { type: 'string', enum: ['email_id'] }
      })
    }
  }, async (request) => {
    const { limit, offset } = parsePagination(request.query);
    return service.listCopilotLeads(request.params.copilotId, {
      limit,
      offset,
      afterEmailId: request.query.afterEmailId || null,
      order: request.query.order || null
    });
  });

  app.get('/copilots/:copilotId/leads/revision', {
    schema: { params: idParams() }
  }, async (request) => service.getCopilotLeadRevision(request.params.copilotId));

  app.get('/copilots/:copilotId/businesses', {
    schema: { params: idParams(), querystring: paginatedQuery() }
  }, async (request) => {
    const { limit, offset } = parsePagination(request.query);
    return service.listCopilotBusinesses(request.params.copilotId, { limit, offset });
  });

  app.get('/copilots/:copilotId/events', {
    schema: { params: idParams(), querystring: paginatedQuery() }
  }, async (request) => {
    const { limit, offset } = parsePagination(request.query);
    return service.listCopilotEvents(request.params.copilotId, { limit, offset });
  });

  app.get('/copilots/:copilotId/anomalies', {
    schema: { params: idParams(), querystring: paginatedQuery() }
  }, async (request) => {
    const { limit, offset } = parsePagination(request.query);
    return service.listCopilotAnomalies(request.params.copilotId, { limit, offset });
  });

  app.get('/copilots/:copilotId/transitions', {
    schema: { params: idParams(), querystring: paginatedQuery() }
  }, async (request) => {
    const { limit, offset } = parsePagination(request.query);
    return service.listCopilotTransitions(request.params.copilotId, { limit, offset });
  });

  app.post('/copilots/:copilotId/pause', {
    schema: { params: idParams() }
  }, async (request) => service.pauseCopilot(request.params.copilotId));

  app.post('/copilots/:copilotId/resume', {
    schema: { params: idParams() }
  }, async (request) => service.resumeCopilot(request.params.copilotId));

  app.post('/copilots/:copilotId/cancel', {
    schema: { params: idParams() }
  }, async (request) => service.cancelCopilot(request.params.copilotId));

  app.post('/copilots/:copilotId/complete', {
    schema: { params: idParams() }
  }, async (request) => service.completeCopilot(request.params.copilotId, {
    reason: request.body?.reason ?? null
  }));

  app.setNotFoundHandler((request, reply) => {
    reply.code(404).send({
      error: 'ROUTE_NOT_FOUND',
      message: `Route ${request.method} ${request.url} was not found`
    });
  });

  app.setErrorHandler((error, request, reply) => {
    if (error.validation) {
      return reply.code(400).send({
        error: 'VALIDATION_ERROR',
        message: error.message,
        details: error.validation
      });
    }
    if (error instanceof AppError) {
      return reply.code(error.statusCode || 500).send({
        error: error.code || 'M08_ERROR',
        message: error.message,
        details: error.details || null
      });
    }
    if (error.statusCode === 400) {
      return reply.code(400).send({
        error: 'BAD_REQUEST',
        message: error.message
      });
    }
    request.log?.error?.({ err: error }, 'Unhandled copilot scheduler API error');
    return reply.code(error.statusCode && error.statusCode >= 400 ? error.statusCode : 500).send({
      error: 'INTERNAL_ERROR',
      message: error.message
    });
  });

  return app;
}

module.exports = {
  createApp,
  parsePagination,
  UUID_PATTERN
};
