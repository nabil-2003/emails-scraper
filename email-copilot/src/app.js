'use strict';

const Fastify = require('fastify');
const { AppError } = require('./errors');
const { publicConfig } = require('./config');

function createApp({ service, repository, config, logger = true }) {
  const app = Fastify({ logger });

  app.get('/health', async (_request, reply) => {
    try {
      const health = await service.getHealth();
      return reply.code(health.status === 'ok' ? 200 : 503).send(health);
    } catch (error) {
      return reply.code(503).send({ status: 'error', service: 'email-copilot', message: error.message });
    }
  });

  app.get('/metrics', async () => ({
    config: publicConfig(config),
    counts: await repository.metrics()
  }));

  app.get('/copilots', async () => ({ items: await repository.listExternalCopilots() }));

  app.get('/copilots/:externalId', async (request, reply) => {
    const item = await repository.getExternalCopilot(request.params.externalId);
    if (!item) return reply.code(404).send({ error: 'NOT_FOUND', message: 'External Copilot was not found' });
    const children = await repository.listChildren(item.externalId);
    const deliveries = await repository.listBatches(item.externalId);
    return { ...item, children, deliveries };
  });

  app.get('/copilots/:externalId/children', async (request) => ({
    items: await repository.listChildren(request.params.externalId)
  }));

  app.get('/copilots/:externalId/deliveries', async (request) => ({
    batches: await repository.listBatches(request.params.externalId),
    candidates: await repository.listCandidates(request.params.externalId)
  }));

  app.get('/subscriptions', async () => ({ items: await repository.listSubscriptions() }));

  app.get('/anomalies', async (request) => ({
    items: await repository.listAnomalies({
      externalId: request.query.externalId || null,
      limit: Math.min(1000, Math.max(1, Number(request.query.limit) || 100)),
      offset: Math.max(0, Number(request.query.offset) || 0)
    })
  }));

  app.post('/control/tick', async (request) => service.tick({ reason: request.body?.reason || 'manual' }));

  app.setErrorHandler((error, request, reply) => {
    if (error instanceof AppError) {
      return reply.code(error.statusCode || 500).send({
        error: error.code,
        message: error.message,
        details: error.details || null
      });
    }
    request.log?.error?.({ err: error }, 'Unhandled EmailCopilot error');
    return reply.code(500).send({ error: 'INTERNAL_ERROR', message: error.message });
  });

  return app;
}

module.exports = { createApp };
