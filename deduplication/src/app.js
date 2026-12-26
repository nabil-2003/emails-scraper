'use strict';

const Fastify = require('fastify');
const {
  jobToJson,
  businessToJson,
  websiteToJson
} = require('./repository');
const { normalizeCity, normalizeCountryCode } = require('./normalize');

const UUID_PATTERN = '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$';
const UUID_REGEX = new RegExp(UUID_PATTERN);

function parsePagination(query) {
  const limit = Math.min(1000, Math.max(1, Number(query.limit) || 100));
  const offset = Math.max(0, Number(query.offset) || 0);
  return { limit, offset };
}

function createApp({ repository, service, logger = true }) {
  const app = Fastify({ logger });
  const idParams = (name) => ({
    type: 'object',
    required: [name],
    properties: { [name]: { type: 'string', pattern: UUID_PATTERN } }
  });
  const notFound = (reply, code, message) => reply.code(404).send({ error: code, message });
  const badRequest = (reply, code, message) => reply.code(400).send({ error: code, message });

  app.get('/health', async (_request, reply) => {
    try {
      await repository.ping();
      return { status: 'ok', service: 'deduplication' };
    } catch (error) {
      return reply.code(503).send({ status: 'unavailable', service: 'deduplication', error: error.message });
    }
  });

  app.post('/deduplication/jobs', {
    schema: {
      body: {
        type: 'object',
        additionalProperties: false,
        properties: {
          mode: { type: 'string', enum: ['incremental', 'backfill'] },
          idempotencyKey: { type: 'string', minLength: 1, maxLength: 200 },
          batchSize: { type: 'integer', minimum: 1, maximum: 10000 },
          filters: {
            type: 'object',
            additionalProperties: false,
            properties: {
              country: { type: 'string', minLength: 1 },
              city: { type: 'string', minLength: 1 },
              coverageId: { type: 'string', pattern: UUID_PATTERN },
              planId: { type: 'string', pattern: UUID_PATTERN },
              executionId: { type: 'string', pattern: UUID_PATTERN }
            }
          }
        }
      }
    }
  }, async (request, reply) => {
    const body = request.body || {};
    const filters = { ...(body.filters || {}) };
    if (filters.country) {
      const normalized = normalizeCountryCode(filters.country) || filters.country.toUpperCase();
      filters.country = normalized;
    }
    const { job, created } = await service.createJob({
      mode: body.mode,
      idempotencyKey: body.idempotencyKey,
      batchSize: body.batchSize,
      filters
    });
    return reply.code(202).send({ ...jobToJson(job), created });
  });

  app.get('/deduplication/jobs/:jobId', {
    schema: { params: idParams('jobId') }
  }, async (request, reply) => {
    const job = await repository.getJob(request.params.jobId);
    if (!job) return notFound(reply, 'JOB_NOT_FOUND', 'Deduplication job was not found');
    return jobToJson(job);
  });

  app.post('/deduplication/jobs/:jobId/pause', {
    schema: { params: idParams('jobId') }
  }, async (request, reply) => {
    const job = await repository.getJob(request.params.jobId);
    if (!job) return notFound(reply, 'JOB_NOT_FOUND', 'Deduplication job was not found');
    const paused = await service.pauseJob(request.params.jobId);
    if (!paused) {
      return reply.code(409).send({
        error: 'INVALID_JOB_STATE',
        message: `Job in status ${job.status} cannot be paused`
      });
    }
    return { jobId: paused.job_id, status: paused.status };
  });

  app.post('/deduplication/jobs/:jobId/resume', {
    schema: { params: idParams('jobId') }
  }, async (request, reply) => {
    const job = await repository.getJob(request.params.jobId);
    if (!job) return notFound(reply, 'JOB_NOT_FOUND', 'Deduplication job was not found');
    const resumed = await service.resumeJob(request.params.jobId);
    if (!resumed) {
      return reply.code(409).send({
        error: 'INVALID_JOB_STATE',
        message: `Job in status ${job.status} cannot be resumed`
      });
    }
    return { jobId: resumed.job_id, status: resumed.status };
  });

  app.get('/deduplication/jobs/:jobId/metrics', {
    schema: { params: idParams('jobId') }
  }, async (request, reply) => {
    const job = await repository.getJob(request.params.jobId);
    if (!job) return notFound(reply, 'JOB_NOT_FOUND', 'Deduplication job was not found');
    const registrySummary = await repository.getRegistrySummary();
    return {
      jobId: job.job_id,
      status: job.status,
      mode: job.mode,
      filters: job.filters,
      batchSize: job.batch_size,
      checkpoint: job.checkpoint,
      metrics: job.metrics,
      registrySummary,
      startedAt: job.started_at,
      finishedAt: job.finished_at,
      updatedAt: job.updated_at
    };
  });

  app.get('/deduplication/jobs/:jobId/anomalies', {
    schema: {
      params: idParams('jobId'),
      querystring: {
        type: 'object',
        additionalProperties: false,
        properties: {
          limit: { type: 'integer', minimum: 1, maximum: 1000 },
          offset: { type: 'integer', minimum: 0 },
          code: { type: 'string', minLength: 1 }
        }
      }
    }
  }, async (request, reply) => {
    const job = await repository.getJob(request.params.jobId);
    if (!job) return notFound(reply, 'JOB_NOT_FOUND', 'Deduplication job was not found');
    const { limit, offset } = parsePagination(request.query);
    return repository.listAnomalies(request.params.jobId, limit, offset, request.query.code || null);
  });

  app.post('/deduplication/decisions/:decisionId/revert', {
    schema: { params: idParams('decisionId') }
  }, async (request, reply) => {
    const result = await service.revertDecision(request.params.decisionId);
    if (!result) return notFound(reply, 'DECISION_NOT_FOUND', 'Merge decision was not found');
    if (result.error) {
      return reply.code(409).send({
        error: result.error,
        message: 'Merge decision cannot be reverted in its current state'
      });
    }
    return result;
  });

  app.get('/businesses', {
    schema: {
      querystring: {
        type: 'object',
        additionalProperties: false,
        properties: {
          country: { type: 'string', minLength: 1 },
          city: { type: 'string', minLength: 1 },
          coverageId: { type: 'string', pattern: UUID_PATTERN },
          planId: { type: 'string', pattern: UUID_PATTERN },
          q: { type: 'string', minLength: 1 },
          updatedSince: { type: 'string', minLength: 1 },
          limit: { type: 'integer', minimum: 1, maximum: 1000 },
          offset: { type: 'integer', minimum: 0 }
        }
      }
    }
  }, async (request) => {
    const { limit, offset } = parsePagination(request.query);
    const country = request.query.country
      ? (normalizeCountryCode(request.query.country) || request.query.country.toUpperCase())
      : null;
    const city = request.query.city ? normalizeCity(request.query.city) : null;
    return repository.listBusinesses({
      country,
      city,
      coverageId: request.query.coverageId || null,
      planId: request.query.planId || null,
      q: request.query.q || null,
      updatedSince: request.query.updatedSince || null,
      limit,
      offset
    });
  });

  app.get('/businesses/:businessId', {
    schema: { params: idParams('businessId') }
  }, async (request, reply) => {
    const detail = await repository.getBusinessDetail(request.params.businessId);
    if (!detail) return notFound(reply, 'BUSINESS_NOT_FOUND', 'Business was not found');
    return detail;
  });

  app.get('/businesses/:businessId/sources', {
    schema: {
      params: idParams('businessId'),
      querystring: {
        type: 'object',
        additionalProperties: false,
        properties: {
          limit: { type: 'integer', minimum: 1, maximum: 1000 },
          offset: { type: 'integer', minimum: 0 }
        }
      }
    }
  }, async (request, reply) => {
    const { limit, offset } = parsePagination(request.query);
    const result = await repository.getBusinessSources(request.params.businessId, limit, offset);
    if (!result) return notFound(reply, 'BUSINESS_NOT_FOUND', 'Business was not found');
    return result;
  });

  app.get('/businesses/:businessId/matches', {
    schema: {
      params: idParams('businessId'),
      querystring: {
        type: 'object',
        additionalProperties: false,
        properties: {
          limit: { type: 'integer', minimum: 1, maximum: 1000 },
          offset: { type: 'integer', minimum: 0 }
        }
      }
    }
  }, async (request, reply) => {
    const { limit, offset } = parsePagination(request.query);
    const result = await repository.getBusinessMatches(request.params.businessId, limit, offset);
    if (!result) return notFound(reply, 'BUSINESS_NOT_FOUND', 'Business was not found');
    return result;
  });

  app.get('/websites', {
    schema: {
      querystring: {
        type: 'object',
        additionalProperties: false,
        properties: {
          domain: { type: 'string', minLength: 1 },
          limit: { type: 'integer', minimum: 1, maximum: 1000 },
          offset: { type: 'integer', minimum: 0 }
        }
      }
    }
  }, async (request) => {
    const { limit, offset } = parsePagination(request.query);
    return repository.listWebsites({
      domain: request.query.domain ? request.query.domain.toLowerCase().replace(/^www\./, '') : null,
      limit,
      offset
    });
  });

  app.get('/websites/:websiteId/businesses', {
    schema: {
      params: idParams('websiteId'),
      querystring: {
        type: 'object',
        additionalProperties: false,
        properties: {
          limit: { type: 'integer', minimum: 1, maximum: 1000 },
          offset: { type: 'integer', minimum: 0 }
        }
      }
    }
  }, async (request, reply) => {
    const { limit, offset } = parsePagination(request.query);
    const result = await repository.getWebsiteBusinesses(request.params.websiteId, limit, offset);
    if (!result) return notFound(reply, 'WEBSITE_NOT_FOUND', 'Website was not found');
    return result;
  });

  return app;
}

module.exports = { createApp, UUID_PATTERN };
