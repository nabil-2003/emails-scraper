'use strict';

const Fastify = require('fastify');
const { jobToJson } = require('./repository');

const UUID_PATTERN = '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$';

const VALIDATION_STATUSES = [
  'pending', 'syntax_valid', 'domain_valid', 'invalid_syntax', 'invalid_domain',
  'no_mail_route', 'null_mx', 'temporary_failure'
];
const ASSOCIATION_STATUSES = ['confirmed', 'likely', 'uncertain', 'rejected'];
const ROLES = ['professional_generic', 'professional_specific', 'personal', 'technical', 'no_reply'];
const TASK_STATUSES = ['pending', 'running', 'completed', 'failed', 'deferred', 'skipped'];

function parsePagination(query) {
  const limit = Math.min(1000, Math.max(1, Number(query.limit) || 100));
  const offset = Math.max(0, Number(query.offset) || 0);
  return { limit, offset };
}

function parseBooleanQuery(value) {
  if (value === undefined || value === null || value === '') return null;
  if (value === true || value === 'true' || value === '1') return true;
  if (value === false || value === 'false' || value === '0') return false;
  return null;
}

function createApp({ repository, service, logger = true }) {
  const app = Fastify({ logger });
  const idParams = (name) => ({
    type: 'object',
    required: [name],
    properties: { [name]: { type: 'string', pattern: UUID_PATTERN } }
  });
  const notFound = (reply, code, message) => reply.code(404).send({ error: code, message });

  app.get('/health', async (_request, reply) => {
    try {
      await repository.ping();
      return {
        status: 'ok',
        service: 'email-extractor',
        workerId: service.config.workerId,
        algorithmVersion: service.config.algorithmVersion
      };
    } catch (error) {
      return reply.code(503).send({
        status: 'unavailable',
        service: 'email-extractor',
        error: error.message
      });
    }
  });

  app.post('/extraction/jobs', {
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
              country: { type: 'string', minLength: 1, maxLength: 100 },
              city: { type: 'string', minLength: 1, maxLength: 200 },
              businessId: { type: 'string', pattern: UUID_PATTERN },
              businessIds: { type: 'array', minItems: 1, uniqueItems: true, items: { type: 'string', pattern: UUID_PATTERN } },
              websiteId: { type: 'string', pattern: UUID_PATTERN },
              sourceSessionId: { type: 'string', pattern: UUID_PATTERN },
              planId: { type: 'string', pattern: UUID_PATTERN },
              domain: { type: 'string', minLength: 1, maxLength: 300 },
              includeSocial: { type: 'boolean' },
              refresh: { type: 'boolean' }
            }
          }
        }
      }
    }
  }, async (request, reply) => {
    const body = request.body || {};
    const headerKey = request.headers['idempotency-key'];
    const idempotencyKey = body.idempotencyKey ||
      (typeof headerKey === 'string' && headerKey.trim() ? headerKey.trim().slice(0, 200) : null);
    const filters = { ...(body.filters || {}) };
    if (filters.includeSocial === undefined) filters.includeSocial = service.config.includeSocial;
    const { job, created, websiteCount } = await service.createJob({
      mode: body.mode || 'incremental',
      idempotencyKey,
      batchSize: body.batchSize,
      filters
    });
    return reply.code(202).send({
      ...jobToJson(job),
      created,
      websiteCount
    });
  });

  app.get('/extraction/jobs/:jobId', {
    schema: { params: idParams('jobId') }
  }, async (request, reply) => {
    const job = await service.getJobStatus(request.params.jobId);
    if (!job) return notFound(reply, 'JOB_NOT_FOUND', 'Extraction job was not found');
    return job;
  });

  app.post('/extraction/jobs/:jobId/retry-website-dns', {
    schema: { params: idParams('jobId') }
  }, async (request, reply) => {
    const original = await repository.getJob(request.params.jobId);
    if (!original) return notFound(reply, 'JOB_NOT_FOUND', 'Extraction job was not found');
    if (original.status !== 'completed') {
      return reply.code(409).send({ error: 'INVALID_JOB_STATE', message: 'Source job must be completed' });
    }
    const result = await service.createWebsiteDnsRetryJob(request.params.jobId);
    return reply.code(202).send({ ...jobToJson(result.job), created: result.created, websiteCount: result.websiteCount });
  });

  app.get('/extraction/jobs/:jobId/metrics', {
    schema: { params: idParams('jobId') }
  }, async (request, reply) => {
    const job = await service.getJobStatus(request.params.jobId);
    if (!job) return notFound(reply, 'JOB_NOT_FOUND', 'Extraction job was not found');
    const registrySummary = await repository.getRegistrySummary();
    return {
      jobId: job.jobId,
      status: job.status,
      mode: job.mode,
      filters: job.filters,
      batchSize: job.batchSize,
      checkpoint: job.checkpoint,
      metrics: job.metrics,
      liveMetrics: job.liveMetrics,
      registrySummary,
      pools: job.pools,
      startedAt: job.startedAt,
      finishedAt: job.finishedAt,
      updatedAt: job.updatedAt
    };
  });

  app.get('/extraction/jobs/:jobId/anomalies', {
    schema: {
      params: idParams('jobId'),
      querystring: {
        type: 'object',
        properties: {
          code: { type: 'string' },
          limit: { type: 'integer', minimum: 1, maximum: 1000 },
          offset: { type: 'integer', minimum: 0 }
        }
      }
    }
  }, async (request, reply) => {
    const job = await repository.getJob(request.params.jobId);
    if (!job) return notFound(reply, 'JOB_NOT_FOUND', 'Extraction job was not found');
    const { limit, offset } = parsePagination(request.query);
    return repository.listAnomalies({
      jobId: request.params.jobId,
      code: request.query.code || null,
      limit,
      offset
    });
  });

  app.post('/extraction/jobs/:jobId/pause', {
    schema: { params: idParams('jobId') }
  }, async (request, reply) => {
    const job = await repository.getJob(request.params.jobId);
    if (!job) return notFound(reply, 'JOB_NOT_FOUND', 'Extraction job was not found');
    const paused = await service.pauseJob(request.params.jobId);
    if (!paused) {
      return reply.code(409).send({
        error: 'INVALID_JOB_STATE',
        message: `Job in status ${job.status} cannot be paused`
      });
    }
    return { jobId: paused.job_id, status: paused.status };
  });

  app.post('/extraction/jobs/:jobId/resume', {
    schema: { params: idParams('jobId') }
  }, async (request, reply) => {
    const job = await repository.getJob(request.params.jobId);
    if (!job) return notFound(reply, 'JOB_NOT_FOUND', 'Extraction job was not found');
    const resumed = await service.resumeJob(request.params.jobId);
    if (!resumed) {
      return reply.code(409).send({
        error: 'INVALID_JOB_STATE',
        message: `Job in status ${job.status} cannot be resumed`
      });
    }
    return { jobId: resumed.job_id, status: resumed.status };
  });

  app.get('/extraction/jobs', {
    schema: {
      querystring: {
        type: 'object',
        properties: {
          status: { type: 'string', enum: ['queued', 'running', 'paused', 'completed', 'failed'] },
          limit: { type: 'integer', minimum: 1, maximum: 1000 },
          offset: { type: 'integer', minimum: 0 }
        }
      }
    }
  }, async (request) => {
    const { limit, offset } = parsePagination(request.query);
    return repository.listJobs({
      status: request.query.status || null,
      limit,
      offset
    });
  });

  app.get('/metrics', async () => {
    const serviceMetrics = await repository.getServiceMetrics();
    return {
      service: 'email-extractor',
      algorithmVersion: service.config.algorithmVersion,
      workerId: service.config.workerId,
      serviceMetrics,
      pools: service.getPoolSnapshots(),
      serviceStats: service.stats,
      limits: {
        httpConcurrency: service.config.httpConcurrency,
        browserConcurrency: service.config.browserConcurrency,
        dnsConcurrency: service.config.dnsConcurrency,
        domainConcurrency: service.config.domainConcurrency,
        maxPagesPerWebsite: service.config.maxPagesPerWebsite,
        maxDepth: service.config.maxDepth,
        maxResponseBytes: service.config.maxResponseBytes,
        cacheFreshnessHours: service.config.cacheFreshnessHours
      }
    };
  });

  app.get('/websites', {
    schema: {
      querystring: {
        type: 'object',
        properties: {
          country: { type: 'string' },
          city: { type: 'string' },
          domain: { type: 'string' },
          websiteId: { type: 'string', pattern: UUID_PATTERN },
          sourceSessionId: { type: 'string', pattern: UUID_PATTERN },
          planId: { type: 'string', pattern: UUID_PATTERN },
          extractionStatus: { type: 'string' },
          taskStatus: { type: 'string', enum: TASK_STATUSES },
          isSocial: { type: 'string' },
          limit: { type: 'integer', minimum: 1, maximum: 1000 },
          offset: { type: 'integer', minimum: 0 }
        }
      }
    }
  }, async (request) => {
    const { limit, offset } = parsePagination(request.query);
    return repository.listWebsites({
      country: request.query.country || null,
      city: request.query.city || null,
      domain: request.query.domain || null,
      websiteId: request.query.websiteId || null,
      sourceSessionId: request.query.sourceSessionId || null,
      planId: request.query.planId || null,
      extractionStatus: request.query.extractionStatus || null,
      taskStatus: request.query.taskStatus || null,
      isSocial: parseBooleanQuery(request.query.isSocial),
      limit,
      offset
    });
  });

  app.get('/anomalies', {
    schema: {
      querystring: {
        type: 'object',
        properties: {
          jobId: { type: 'string', pattern: UUID_PATTERN },
          websiteId: { type: 'string', pattern: UUID_PATTERN },
          code: { type: 'string' },
          limit: { type: 'integer', minimum: 1, maximum: 1000 },
          offset: { type: 'integer', minimum: 0 }
        }
      }
    }
  }, async (request) => {
    const { limit, offset } = parsePagination(request.query);
    return repository.listAnomalies({
      jobId: request.query.jobId || null,
      websiteId: request.query.websiteId || null,
      code: request.query.code || null,
      limit,
      offset
    });
  });

  app.get('/emails', {
    schema: {
      querystring: {
        type: 'object',
        properties: {
          country: { type: 'string' },
          city: { type: 'string' },
          businessId: { type: 'string', pattern: UUID_PATTERN },
          websiteId: { type: 'string', pattern: UUID_PATTERN },
          sourceSessionId: { type: 'string', pattern: UUID_PATTERN },
          planId: { type: 'string', pattern: UUID_PATTERN },
          validationStatus: { type: 'string', enum: VALIDATION_STATUSES },
          jobId: { type: 'string', pattern: UUID_PATTERN },
          role: { type: 'string', enum: ROLES },
          associationStatus: { type: 'string', enum: ASSOCIATION_STATUSES },
          q: { type: 'string' },
          limit: { type: 'integer', minimum: 1, maximum: 1000 },
          offset: { type: 'integer', minimum: 0 }
        }
      }
    }
  }, async (request) => {
    const { limit, offset } = parsePagination(request.query);
    return repository.listEmails({
      country: request.query.country || null,
      city: request.query.city || null,
      businessId: request.query.businessId || null,
      websiteId: request.query.websiteId || null,
      sourceSessionId: request.query.sourceSessionId || null,
      planId: request.query.planId || null,
      validationStatus: request.query.validationStatus || null,
      jobId: request.query.jobId || null,
      role: request.query.role || null,
      associationStatus: request.query.associationStatus || null,
      q: request.query.q || null,
      limit,
      offset
    });
  });

  app.get('/emails/:emailId', {
    schema: { params: idParams('emailId') }
  }, async (request, reply) => {
    const email = await repository.getEmailDetail(request.params.emailId);
    if (!email) return notFound(reply, 'EMAIL_NOT_FOUND', 'Email was not found');
    return email;
  });

  app.get('/businesses/:businessId/emails', {
    schema: {
      params: idParams('businessId'),
      querystring: {
        type: 'object',
        properties: {
          status: { type: 'string', enum: ASSOCIATION_STATUSES },
          limit: { type: 'integer', minimum: 1, maximum: 1000 },
          offset: { type: 'integer', minimum: 0 }
        }
      }
    }
  }, async (request, reply) => {
    const { limit, offset } = parsePagination(request.query);
    const result = await repository.listBusinessEmails(request.params.businessId, {
      status: request.query.status || null,
      limit,
      offset
    });
    if (!result) return notFound(reply, 'BUSINESS_NOT_FOUND', 'Active business was not found');
    return result;
  });

  app.get('/websites/:websiteId/emails', {
    schema: {
      params: idParams('websiteId'),
      querystring: {
        type: 'object',
        properties: {
          limit: { type: 'integer', minimum: 1, maximum: 1000 },
          offset: { type: 'integer', minimum: 0 }
        }
      }
    }
  }, async (request, reply) => {
    const { limit, offset } = parsePagination(request.query);
    const result = await repository.listWebsiteEmails(request.params.websiteId, { limit, offset });
    if (!result) return notFound(reply, 'WEBSITE_NOT_FOUND', 'Website was not found');
    return result;
  });

  app.get('/leads', {
    schema: {
      querystring: {
        type: 'object',
        properties: {
          country: { type: 'string' },
          city: { type: 'string' },
          businessId: { type: 'string', pattern: UUID_PATTERN },
          websiteId: { type: 'string', pattern: UUID_PATTERN },
          sourceSessionId: { type: 'string', pattern: UUID_PATTERN },
          planId: { type: 'string', pattern: UUID_PATTERN },
          jobId: { type: 'string', pattern: UUID_PATTERN },
          validationStatus: { type: 'string' },
          minScore: { type: 'number' },
          limit: { type: 'integer', minimum: 1, maximum: 1000 },
          offset: { type: 'integer', minimum: 0 }
        }
      }
    }
  }, async (request) => {
    const { limit, offset } = parsePagination(request.query);
    return repository.listLeads({
      country: request.query.country || null,
      city: request.query.city || null,
      businessId: request.query.businessId || null,
      websiteId: request.query.websiteId || null,
      sourceSessionId: request.query.sourceSessionId || null,
      planId: request.query.planId || null,
      jobId: request.query.jobId || null,
      validationStatus: request.query.validationStatus || 'domain_valid',
      minScore: request.query.minScore ?? null,
      limit,
      offset
    });
  });

  app.setErrorHandler((error, _request, reply) => {
    if (error.validation) {
      return reply.code(400).send({
        error: 'VALIDATION_ERROR',
        message: error.message,
        details: error.validation
      });
    }
    app.log.error(error);
    return reply.code(error.statusCode && error.statusCode >= 400 ? error.statusCode : 500).send({
      error: 'INTERNAL_ERROR',
      message: error.message
    });
  });

  return app;
}

module.exports = { createApp, parsePagination };
