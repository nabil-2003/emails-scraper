'use strict';

const Fastify = require('fastify');
const { normalizeCountry } = require('./country');
const { GeoNamesError, GeoNamesQuotaWaitError } = require('./geonames');

function createApp({ repository, service, config, logger = true }) {
  const app = Fastify({
    logger,
    ajv: { customOptions: { removeAdditional: false } }
  });

  app.get('/health', async (_request, reply) => {
    const checks = {
      database: 'ok',
      geonamesCredentials: config.geonamesUsername ? 'configured' : 'missing'
    };
    try {
      await repository.ping();
    } catch (error) {
      checks.database = 'unavailable';
      app.log.error({ error }, 'Health check database query failed');
    }
    const healthy = checks.database === 'ok' && checks.geonamesCredentials === 'configured';
    return reply.code(healthy ? 200 : 503).send({
      status: healthy ? 'ok' : 'unavailable',
      checks
    });
  });

  app.get('/quota', async (request, reply) => {
    try {
      return await service.getQuotaStatus();
    } catch (error) {
      request.log.error({ err: error }, 'GeoNames quota status unavailable');
      return reply.code(503).send({
        error: 'QUOTA_STATUS_UNAVAILABLE',
        message: 'GeoNames quota status is unavailable'
      });
    }
  });

  app.post('/discover', {
    schema: {
      body: {
        type: 'object',
        additionalProperties: false,
        required: ['country'],
        properties: {
          country: { type: 'string', minLength: 1 },
          refresh: { type: 'boolean', default: false }
        }
      }
    }
  }, async (request, reply) => {
    let result;
    try {
      result = await service.discover(request.body);
    } catch (error) {
      if (error instanceof TypeError || error instanceof RangeError) {
        return reply.code(400).send({ error: 'INVALID_COUNTRY', message: error.message });
      }
      throw error;
    }
    const statusCode = ['complete', 'complete_with_anomalies'].includes(result.status)
      ? 200
      : 202;
    return reply.code(statusCode).send(result);
  });

  app.post('/discover/city', {
    schema: {
      body: {
        type: 'object',
        additionalProperties: false,
        required: ['city'],
        properties: {
          city: { type: 'string', minLength: 1 },
          country: { type: 'string', minLength: 1 }
        }
      }
    }
  }, async (request, reply) => {
    try {
      const result = await service.discoverCity(request.body);
      if (result.status === 'waiting_quota') {
        return reply.code(503).send(result);
      }
      if (['queued', 'running'].includes(result.status)) {
        return reply.code(202).send(result);
      }
      return reply.code(result.status === 'not_found' ? 404 : 200).send(result);
    } catch (error) {
      if (error instanceof TypeError || error instanceof RangeError) {
        return reply.code(400).send({
          error: error instanceof RangeError ? 'INVALID_COUNTRY' : 'INVALID_CITY_REQUEST',
          message: error.message
        });
      }
      if (error instanceof GeoNamesError) {
        const statusCode = error.code === 'PROVIDER_QUOTA_EXCEEDED' ? 503 : 502;
        return reply.code(statusCode).send({
          error: error.code,
          message: error.message,
          providerCode: error.providerCode,
          ...(error.quotaPeriod ? { quotaPeriod: error.quotaPeriod } : {})
        });
      }
      if (error instanceof GeoNamesQuotaWaitError) {
        return reply.code(503).send({
          error: error.code,
          message: error.message,
          limitingWindow: error.limitingWindow,
          retryAt: error.retryAt,
          serverTime: error.serverTime,
          hourly: error.hourly,
          daily: error.daily
        });
      }
      throw error;
    }
  });

  app.get('/discover/city/:jobId/status', {
    schema: {
      params: {
        type: 'object',
        required: ['jobId'],
        properties: {
          jobId: {
            type: 'string',
            pattern: '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
          }
        }
      }
    }
  }, async (request, reply) => {
    const status = await service.getCityStatus(request.params.jobId);
    if (!status) {
      return reply.code(404).send({
        error: 'CITY_JOB_NOT_FOUND',
        message: `No city discovery job exists with id ${request.params.jobId}`
      });
    }
    return status;
  });

  app.get('/discover/:jobId/status', {
    schema: {
      params: {
        type: 'object',
        required: ['jobId'],
        properties: {
          jobId: {
            type: 'string',
            pattern: '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
          }
        }
      }
    }
  }, async (request, reply) => {
    const status = await service.getStatus(request.params.jobId);
    if (!status) {
      return reply.code(404).send({
        error: 'JOB_NOT_FOUND',
        message: `No discovery job exists with id ${request.params.jobId}`
      });
    }
    return status;
  });

  app.get('/discover/:jobId/places', {
    schema: paginationSchema({
      params: {
        type: 'object',
        required: ['jobId'],
        properties: {
          jobId: {
            type: 'string',
            pattern: '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
          }
        }
      },
    })
  }, async (request, reply) => {
    const { limit = 100, offset = 0 } = request.query;
    const result = await service.getPlaces(request.params.jobId, limit, offset);
    if (!result) {
      return reply.code(404).send({
        error: 'JOB_NOT_FOUND',
        message: `No discovery job exists with id ${request.params.jobId}`
      });
    }
    return result;
  });

  app.get('/countries/:countryCode/places', {
    schema: paginationSchema({
      params: {
        type: 'object',
        required: ['countryCode'],
        properties: {
          countryCode: { type: 'string', pattern: '^[a-zA-Z]{2}$' }
        }
      }
    })
  }, async (request, reply) => {
    let countryCode;
    try {
      countryCode = normalizeCountry(request.params.countryCode);
    } catch (error) {
      return reply.code(400).send({ error: 'INVALID_COUNTRY', message: error.message });
    }
    const { limit = 100, offset = 0 } = request.query;
    const result = await service.getPublishedPlaces(countryCode, limit, offset);
    if (!result) {
      return reply.code(404).send({
        error: 'DATASET_NOT_FOUND',
        message: `No published geographic dataset exists for ${countryCode}`
      });
    }
    return result;
  });

  app.get('/discover/:jobId/anomalies', {
    schema: paginationSchema({
      params: {
        type: 'object',
        required: ['jobId'],
        properties: {
          jobId: {
            type: 'string',
            pattern: '^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$'
          }
        }
      }
    })
  }, async (request, reply) => {
    const job = await service.getStatus(request.params.jobId);
    if (!job) {
      return reply.code(404).send({
        error: 'JOB_NOT_FOUND',
        message: `No discovery job exists with id ${request.params.jobId}`
      });
    }
    const { limit = 100, offset = 0 } = request.query;
    return {
      jobId: request.params.jobId,
      limit,
      offset,
      anomalies: await service.getAnomalies(request.params.jobId, limit, offset)
    };
  });

  app.setErrorHandler((error, request, reply) => {
    request.log.error({ err: error }, 'Request failed');
    if (error.validation) {
      return reply.code(400).send({
        error: 'INVALID_REQUEST',
        message: error.message
      });
    }
    return reply.code(500).send({
      error: 'INTERNAL_ERROR',
      message: 'The request could not be completed'
    });
  });

  return app;
}

function paginationSchema(params) {
  return {
    params: params.params,
    querystring: {
      type: 'object',
      additionalProperties: false,
      properties: {
        limit: { type: 'integer', minimum: 1, maximum: 1000, default: 100 },
        offset: { type: 'integer', minimum: 0, default: 0 }
      }
    }
  };
}

module.exports = { createApp };
