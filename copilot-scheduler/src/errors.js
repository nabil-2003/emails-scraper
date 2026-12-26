'use strict';

class AppError extends Error {
  constructor(message, { code = 'M08_ERROR', statusCode = 500, details = null, retryable = false } = {}) {
    super(message);
    this.name = 'AppError';
    this.code = code;
    this.statusCode = statusCode;
    this.details = details;
    this.retryable = retryable;
  }
}

class ValidationError extends AppError {
  constructor(message, details = null) {
    super(message, { code: 'VALIDATION_ERROR', statusCode: 400, details });
    this.name = 'ValidationError';
  }
}

class NotFoundError extends AppError {
  constructor(message, code = 'NOT_FOUND') {
    super(message, { code, statusCode: 404 });
    this.name = 'NotFoundError';
  }
}

class ConflictError extends AppError {
  constructor(message, code = 'CONFLICT', details = null) {
    super(message, { code, statusCode: 409, details });
    this.name = 'ConflictError';
  }
}

class DependencyError extends AppError {
  constructor(message, {
    code = 'DEPENDENCY_ERROR', statusCode = 502, service = null,
    dependsOnCode = null, details = null, retryable = true, cause = null
  } = {}) {
    super(message, { code, statusCode: 502, details, retryable });
    this.name = 'DependencyError';
    this.service = service;
    this.httpStatusCode = statusCode;
    this.dependsOnCode = dependsOnCode;
    this.cause = cause;
  }
}

function dependencyErrorFromResponse(service, path, response, body) {
  const dependsOnCode = body && typeof body === 'object'
    ? (body.error || body.code || null)
    : null;
  const message = body && typeof body === 'object' && body.message
    ? `${service} ${path}: ${body.message}`
    : `${service} ${path} returned HTTP ${response.status}`;
  return new DependencyError(message, {
    code: `DEPENDENCY_HTTP_${response.status}`,
    statusCode: response.status,
    service,
    dependsOnCode,
    details: body,
    retryable: response.status >= 500 || response.status === 429 || response.status === 409
  });
}

module.exports = {
  AppError,
  ValidationError,
  NotFoundError,
  ConflictError,
  DependencyError,
  dependencyErrorFromResponse
};
