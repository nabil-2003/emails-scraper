'use strict';

class AppError extends Error {
  constructor(message, { code = 'M09_ERROR', statusCode = 500, details = null, retryable = false } = {}) {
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

class DependencyError extends AppError {
  constructor(message, { code = 'DEPENDENCY_ERROR', statusCode = 502, retryable = true, details = null } = {}) {
    super(message, { code, statusCode, details, retryable });
    this.name = 'DependencyError';
  }
}

module.exports = { AppError, ValidationError, NotFoundError, DependencyError };
