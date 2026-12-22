'use strict';

const countries = require('i18n-iso-countries');

function normalizeCountry(value) {
  if (typeof value !== 'string' || value.trim() === '') {
    throw new TypeError('country must be a non-empty country name or ISO alpha-2 code');
  }
  const input = value.trim();
  const upper = input.toUpperCase();
  let code = null;
  if (/^[A-Z]{2}$/.test(upper) && countries.isValid(upper)) {
    code = upper;
  } else {
    code = countries.getAlpha2Code(input, 'en');
  }
  if (!code || !countries.isValid(code)) {
    throw new RangeError(`Unsupported country name or ISO alpha-2 code: "${input}"`);
  }
  return code;
}

module.exports = { normalizeCountry };
