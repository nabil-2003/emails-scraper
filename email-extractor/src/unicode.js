'use strict';

const HIGH_SURROGATE = /[\uD800-\uDBFF]/;
const LOW_SURROGATE = /[\uDC00-\uDFFF]/;

// JavaScript strings are UTF-16. String.prototype.slice cuts code units, so a
// limit can keep a high surrogate and drop its low pair (or the reverse).
// PostgreSQL jsonb rejects that with 22P02. Valid pairs and BMP text stay.
function sanitizeUnicode(value) {
  if (typeof value !== 'string' || value.length === 0) return value;
  let out = '';
  for (let index = 0; index < value.length; index += 1) {
    const code = value.charCodeAt(index);
    if (code === 0) continue;
    if (code >= 0xD800 && code <= 0xDBFF) {
      const next = value.charCodeAt(index + 1);
      if (next >= 0xDC00 && next <= 0xDFFF) {
        out += value[index] + value[index + 1];
        index += 1;
      }
      continue;
    }
    if (code >= 0xDC00 && code <= 0xDFFF) continue;
    out += value[index];
  }
  return out;
}

function truncateUnicode(value, maxUnits) {
  const text = sanitizeUnicode(typeof value === 'string' ? value : String(value ?? ''));
  if (!Number.isInteger(maxUnits) || maxUnits <= 0) return '';
  if (text.length <= maxUnits) return text;
  let end = maxUnits;
  const tail = text.charCodeAt(end - 1);
  if (tail >= 0xD800 && tail <= 0xDBFF) end -= 1;
  return text.slice(0, end);
}

function sanitizeJson(value) {
  if (typeof value === 'string') return sanitizeUnicode(value);
  if (Array.isArray(value)) return value.map((item) => sanitizeJson(item));
  if (value && typeof value === 'object' && !(value instanceof Date)) {
    const out = {};
    for (const [key, item] of Object.entries(value)) {
      out[sanitizeUnicode(key)] = sanitizeJson(item);
    }
    return out;
  }
  return value;
}

function pgJson(value) {
  return JSON.stringify(sanitizeJson(value));
}

function pgText(value) {
  return typeof value === 'string' ? sanitizeUnicode(value) : value;
}

function hasUnpairedSurrogate(value) {
  if (typeof value !== 'string') return false;
  for (let index = 0; index < value.length; index += 1) {
    const code = value.charCodeAt(index);
    if (code >= 0xD800 && code <= 0xDBFF) {
      const next = value.charCodeAt(index + 1);
      if (!(next >= 0xDC00 && next <= 0xDFFF)) return true;
      index += 1;
      continue;
    }
    if (code >= 0xDC00 && code <= 0xDFFF) return true;
  }
  return false;
}

function isUnicodeDataError(error) {
  const code = error?.code;
  const message = String(error?.message || '');
  return code === '22P02' || code === '22021' ||
    /surrogate|invalid input syntax for type json|invalid byte sequence/i.test(message);
}

module.exports = {
  HIGH_SURROGATE,
  LOW_SURROGATE,
  sanitizeUnicode,
  truncateUnicode,
  sanitizeJson,
  pgJson,
  pgText,
  hasUnpairedSurrogate,
  isUnicodeDataError
};
