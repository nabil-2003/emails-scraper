'use strict';

const countries = require('i18n-iso-countries');
const englishNames = countries.getNames('en', { select: 'official' });

function countryNameKey(value) {
  return value
    .normalize('NFKD')
    .replace(/\p{Diacritic}/gu, '')
    .toLowerCase()
    .replace(/[’']/g, '')
    .replace(/[^a-z0-9]+/g, ' ')
    .trim();
}

const nameToAlpha2 = new Map(
  Object.entries(englishNames).map(([code, name]) => [countryNameKey(name), code])
);

const aliases = new Map([
  ['uk', 'GB'],
  ['united kingdom', 'GB'],
  ['usa', 'US'],
  ['united states', 'US'],
  ['united states of america', 'US'],
  ['holland', 'NL'],
  ['the netherlands', 'NL'],
  ['russia', 'RU'],
  ['south korea', 'KR'],
  ['north korea', 'KP'],
  ['turkey', 'TR'],
  ['türkiye', 'TR'],
  ['ivory coast', 'CI'],
  ['czech republic', 'CZ'],
  ['cape verde', 'CV'],
  ['swaziland', 'SZ'],
  ['macedonia', 'MK'],
  ['moldova', 'MD'],
  ['bolivia', 'BO'],
  ['iran', 'IR'],
  ['syria', 'SY'],
  ['tanzania', 'TZ'],
  ['venezuela', 'VE']
]);

function normalizeCountry(input) {
  if (typeof input !== 'string' || input.trim() === '') {
    throw new TypeError('country must be a non-empty country name or ISO 3166-1 code');
  }

  const value = input.trim();
  const upper = value.toUpperCase();
  let alpha2 = null;

  if (/^[A-Z]{2}$/.test(upper) && countries.isValid(upper)) {
    alpha2 = upper;
  } else if (/^[A-Z]{3}$/.test(upper)) {
    alpha2 = countries.alpha3ToAlpha2(upper);
  } else if (/^\d{3}$/.test(value)) {
    alpha2 = countries.numericToAlpha2(value);
  } else {
    const key = countryNameKey(value);
    alpha2 = aliases.get(key) || nameToAlpha2.get(key) || countries.getAlpha2Code(value, 'en');
  }

  if (!alpha2 || !countries.isValid(alpha2)) {
    throw new RangeError(`Unsupported country name or ISO 3166-1 code: "${value}"`);
  }

  return alpha2;
}

module.exports = { normalizeCountry };
