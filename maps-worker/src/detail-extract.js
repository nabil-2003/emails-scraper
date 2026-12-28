'use strict';

const { createHash } = require('node:crypto');
const cheerio = require('cheerio');
const {
  extractPhoneNumber,
  extractPlaceId,
  normalizeLabel,
  normalizeText
} = require('./browser');

const RELIABLE_PLACE_ID = /^(?:0x[0-9a-f]+:0x[0-9a-f]+|ChIJ[A-Za-z0-9_-]{8,})$/i;

function foldName(value) {
  const text = normalizeText(value);
  return text ? text.normalize('NFKC').toLowerCase() : '';
}

function reliablePlaceId(value) {
  if (!value || !RELIABLE_PLACE_ID.test(String(value))) return null;
  return /^0x/i.test(value) ? String(value).toLowerCase() : String(value);
}

function stableMapsUrl(value) {
  try {
    const url = new URL(value);
    url.hash = '';
    return `${url.hostname}${url.pathname}`;
  } catch {
    return String(value || '');
  }
}

function detailIdentity(business) {
  const placeId = reliablePlaceId(business.placeId);
  if (placeId) {
    return { identityKey: `place:${placeId}`, placeId, placeIdReliable: true };
  }
  const name = foldName(business.companyName);
  const url = stableMapsUrl(business.googleMapsUrl);
  const digest = createHash('sha256').update(`${name}|${url}`).digest('hex');
  return {
    identityKey: `fallback:${digest}`,
    placeId: business.placeId || null,
    placeIdReliable: false
  };
}

function unwrapWebsite(value) {
  if (!value) return null;
  let url;
  try {
    url = new URL(String(value), 'https://www.google.com');
  } catch {
    return null;
  }
  if (!['http:', 'https:'].includes(url.protocol)) return null;
  const redirected = url.searchParams.get('q') || url.searchParams.get('url');
  if (/(^|\.)google\./i.test(url.hostname) && redirected) return unwrapWebsite(redirected);
  if (/(^|\.)google\./i.test(url.hostname) || /(^|\.)googleusercontent\.com$/i.test(url.hostname)) {
    return null;
  }
  url.hash = '';
  return url.toString();
}

function extractDetailFromHtml(html, pageUrl, { htmlTruncated = false } = {}) {
  const $ = cheerio.load(String(html || ''));
  const heading = normalizeText($('h1').first().text());
  const website = unwrapWebsite($('a[data-item-id="authority"]').attr('href'));
  const phoneNode = $('[data-item-id^="phone:"]').first();
  const phone = extractPhoneNumber(phoneNode.attr('href') || phoneNode.attr('aria-label') || phoneNode.text());
  const addressNode = $('[data-item-id="address"]').first();
  const address = normalizeLabel(addressNode.attr('aria-label') || addressNode.text(), 'address');
  const categoryNode = $('[data-item-id="category"], button[aria-label^="Category"], button[jsaction*="category"]').first();
  const category = normalizeLabel(categoryNode.attr('aria-label') || categoryNode.text(), 'category');
  const body = ($('body').text() || '').slice(0, 8000).toLowerCase();
  const restricted = /unusual traffic|captcha|robot check|verify you are|automated queries|access denied/.test(body);
  const loading = Boolean($('[role="progressbar"]').length) && !heading;
  return {
    heading,
    website,
    phoneNumber: phone,
    address,
    businessCategory: category,
    placeId: extractPlaceId(pageUrl || '') || null,
    restricted,
    restriction: restricted
      ? (/captcha|robot check|verify you are/.test(body) ? 'captcha' : 'unusual_traffic')
      : null,
    loading,
    htmlTruncated
  };
}

function namesCompatible(expected, observed) {
  const left = foldName(expected);
  const right = foldName(observed);
  if (!left || !right) return false;
  return left === right || left.includes(right) || right.includes(left);
}

function verifyDetailIdentity(expected, observed) {
  if (!observed?.heading || observed.loading) return { ok: false, reason: 'incomplete' };
  if (observed.restricted) return { ok: false, reason: 'blocked' };
  const expectedId = reliablePlaceId(expected.placeId);
  const observedId = reliablePlaceId(observed.placeId);
  if (expectedId && observedId && expectedId !== observedId) {
    return { ok: false, reason: 'identity_mismatch' };
  }
  if (expectedId && observedId && expectedId === observedId) return { ok: true, reason: 'place_id' };
  if (namesCompatible(expected.companyName, observed.heading)) return { ok: true, reason: 'name' };
  return { ok: false, reason: 'identity_mismatch' };
}

function classifyDetailInspection(extracted, identity) {
  if (extracted?.restricted || identity?.reason === 'blocked') {
    return { status: 'blocked', failureReason: extracted?.restriction || 'provider_restriction', websiteAbsent: false };
  }
  if (!identity?.ok && identity?.reason === 'incomplete') {
    return { status: 'retry_pending', failureReason: 'incomplete', websiteAbsent: false };
  }
  if (extracted?.htmlTruncated && !extracted.website) {
    return { status: 'retry_pending', failureReason: 'incomplete', websiteAbsent: false };
  }
  if (!identity?.ok) {
    return { status: 'failed', failureReason: 'identity_mismatch', websiteAbsent: false };
  }
  if (extracted.website) return { status: 'website_found', failureReason: null, websiteAbsent: false };
  return { status: 'website_absent', failureReason: null, websiteAbsent: true };
}

function classifyTransportFailure(kind) {
  if (kind === 'timeout' || kind === 'navigation_failure' || kind === 'incomplete') {
    return { status: 'retry_pending', failureReason: kind, websiteAbsent: false };
  }
  if (kind === 'blocked') return { status: 'blocked', failureReason: 'provider_restriction', websiteAbsent: false };
  return { status: 'retry_pending', failureReason: kind || 'navigation_failure', websiteAbsent: false };
}

function mergeMissingFields(existing = {}, incoming = {}) {
  const next = { ...existing };
  for (const key of ['website', 'phoneNumber', 'address', 'businessCategory']) {
    if (!next[key] && incoming[key]) next[key] = incoming[key];
  }
  return next;
}

function retryDelayMs(attempts, config) {
  const base = Math.max(0, Number(config.detailRetryBaseMs) || 0);
  const cap = Math.max(base, Number(config.detailMaxRetryDelayMs) || base);
  return Math.min(cap, base * (2 ** Math.max(0, attempts - 1)));
}

module.exports = {
  RELIABLE_PLACE_ID,
  foldName,
  reliablePlaceId,
  detailIdentity,
  unwrapWebsite,
  extractDetailFromHtml,
  verifyDetailIdentity,
  classifyDetailInspection,
  classifyTransportFailure,
  mergeMissingFields,
  retryDelayMs
};
