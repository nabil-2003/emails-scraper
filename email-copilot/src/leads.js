'use strict';

function clean(value) {
  if (typeof value !== 'string') return null;
  const trimmed = value.trim();
  return trimmed || null;
}

function normalizeEmail(email) {
  return String(email || '').trim().toLowerCase();
}

function companyKey(companyName) {
  return String(companyName || '').trim().toLowerCase().replace(/\s+/g, ' ');
}

function dedupeKey({ email, companyName, businessId }) {
  const normalized = normalizeEmail(email);
  if (!normalized) return null;
  if (businessId) return `business:${businessId}|email:${normalized}`;
  const company = companyKey(companyName);
  if (!company) return null;
  return `company:${company}|email:${normalized}`;
}

function readEmail(lead) {
  return clean(lead?.email) || clean(lead?.preferredEmail?.email) || clean(lead?.normalizedEmail);
}

function readCompany(lead) {
  return clean(lead?.companyName) || clean(lead?.canonicalName);
}

function deliveryPayload(lead, sourceQuery) {
  const companyName = readCompany(lead);
  const email = readEmail(lead);
  if (!companyName || !email) return null;
  const payload = { companyName, email };
  const website = clean(lead?.websiteUrl) || clean(lead?.website?.normalizedUrl) ||
    (typeof lead?.website === 'string' ? clean(lead.website) : null);
  const phone = clean(lead?.phone) || clean(lead?.phonePrimary);
  const address = clean(lead?.address);
  const placeId = clean(lead?.placeId) || clean(lead?.placeIdPrimary);
  if (website) payload.website = website;
  if (phone) payload.phone = phone;
  if (address) payload.address = address;
  if (placeId) payload.placeId = placeId;
  const query = clean(sourceQuery);
  if (query) payload.sourceQuery = query;
  return payload;
}

function enrichPayload(payload, business) {
  if (!payload || !business) return payload;
  const next = { ...payload };
  const phone = clean(business.phone) || clean(business.phonePrimary);
  const address = clean(business.address);
  const placeId = clean(business.placeId) || clean(business.placeIdPrimary);
  const website = clean(business.websiteUrl) || clean(business.websiteUrlPrimary);
  if (!next.phone && phone) next.phone = phone;
  if (!next.address && address) next.address = address;
  if (!next.placeId && placeId) next.placeId = placeId;
  if (!next.website && website) next.website = website;
  return next;
}

function chunk(items, size) {
  const limit = Math.min(100, Math.max(1, Number(size) || 1));
  const batches = [];
  for (let index = 0; index < items.length; index += limit) {
    batches.push(items.slice(index, index + limit));
  }
  return batches;
}

function acknowledgement(submittedCount, response) {
  const imported = response?.imported;
  const duplicates = response?.duplicates;
  const quotaRejected = response?.quotaRejected === undefined ? 0 : response.quotaRejected;
  if (!Number.isInteger(imported) || !Number.isInteger(duplicates) || !Number.isInteger(quotaRejected) ||
      imported < 0 || duplicates < 0 || quotaRejected < 0) {
    return { accounted: false, reason: 'ambiguous_response', imported: null, duplicates: null, quotaRejected: null };
  }
  if (imported + duplicates + quotaRejected !== submittedCount) {
    return { accounted: false, reason: 'partial_response', imported, duplicates, quotaRejected };
  }
  const quotaExhausted = Boolean(response?.quotaExhausted || quotaRejected > 0);
  const result = {
    accounted: true,
    reason: quotaExhausted ? 'quota_exhausted' : 'acknowledged',
    imported,
    duplicates
  };
  if (response?.quotaRejected !== undefined || quotaExhausted) {
    result.quotaRejected = quotaRejected;
    result.quotaExhausted = quotaExhausted;
    if (Number.isInteger(response?.quotaLimit)) result.quotaLimit = response.quotaLimit;
    if (Number.isInteger(response?.quotaRemaining)) result.quotaRemaining = response.quotaRemaining;
  }
  return result;
}

module.exports = {
  normalizeEmail,
  dedupeKey,
  deliveryPayload,
  enrichPayload,
  chunk,
  acknowledgement
};
