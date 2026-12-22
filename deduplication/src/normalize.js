'use strict';

const countries = require('i18n-iso-countries');
const { parsePhoneNumberFromString } = require('libphonenumber-js');
const { parse: parseDomain, getDomain } = require('tldts');

const SOCIAL_HOSTS = [
  'facebook.com', 'instagram.com', 'tiktok.com', 'linkedin.com', 'youtube.com',
  'youtu.be', 'twitter.com', 'x.com', 'wa.me', 'forms.gle', 'linktr.ee',
  'snapchat.com', 'pinterest.com'
];

const TRACKING_PARAMS = new Set([
  'gclid', 'gclsrc', 'dclid', 'fbclid', 'msclkid', 'igshid', 'mibextid', 'hvrq',
  'yclid', 'twclid', 'ttclid', 'wbraid', 'gbraid', 'mc_cid', 'mc_eid', '_gl',
  'ref_src', 'ref_url', 'spm', 'scm', 'g_ep'
]);

const LEGAL_SUFFIXES = /\b(bv|llc|ltd|limited|inc|incorporated|corp|corporation|sarl|sa|gmbh|kg|ag|srl|spa|pvt|plc|co)\b\.?/g;

function normalizeDisplayText(value) {
  if (typeof value !== 'string') return null;
  const cleaned = value
    .normalize('NFKC')
    .replace(/[\u0000-\u001f\u007f-\u009f\u200b-\u200f\u202a-\u202e\u2060\ufeff]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
  return cleaned || null;
}

function foldText(value) {
  if (typeof value !== 'string') return null;
  return value
    .normalize('NFKC')
    .toLowerCase()
    .replace(/\u0131/g, 'i')
    .replace(/[\u015f\u015e]/g, 's')
    .replace(/[\u011f\u011e]/g, 'g')
    .replace(/[\u00e7\u00c7]/g, 'c')
    .replace(/[\u00f6\u00d6]/g, 'o')
    .replace(/[\u00fc\u00dc]/g, 'u')
    .replace(/[\u0623\u0625\u0622\u0671]/g, '\u0627')
    .replace(/\u0629/g, '\u0647')
    .replace(/\u0649/g, '\u064a')
    .replace(/\u0624/g, '\u0648')
    .replace(/\u0626/g, '\u064a')
    .replace(/\u0640/g, '')
    .normalize('NFD')
    .replace(/\p{Diacritic}/gu, '')
    .normalize('NFC')
    .replace(/[^\p{L}\p{N}]+/gu, ' ')
    .replace(/\s+/g, ' ')
    .trim();
}

function normalizeName(value) {
  const folded = foldText(normalizeDisplayText(value));
  if (!folded) return null;
  const withoutLegal = folded
    .replace(/\bb\s+v\b/g, 'bv')
    .replace(/\bs\s+a\s+r\s+l\b/g, 'sarl')
    .replace(/\bs\s+a\b/g, 'sa')
    .replace(/(^|\s)ش\s+م\s+م(?=\s|$)/gu, ' ')
    .replace(/(^|\s)ذ\s+م\s+م(?=\s|$)/gu, ' ')
    .replace(LEGAL_SUFFIXES, ' ')
    .replace(/\s+/g, ' ')
    .trim();
  return withoutLegal || folded;
}

function normalizeCity(value) {
  return foldText(normalizeDisplayText(value)) || null;
}

function normalizeCountryCode(value) {
  if (typeof value !== 'string' || !value.trim()) return null;
  const input = value.trim();
  const upper = input.toUpperCase();
  if (/^[A-Z]{2}$/.test(upper) && countries.isValid(upper)) return upper;
  const code = countries.getAlpha2Code(input, 'en');
  return code && countries.isValid(code) ? code : null;
}

function normalizePlaceId(value) {
  if (typeof value !== 'string') return { normalized: null, reliable: false };
  const normalized = value.trim().toLowerCase();
  if (!normalized) return { normalized: null, reliable: false };
  const reliable = /^0x[0-9a-f]+:0x[0-9a-f]+$/.test(normalized) || /^chij[a-z0-9_-]{8,}$/i.test(normalized);
  return { normalized, reliable };
}

function toAsciiDigits(value) {
  return String(value)
    .replace(/[\u0660-\u0669]/g, (digit) => String(digit.charCodeAt(0) - 0x0660))
    .replace(/[\u06f0-\u06f9]/g, (digit) => String(digit.charCodeAt(0) - 0x06f0));
}

function normalizePhone(raw, countryCode) {
  if (typeof raw !== 'string' || !raw.trim()) return { normalized: null, valid: false, reason: 'missing_phone' };
  const input = toAsciiDigits(raw.trim());
  const defaultCountry = countryCode && /^[A-Z]{2}$/.test(countryCode) && countries.isValid(countryCode)
    ? countryCode
    : undefined;
  let parsed;
  try {
    parsed = parsePhoneNumberFromString(input, defaultCountry);
  } catch {
    parsed = null;
  }
  if (!parsed || !parsed.isValid()) {
    return { normalized: null, valid: false, reason: 'invalid_phone' };
  }
  return { normalized: parsed.number, valid: true, reason: null };
}

function isSocialHost(hostname) {
  if (!hostname) return false;
  return SOCIAL_HOSTS.some((host) => hostname === host || hostname.endsWith(`.${host}`));
}

function normalizeWebsite(raw) {
  if (typeof raw !== 'string' || !raw.trim()) return null;
  let input = raw.trim();
  if (!/^[a-z][a-z0-9+.-]*:\/\//i.test(input)) input = `https://${input}`;
  let url;
  try {
    url = new URL(input);
  } catch {
    return null;
  }
  if (!['http:', 'https:'].includes(url.protocol)) return null;
  let hostname = url.hostname.toLowerCase().replace(/\.$/, '');
  if (hostname.startsWith('www.')) hostname = hostname.slice(4);
  if (!hostname || (!hostname.includes('.') && hostname !== 'localhost')) return null;
  const parsed = parseDomain(hostname);
  const registeredDomain = getDomain(hostname) || parsed.domain || hostname;
  let path = url.pathname.replace(/\/{2,}/g, '/');
  if (path === '/') path = '';
  if (path.length > 1 && path.endsWith('/')) path = path.slice(0, -1);
  const kept = [];
  for (const [key, value] of url.searchParams.entries()) {
    const lower = key.toLowerCase();
    if (lower.startsWith('utm_') || lower.startsWith('pk_') || lower.startsWith('mtm_')) continue;
    if (TRACKING_PARAMS.has(lower)) continue;
    kept.push([key, value]);
  }
  kept.sort((a, b) => (a[0] === b[0] ? (a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0) : (a[0] < b[0] ? -1 : 1)));
  const query = kept.length ? `?${new URLSearchParams(kept).toString()}` : '';
  const normalizedUrl = `https://${hostname}${path}${query}`;
  return {
    normalizedUrl,
    hostname,
    registeredDomain,
    scheme: 'https',
    path,
    query,
    isSocial: isSocialHost(hostname)
  };
}

function normalizeAddress(value) {
  const folded = foldText(normalizeDisplayText(value));
  if (!folded) return null;
  return folded
    .replace(/\bstreet\b/g, 'st')
    .replace(/\broad\b/g, 'rd')
    .replace(/\bavenue\b/g, 'ave')
    .replace(/\bboulevard\b/g, 'blvd')
    .replace(/\s+/g, ' ')
    .trim() || null;
}

function houseNumberTokens(address) {
  if (!address) return [];
  return address.split(' ').filter((token) => /^\d+[a-z]?(?:[/-]\d+)?$/.test(token));
}

function compareAddresses(a, b) {
  if (!a || !b) return { status: 'unknown', similarity: null, reason: 'missing_address' };
  if (a === b) return { status: 'compatible', similarity: 1, reason: 'exact_normalized_address' };
  const houseA = houseNumberTokens(a);
  const houseB = houseNumberTokens(b);
  const sharedHouse = houseA.some((token) => houseB.includes(token));
  if (houseA.length && houseB.length && !sharedHouse) {
    return { status: 'conflict', similarity: 0, reason: 'house_number_conflict' };
  }
  const tokensA = new Set(a.split(' '));
  const tokensB = new Set(b.split(' '));
  let intersection = 0;
  for (const token of tokensA) if (tokensB.has(token)) intersection += 1;
  const union = tokensA.size + tokensB.size - intersection;
  const similarity = union ? intersection / union : 0;
  if (a.includes(b) || b.includes(a)) {
    return { status: 'compatible', similarity: Math.max(similarity, 0.85), reason: 'address_containment' };
  }
  if (similarity >= 0.8) {
    return { status: 'compatible', similarity, reason: 'high_token_similarity' };
  }
  return { status: 'conflict', similarity, reason: 'low_token_similarity' };
}

function normalizeCoordinates(latitude, longitude, cityBoundary) {
  const lat = latitude === null || latitude === undefined || latitude === '' ? NaN : Number(latitude);
  const lon = longitude === null || longitude === undefined || longitude === '' ? NaN : Number(longitude);
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) {
    return { latitude: null, longitude: null, reliability: 'missing', reason: 'missing_coordinates' };
  }
  if (lat < -90 || lat > 90 || lon < -180 || lon > 180) {
    return { latitude: null, longitude: null, reliability: 'unreliable', reason: 'out_of_range' };
  }
  if (Math.abs(lat) < 1e-9 && Math.abs(lon) < 1e-9) {
    return { latitude: lat, longitude: lon, reliability: 'unreliable', reason: 'null_island' };
  }
  if (cityBoundary && Number.isFinite(cityBoundary.north) && Number.isFinite(cityBoundary.south) &&
      Number.isFinite(cityBoundary.east) && Number.isFinite(cityBoundary.west)) {
    const outside = lat < cityBoundary.south || lat > cityBoundary.north ||
      lon < cityBoundary.west || lon > cityBoundary.east;
    if (outside) return { latitude: lat, longitude: lon, reliability: 'unreliable', reason: 'outside_city_bounds' };
  }
  return { latitude: lat, longitude: lon, reliability: 'reliable', reason: null };
}

function normalizeObservation(source) {
  const countryCode = normalizeCountryCode(source.countryCode || source.country_code || source.country || null);
  const place = normalizePlaceId(source.placeId ?? source.place_id ?? source.listing_id ?? source.listingId);
  const nameRaw = normalizeDisplayText(source.companyName ?? source.company_name ?? null);
  const nameNormalized = normalizeName(nameRaw);
  const phone = normalizePhone(source.phoneNumber ?? source.phone_number ?? null, countryCode);
  const website = normalizeWebsite(source.website ?? null);
  const addressRaw = normalizeDisplayText(source.address ?? null);
  const addressNormalized = normalizeAddress(addressRaw);
  const coords = normalizeCoordinates(
    source.latitude ?? source.latitude_raw ?? null,
    source.longitude ?? source.longitude_raw ?? null,
    source.cityBoundary || null
  );
  const cityRaw = normalizeDisplayText(source.city ?? source.city_name ?? source.city_input ?? null);
  const cityNormalized = normalizeCity(cityRaw);
  const category = normalizeDisplayText(source.businessCategory ?? source.business_category ?? source.category ?? null);
  return {
    placeIdRaw: place.normalized ? String(source.placeId ?? source.place_id ?? source.listing_id ?? '').trim() || null : null,
    placeIdNormalized: place.normalized,
    placeIdReliable: place.reliable,
    companyNameRaw: nameRaw,
    companyNameNormalized: nameNormalized,
    phoneRaw: typeof (source.phoneNumber ?? source.phone_number) === 'string' ? (source.phoneNumber ?? source.phone_number).trim() || null : null,
    phoneNormalized: phone.normalized,
    phoneValid: phone.valid,
    phoneReason: phone.reason,
    websiteRaw: typeof source.website === 'string' ? source.website.trim() || null : null,
    websiteUrlNormalized: website?.normalizedUrl || null,
    websiteHost: website?.hostname || null,
    websiteRegisteredDomain: website?.registeredDomain || null,
    websiteIsSocial: website?.isSocial || false,
    websiteScheme: website?.scheme || null,
    websitePath: website?.path || null,
    websiteQuery: website?.query || null,
    addressRaw,
    addressNormalized,
    latitudeRaw: source.latitude ?? source.latitude_raw ?? null,
    longitudeRaw: source.longitude ?? source.longitude_raw ?? null,
    latitudeNormalized: coords.latitude,
    longitudeNormalized: coords.longitude,
    coordinateReliability: coords.reliability,
    coordinateReason: coords.reason,
    countryCode,
    city: cityRaw,
    cityNormalized,
    category,
    searchQuery: source.searchQuery ?? source.search_query ?? null,
    sourceKeyword: source.sourceKeyword ?? source.source_keyword ?? null,
    sourceKeywords: source.sourceKeywords ?? source.source_keywords ?? [],
    extractedAt: source.extractedAt ?? source.extracted_at ?? null,
    rawDetails: source.rawDetails ?? source.raw_details ?? {},
    rawPayload: source.rawPayload ?? source.raw_payload ?? {}
  };
}

module.exports = {
  SOCIAL_HOSTS,
  TRACKING_PARAMS,
  normalizeDisplayText,
  foldText,
  normalizeName,
  normalizeCity,
  normalizeCountryCode,
  normalizePlaceId,
  normalizePhone,
  normalizeWebsite,
  normalizeAddress,
  compareAddresses,
  normalizeCoordinates,
  normalizeObservation,
  isSocialHost
};
