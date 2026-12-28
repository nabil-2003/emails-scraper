'use strict';

const { isSocialHost, normalizePageUrl } = require('./normalize');
const { classifyPage } = require('./discovery');

const CONTACT_KINDS = new Set(['contact', 'about', 'location', 'legal']);

// These hosts are a single contact target, not a site tree.
const EXACT_ONLY_DOMAINS = new Set([
  'wa.me', 'whatsapp.com', 't.me', 'telegram.me', 'youtu.be'
]);

// A stored URL that is itself a post, reel, or watch page is that resource only.
const SINGLE_RESOURCE_FIRST = {
  youtube: new Set(['watch', 'shorts', 'embed', 'playlist', 'live']),
  instagram: new Set(['p', 'reel', 'reels', 'stories', 'explore', 'tv']),
  facebook: new Set([
    'watch', 'reel', 'reels', 'stories', 'story.php', 'photo.php',
    'permalink.php', 'sharer', 'share.php', 'dialog'
  ])
};

function fold(value) {
  return String(value || '').normalize('NFKC').toLowerCase();
}

function segmentsOf(path) {
  return String(path || '/').split('/').filter(Boolean).map((segment) => {
    try {
      return fold(decodeURIComponent(segment));
    } catch {
      return fold(segment);
    }
  });
}

function queryEntries(urlInfo) {
  const entries = new Map();
  if (!urlInfo?.url) return entries;
  try {
    for (const [key, value] of new URL(urlInfo.url).searchParams.entries()) {
      entries.set(key.toLowerCase(), value);
    }
  } catch {
    return entries;
  }
  return entries;
}

function platformFamily(domain) {
  if (domain === 'facebook.com' || domain === 'fb.com') return 'facebook';
  if (domain === 'instagram.com') return 'instagram';
  if (domain === 'youtube.com' || domain === 'youtu.be') return 'youtube';
  return null;
}

function identityKeys(domain, parts) {
  if ((domain === 'facebook.com' || domain === 'fb.com') && parts[0] === 'profile.php') return ['id'];
  if (domain === 'whatsapp.com') return ['phone'];
  if (domain === 'youtube.com' && parts[0] === 'watch') return ['v'];
  return [];
}

function singleResource(domain, parts) {
  if (!parts.length || EXACT_ONLY_DOMAINS.has(domain)) return true;
  const singles = SINGLE_RESOURCE_FIRST[platformFamily(domain)];
  return Boolean(singles && singles.has(parts[0]));
}

function socialProfileScope(websiteUrl) {
  const info = normalizePageUrl(websiteUrl);
  if (!info || !isSocialHost(info.hostname)) return null;
  const registeredDomain = info.registeredDomain || info.hostname;
  const profileSegments = segmentsOf(info.path);
  return {
    registeredDomain,
    profileSegments,
    exactOnly: singleResource(registeredDomain, profileSegments),
    identityKeys: identityKeys(registeredDomain, profileSegments),
    identity: queryEntries(info)
  };
}

function sameIdentity(scope, candidateQuery) {
  for (const key of scope.identityKeys) {
    const expected = scope.identity.get(key);
    if (!expected) continue;
    if (candidateQuery.get(key) !== expected) return false;
  }
  return true;
}

function prefixMatch(profileSegments, candidateSegments) {
  if (candidateSegments.length < profileSegments.length) return false;
  for (let index = 0; index < profileSegments.length; index += 1) {
    if (candidateSegments[index] !== profileSegments[index]) return false;
  }
  return true;
}

function pathContactKind(urlInfo) {
  return classifyPage({ urlInfo, anchorText: '', title: '' });
}

// Scope is the business profile plus contact/about/location/legal pages under
// that profile. It is not a page, depth, or lead cap. Anchor text is ignored
// so a platform nav link labeled "Contact" cannot widen the crawl.
function socialPageInScope(scope, candidateUrl) {
  if (!scope) return true;
  const info = normalizePageUrl(candidateUrl);
  if (!info || !isSocialHost(info.hostname)) return false;
  const registeredDomain = info.registeredDomain || info.hostname;
  if (registeredDomain !== scope.registeredDomain) return false;
  const candidateSegments = segmentsOf(info.path);
  if (!sameIdentity(scope, queryEntries(info))) return false;
  const samePath = candidateSegments.length === scope.profileSegments.length &&
    prefixMatch(scope.profileSegments, candidateSegments);
  if (samePath) return true;
  if (scope.exactOnly) return false;
  if (!prefixMatch(scope.profileSegments, candidateSegments)) return false;
  return CONTACT_KINDS.has(pathContactKind(info));
}

module.exports = {
  CONTACT_KINDS,
  socialProfileScope,
  socialPageInScope
};
