'use strict';

const { domainToASCII } = require('node:url');
const { parse: parseDomain } = require('tldts');
let isoCountries = null;
try {
  isoCountries = require('i18n-iso-countries');
  isoCountries.registerLocale(require('i18n-iso-countries/langs/en.json'));
} catch {
  isoCountries = null;
}

const EMAIL_LOCAL_REGEX = /^[a-z0-9.!#$%&'*+/=?^_`{|}~-]+$/i;
const EMAIL_FIND_REGEX = /(?<![A-Za-z0-9._%+-])([A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9\u00a1-\uffff](?:[A-Za-z0-9\u00a1-\uffff-]*[A-Za-z0-9\u00a1-\uffff])?(?:\.[A-Za-z0-9\u00a1-\uffff](?:[A-Za-z0-9\u00a1-\uffff-]*[A-Za-z0-9\u00a1-\uffff])?)+)/g;

const FREE_EMAIL_DOMAINS = new Set([
  'gmail.com', 'googlemail.com', 'outlook.com', 'outlook.fr', 'hotmail.com', 'hotmail.fr',
  'live.com', 'live.fr', 'msn.com', 'yahoo.com', 'yahoo.fr', 'yahoo.co.uk', 'ymail.com',
  'icloud.com', 'me.com', 'mac.com', 'aol.com', 'protonmail.com', 'proton.me', 'pm.me',
  'gmx.com', 'gmx.net', 'gmx.de', 'mail.com', 'yandex.com', 'yandex.ru', 'zoho.com',
  'zohomail.com', 'tutanota.com', 'tuta.com', 'laposte.net', 'free.fr', 'orange.fr',
  'wanadoo.fr', 'sfr.fr', 'bbox.fr', 'web.de', 't-online.de', 'libero.it', 'virgilio.it'
]);

const PLACEHOLDER_DOMAINS = new Set([
  'example.com', 'example.org', 'example.net', 'example.edu', 'test.com', 'test.org',
  'test.net', 'domain.com', 'yourdomain.com', 'your-domain.com', 'email.com',
  'sample.com', 'mysite.com', 'website.com', 'company.com', 'site.com', 'localhost',
  'invalid', 'email.local', 'site.local', 'foo.com', 'bar.com'
]);

const VENDOR_DOMAINS = new Set([
  'sentry.io', 'sentry.wixpress.com', 'wixpress.com', 'wix.com', 'squarespace.com',
  'shopify.com', 'wordpress.org', 'wordpress.com', 'schema.org', 'w3.org',
  'cloudflare.com', 'jquery.com', 'getbootstrap.com', 'fontawesome.com',
  'google.com', 'googleapis.com', 'gstatic.com', 'microsoft.com', 'adobe.com',
  'elementor.com', 'yoast.com', 'woocommerce.com', 'stripe.com', 'paypal.com'
]);

const PLACEHOLDER_LOCAL_PARTS = new Set([
  'test', 'demo', 'sample', 'example', 'user', 'username', 'yourname', 'your.name',
  'name', 'email', 'mail', 'foo', 'bar', 'someone', 'testuser', 'john.doe', 'jane.doe'
]);

const ASSET_TLDS = new Set([
  'png', 'jpg', 'jpeg', 'gif', 'svg', 'webp', 'ico', 'bmp', 'tif', 'tiff', 'css', 'js',
  'mjs', 'woff', 'woff2', 'ttf', 'otf', 'eot', 'pdf', 'zip', 'rar', 'gz', 'mp3', 'mp4',
  'webm', 'avi', 'mov', 'doc', 'docx', 'xls', 'xlsx', 'ppt', 'pptx'
]);

const SOCIAL_DOMAINS = new Set([
  'facebook.com', 'fb.com', 'instagram.com', 'linkedin.com', 'tiktok.com', 'youtube.com',
  'youtu.be', 'twitter.com', 'x.com', 'pinterest.com', 'snapchat.com', 'threads.net',
  'wa.me', 'whatsapp.com', 't.me', 'telegram.me', 'reddit.com', 'tumblr.com',
  'vimeo.com', 'flickr.com', 'vk.com', 'ok.ru', 'weibo.com', 'line.me'
]);

const ROLE_PREFIXES = {
  generic: new Set([
    'info', 'infos', 'information', 'contact', 'contacts', 'contactus', 'contact-us',
    'hello', 'hi', 'bonjour', 'salut', 'office', 'sales', 'commercial', 'commerciaux',
    'accueil', 'administration', 'admin', 'reception', 'welcome', 'mail', 'email',
    'contactez', 'contacteznous', 'contactez-nous', 'nouscontacter', 'nous-contacter',
    'kontakt', 'kontakte', 'kontaktinfo', 'iletişim', 'iletisim', 'bizeulasin',
    'bize-ulasin', 'contacto', 'contactos', 'contatti', 'contatto', 'contato',
    'contate-nos', 'informazioni', 'informacion', 'información', 'info', 'office',
    'secretariat', 'secrétariat', 'secretaire', 'secrétaire', 'cabinet', 'clinique',
    'clinic', 'dental', 'dentaire', 'dentisterie', 'sante', 'santé', 'health', 'care',
    'support', 'help', 'helpdesk', 'service', 'services', 'serviceclient',
    'service-client', 'clients', 'client', 'customer', 'customers', 'reservation',
    'reservations', 'booking', 'bookings', 'rendezvous', 'rendez-vous', 'rdv', 'devis',
    'quote', 'quotes', 'enquiries', 'enquiry', 'inquiries', 'inquiry', 'orders',
    'commandes', 'commande', 'billing', 'facturation', 'comptabilite', 'comptabilité',
    'accounting', 'finance', 'direction', 'bureau', 'marketing', 'communication',
    'hr', 'rh', 'recrutement', 'recruitment', 'careers', 'jobs', 'emploi', 'presse',
    'press', 'media', 'partners', 'partenariats', 'partenariat', 'export', 'exports',
    'import', 'achats', 'purchasing', 'logistics', 'logistique', 'production',
    'atelier', 'magasin', 'boutique', 'shop', 'store', 'reception', 'frontdesk',
    'front-desk', 'assistant', 'assistante', 'bureau', 'etude', 'études', 'studi',
    'studio', 'agency', 'agence', 'team', 'equipe', 'équipe', 'general', 'generale',
    'générale', 'standard', 'central', 'siege', 'siège', 'hq', 'headquarters',
    'معلومات', 'اتصال', 'اتصل', 'استقبال', 'إدارة', 'ادارة', 'مكتب', 'تواصل'
  ]),
  specific: new Set([
    'commercial', 'sales', 'ventes', 'vente', 'achats', 'purchasing', 'billing',
    'facturation', 'comptabilite', 'accounting', 'rh', 'hr', 'recrutement', 'careers',
    'marketing', 'communication', 'presse', 'press', 'partenariat', 'partners',
    'logistique', 'logistics', 'production', 'atelier', 'sav', 'technique',
    'export', 'import', 'reservation', 'reservations', 'booking', 'devis', 'orders',
    'commandes', 'juridique', 'legal', 'dpo', 'rgpd', 'gdpr', 'privacy'
  ]),
  noReply: new Set([
    'noreply', 'no-reply', 'donotreply', 'do-not-reply', 'nepasrepondre',
    'ne-pas-repondre', 'nepasrepondre', 'mailer-daemon', 'postmaster'
  ]),
  technical: new Set([
    'webmaster', 'hostmaster', 'sysadmin', 'root', 'abuse', 'dns', 'ssl', 'security',
    'securite', 'sécurité', 'technique', 'tech', 'it', 'informatique', 'developer',
    'dev', 'api', 'admin', 'administrator', 'administrateur'
  ])
};

function normalizeText(value) {
  return String(value || '')
    .normalize('NFKC')
    .replace(/[\u0300-\u036f]/g, '')
    .replace(/[İIı]/g, (ch) => (ch === 'İ' ? 'i' : ch === 'I' ? 'i' : 'i'))
    .replace(/ş/g, 's').replace(/Ş/g, 's').replace(/ğ/g, 'g').replace(/Ğ/g, 'g')
    .replace(/ç/g, 'c').replace(/Ç/g, 'c').replace(/ö/g, 'o').replace(/Ö/g, 'o')
    .replace(/ü/g, 'u').replace(/Ü/g, 'u')
    .replace(/[أإآ]/g, 'ا').replace(/ى/g, 'ي').replace(/ة/g, 'ه')
    .toLowerCase()
    .replace(/[^a-z0-9\u0600-\u06ff]+/g, ' ')
    .trim();
}

function normalizeCity(city) {
  return normalizeText(city) || null;
}

function normalizeCountryCode(country) {
  const value = String(country || '').trim();
  if (!value) return null;
  if (/^[a-zA-Z]{2}$/.test(value)) return value.toUpperCase();
  if (isoCountries) {
    try {
      const code = isoCountries.getAlpha2Code(value, 'en');
      if (code) return code.toUpperCase();
    } catch {
      // Fall through to upper-case fallback.
    }
  }
  return value.toUpperCase().slice(0, 2) || null;
}

function normalizeDomain(domain) {
  const raw = String(domain || '').trim().toLowerCase().replace(/^\.+|\.+$/g, '');
  if (!raw || raw.length > 253) return null;
  if (raw.includes('..') || raw.includes('/') || raw.includes('@') || /\s/.test(raw)) return null;
  const ascii = domainToASCII(raw);
  if (!ascii || ascii.length > 253 || !/^[a-z0-9.-]+$/.test(ascii)) return null;
  const labels = ascii.split('.');
  if (labels.length < 2) return null;
  if (labels.some((label) => !label || label.length > 63 || label.startsWith('-') || label.endsWith('-'))) return null;
  const parsed = parseDomain(ascii, { allowPrivateDomains: true });
  if (!parsed.domain || parsed.isIp) return null;
  return {
    ascii,
    unicode: raw,
    registeredDomain: parsed.domain,
    publicSuffix: parsed.publicSuffix,
    isIcann: Boolean(parsed.isIcann)
  };
}

function normalizeEmail(raw) {
  if (raw === null || raw === undefined) {
    return { valid: false, reason: 'empty', normalized: null };
  }
  let value = String(raw).trim();
  if (!value) return { valid: false, reason: 'empty', normalized: null };
  if (/^mailto:/i.test(value)) value = value.slice(7);
  value = value.split('?')[0];
  try {
    if (/%40/i.test(value)) value = decodeURIComponent(value);
  } catch {
    // Keep undecoded value; malformed escape sequences fail validation below.
  }
  value = value.trim().replace(/^[<("'\[]+|[>)"'\],;:.]+$/g, '');
  if (!value || value.length > 254) return { valid: false, reason: 'length', normalized: null };
  if (/\s/.test(value) || /[\u0000-\u001f\u007f]/.test(value)) {
    return { valid: false, reason: 'whitespace_or_control', normalized: null };
  }
  const at = value.lastIndexOf('@');
  if (at <= 0 || at !== value.indexOf('@') || at === value.length - 1) {
    return { valid: false, reason: 'malformed_at', normalized: null };
  }
  const localRaw = value.slice(0, at);
  const domainRaw = value.slice(at + 1);
  if (localRaw.length > 64) return { valid: false, reason: 'local_part_too_long', normalized: null };
  if (!EMAIL_LOCAL_REGEX.test(localRaw)) return { valid: false, reason: 'invalid_local_part', normalized: null };
  if (localRaw.startsWith('.') || localRaw.endsWith('.') || localRaw.includes('..')) {
    return { valid: false, reason: 'invalid_local_dots', normalized: null };
  }
  const domain = normalizeDomain(domainRaw);
  if (!domain) return { valid: false, reason: 'invalid_domain', normalized: null };
  const localPart = localRaw.toLowerCase();
  const normalized = `${localPart}@${domain.ascii}`;
  return {
    valid: true,
    normalized,
    original: String(raw).trim(),
    localPart,
    domain: domain.ascii,
    domainUnicode: domain.unicode,
    registeredDomain: domain.registeredDomain,
    publicSuffix: domain.publicSuffix
  };
}

function classifyEmail(normalized) {
  const parsed = normalizeEmail(normalized);
  if (!parsed.valid) return { accepted: false, reason: 'invalid_syntax' };
  const { localPart, domain, registeredDomain } = parsed;
  if (ASSET_TLDS.has(parsed.publicSuffix)) return { accepted: false, reason: 'asset_filename' };
  if (/@\d+x\./i.test(parsed.original || '') || /\.(png|jpe?g|gif|svg|webp|css|js)$/i.test(domain)) {
    return { accepted: false, reason: 'asset_filename' };
  }
  if (PLACEHOLDER_DOMAINS.has(domain) || PLACEHOLDER_DOMAINS.has(registeredDomain) ||
      /(^|\.)example\.(com|org|net|edu)$/i.test(domain) ||
      /(^|\.)(test|localhost|invalid|local)$/i.test(domain)) {
    return { accepted: false, reason: 'placeholder_domain' };
  }
  if (PLACEHOLDER_LOCAL_PARTS.has(localPart) || /^(your|my)[._-]?(name|email|domain)/i.test(localPart) ||
      /^(email|mail|contact|info)@(your|my)/i.test(parsed.normalized)) {
    return { accepted: false, reason: 'placeholder_local_part' };
  }
  if (VENDOR_DOMAINS.has(domain) || VENDOR_DOMAINS.has(registeredDomain)) {
    return { accepted: false, reason: 'vendor_or_third_party' };
  }
  const isExternalProvider = FREE_EMAIL_DOMAINS.has(domain) || FREE_EMAIL_DOMAINS.has(registeredDomain);
  const role = classifyRole(localPart);
  return {
    accepted: true,
    parsed,
    isExternalProvider,
    role: role.role,
    roleToken: role.token
  };
}

function classifyRole(localPart) {
  const local = String(localPart || '').toLowerCase();
  const tokens = local.split(/[._+\-]+/).filter(Boolean);
  const first = tokens[0] || local;
  if (ROLE_PREFIXES.noReply.has(local) || ROLE_PREFIXES.noReply.has(first) ||
      /^(no[-_.]?reply|do[-_.]?not[-_.]?reply|nepasrepondre|ne[-_.]?pas[-_.]?repondre)/i.test(local)) {
    return { role: 'no_reply', token: first };
  }
  if (ROLE_PREFIXES.technical.has(first) || ROLE_PREFIXES.technical.has(local)) {
    return { role: 'technical', token: first };
  }
  if (ROLE_PREFIXES.specific.has(local) || ROLE_PREFIXES.specific.has(first)) {
    return { role: 'professional_specific', token: first };
  }
  if (ROLE_PREFIXES.generic.has(local) || ROLE_PREFIXES.generic.has(first)) {
    return { role: 'professional_generic', token: first };
  }
  // Common multilingual department prefixes that may be followed by a city/branch suffix.
  const genericPrefixes = ['info', 'contact', 'hello', 'office', 'sales', 'commercial', 'accueil',
    'administration', 'reception', 'kontakt', 'iletisim', 'iletişim', 'contacto', 'contatti', 'contato',
    'clinique', 'clinica', 'clinic', 'dental', 'cabinet', 'bureau', 'service', 'support', 'devis', 'rdv'];
  if (genericPrefixes.some((prefix) => first.startsWith(prefix) && first.length <= prefix.length + 12)) {
    return { role: 'professional_generic', token: first };
  }
  return { role: 'personal', token: first };
}

function isSocialHost(hostname) {
  const domain = normalizeDomain(hostname);
  if (!domain) return false;
  return SOCIAL_DOMAINS.has(domain.registeredDomain) || SOCIAL_DOMAINS.has(domain.ascii);
}

const TRACKING_PARAMS = new Set([
  'gclid', 'dclid', 'fbclid', 'msclkid', 'igshid', 'mibextid', 'yclid', 'mc_cid', 'mc_eid'
]);

function isTrackingParam(key) {
  const lower = key.toLowerCase();
  return lower.startsWith('utm_') || TRACKING_PARAMS.has(lower);
}

function normalizePageUrl(raw, baseUrl) {
  if (raw === null || raw === undefined) return null;
  let url;
  try {
    url = baseUrl ? new URL(String(raw).trim(), baseUrl) : new URL(String(raw).trim());
  } catch {
    return null;
  }
  if (!['http:', 'https:'].includes(url.protocol)) return null;
  if (url.username || url.password) return null;
  url.hash = '';
  url.hostname = url.hostname.toLowerCase();
  if ((url.protocol === 'http:' && url.port === '80') || (url.protocol === 'https:' && url.port === '443')) {
    url.port = '';
  }
  const kept = [];
  for (const [key, value] of url.searchParams.entries()) {
    if (!isTrackingParam(key)) kept.push([key, value]);
  }
  kept.sort(([a], [b]) => a.localeCompare(b));
  url.search = '';
  for (const [key, value] of kept) url.searchParams.append(key, value);
  let pathname = url.pathname.replace(/\/+/g, '/');
  if (pathname.length > 1) pathname = pathname.replace(/\/+$/g, '');
  if (pathname === '/') pathname = '';
  url.pathname = pathname;
  const serialized = url.toString();
  const resultUrl = (!pathname && !url.search) ? serialized.replace(/\/$/, '') : serialized;
  if (resultUrl.length > 10000) return null;
  const domain = normalizeDomain(url.hostname);
  const hostname = url.hostname;
  return {
    url: resultUrl,
    hostname,
    registeredDomain: domain ? domain.registeredDomain : null,
    protocol: url.protocol,
    path: pathname || '/',
    query: url.search,
    isSocial: isSocialHost(hostname)
  };
}

function normalizeWebsiteUrlForCrawl(raw) {
  return normalizePageUrl(raw);
}

function isSameSite(urlInfo, websiteInfo) {
  if (!urlInfo || !websiteInfo) return false;
  if (websiteInfo.registeredDomain && urlInfo.registeredDomain) {
    return urlInfo.registeredDomain === websiteInfo.registeredDomain;
  }
  return urlInfo.hostname === websiteInfo.hostname;
}

function extractEmailMatches(text) {
  const results = [];
  const input = String(text || '');
  EMAIL_FIND_REGEX.lastIndex = 0;
  let match;
  while ((match = EMAIL_FIND_REGEX.exec(input)) !== null) {
    results.push(match[1]);
  }
  return results;
}

module.exports = {
  EMAIL_FIND_REGEX,
  FREE_EMAIL_DOMAINS,
  PLACEHOLDER_DOMAINS,
  VENDOR_DOMAINS,
  SOCIAL_DOMAINS,
  ROLE_PREFIXES,
  normalizeText,
  normalizeCity,
  normalizeCountryCode,
  normalizeDomain,
  normalizeEmail,
  classifyEmail,
  classifyRole,
  isSocialHost,
  normalizePageUrl,
  normalizeWebsiteUrlForCrawl,
  isSameSite,
  extractEmailMatches
};
