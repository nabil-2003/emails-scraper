'use strict';

const { normalizeText } = require('./normalize');

const PAGE_KEYWORDS = {
  contact: [
    'contact', 'contacts', 'contactus', 'contact-us', 'contactez', 'contactez-nous',
    'contacter', 'nous-contacter', 'nous contacter', 'contacteer', 'contacteer-ons',
    'iletişim', 'iletisim', 'bize ulasin', 'bize-ulasin', 'اتصل', 'اتصل بنا', 'تواصل',
    'اتصال', 'kontakt', 'kontakte', 'kontakt-oss', 'kontaktinformation', 'kontakta',
    'contacto', 'contactos', 'contatti', 'contatto', 'contato', 'contate-nos',
    'informazioni', 'informacion', 'kapcsolat', 'yhteystiedot', 'hubungi', 'kontak',
    'lien he', 'lien-he', 'お問い合わせ', '연락처', '联系我们', '聯繫我們'
  ],
  about: [
    'about', 'about-us', 'aboutus', 'a-propos', 'a propos', 'apropos', 'qui-sommes-nous',
    'qui sommes nous', 'quisommesnous', 'over-ons', 'over ons', 'overons', 'hakkimizda',
    'hakkımızda', 'biz kimiz', 'biz-kimiz', 'من نحن', 'über-uns', 'uber-uns', 'ueber-uns',
    'wir über uns', 'quienes somos', 'quiénes somos', 'chi-siamo', 'quem-somos',
    'sobre nosotros', 'o nas', 'o nas', 'rolunk', 'om-oss', 'tietoa meista',
    '회사 소개', '会社概要', '关于我们', '關於我們', 'gioi thieu', 've-chung-toi'
  ],
  legal: [
    'legal', 'mentions-legales', 'mentions legales', 'mentions', 'imprint', 'impressum',
    'privacy', 'privacy-policy', 'politique-de-confidentialite', 'politique de confidentialite',
    'confidentialite', 'cookies', 'cookie-policy', 'gdpr', 'rgpd', 'aviso-legal',
    'privacidad', 'privacyverklaring', 'datenschutz', 'kvkk', 'gizlilik', 'شروط',
    'سياسة الخصوصية', 'terms', 'conditions', 'cgv', 'cgu', 'disclaimer', 'legal-notice',
    'aviso legal', 'política de privacidad'
  ],
  location: [
    'location', 'locations', 'address', 'addresses', 'adresse', 'adresses', 'nous-trouver',
    'nous trouver', 'trouver', 'find-us', 'find us', 'plan', 'plan-acces', 'plan acces',
    'acceso', 'ubicacion', 'ubicación', 'direcciones', 'donde-estamos', 'dove-siamo',
    'come-trovarci', 'ons-adres', 'locatie', 'vestigingen', 'filialen', 'adresler',
    'subeler', 'şubeler', 'konum', 'فروع', 'عنوان', 'standort', 'standorte', 'anfahrt',
    'branches', 'agences', 'succursales', 'nos-cliniques', 'nos cliniques', 'cliniques',
    'cabinets', 'magasins', 'stores', 'showrooms', 'where-we-are', 'where to find us'
  ],
  directory: [
    'team', 'equipe', 'équipe', 'notre-equipe', 'notre equipe', 'staff', 'people',
    'doctors', 'docteurs', 'dentistes', 'medecins', 'médecins', 'praticiens',
    'directory', 'annuaire', 'unser-team', 'mediziner', 'ekibimiz', 'doktorlar',
    'الفريق', 'الأطباء', 'nuestro-equipo', 'nuestro equipo', 'equipo', 'il-team',
    'medewerkers', 'specialists', 'spécialistes', 'team-member', 'nos-dentistes',
    'nos dentistes', 'nos-medecins', 'nos medecins', 'notre-cabinet', 'notre cabinet'
  ]
};

const EXCLUDED_SEGMENTS = [
  'login', 'log-in', 'signin', 'sign-in', 'signup', 'sign-up', 'logout', 'log-out',
  'register', 'registration', 'inscription', 'cart', 'panier', 'checkout', 'commande',
  'account', 'compte', 'mon-compte', 'admin', 'wp-admin', 'wp-login', 'wp-json',
  'xmlrpc', 'search', 'recherche', 'feed', 'rss', 'sitemap', 'tag', 'tags', 'category',
  'categories', 'author', 'print', 'share', 'wishlist', 'password', 'unsubscribe',
  'preferences', 'calendrier', 'calendar', 'panier', 'wishlist', 'compare', 'comparer'
];

const EXCLUDED_EXTENSIONS = /\.(?:png|jpe?g|gif|svg|webp|ico|bmp|tiff?|css|js|mjs|map|woff2?|ttf|otf|eot|pdf|zip|rar|7z|gz|tar|mp3|wav|ogg|mp4|webm|avi|mov|docx?|xlsx?|pptx?|csv|txt|xml|json)$/i;

function containsKeyword(haystack, keyword) {
  if (!haystack || !keyword) return false;
  const padded = ` ${haystack} `;
  const needle = ` ${keyword} `;
  return padded.includes(needle);
}

function pageKindFromText(text) {
  const normalized = normalizeText(text);
  if (!normalized) return null;
  for (const kind of ['contact', 'about', 'location', 'directory', 'legal']) {
    for (const keyword of PAGE_KEYWORDS[kind]) {
      if (containsKeyword(normalized, normalizeText(keyword))) return kind;
    }
  }
  return null;
}

function classifyPage({ urlInfo, anchorText = '', title = '' }) {
  const path = urlInfo?.path || '/';
  if (path === '/' || path === '') return 'homepage';
  const pathText = normalizeText(decodeURIComponentSafe(path).replace(/[/_-]+/g, ' '));
  const anchor = normalizeText(anchorText);
  const titleText = normalizeText(title);
  const kind = pageKindFromText(pathText) || pageKindFromText(anchor) ||
    pageKindFromText(titleText);
  return kind || 'other';
}

function decodeURIComponentSafe(value) {
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}

function isExcludedPath(path) {
  if (!path) return false;
  if (EXCLUDED_EXTENSIONS.test(path)) return true;
  const normalized = normalizeText(decodeURIComponentSafe(path).replace(/[/_-]+/g, ' '));
  for (const segment of EXCLUDED_SEGMENTS) {
    if (containsKeyword(normalized, normalizeText(segment))) return true;
  }
  return false;
}

function branchNameMatch(urlInfo, anchorText, businesses) {
  if (!Array.isArray(businesses) || businesses.length === 0) return { matched: false, tokens: [] };
  const { nameTokens } = require('./ranking');
  const pathText = normalizeText(decodeURIComponentSafe(urlInfo?.path || '').replace(/[/_-]+/g, ' '));
  const anchor = normalizeText(anchorText || '');
  const matchedTokens = [];
  for (const business of businesses) {
    for (const token of nameTokens(business.canonicalName || business.canonical_name || '')) {
      if (containsKeyword(pathText, token) || containsKeyword(anchor, token)) {
        matchedTokens.push(token);
      }
    }
  }
  return { matched: matchedTokens.length > 0, tokens: [...new Set(matchedTokens)] };
}

function scoreLink({ urlInfo, anchorText = '', navFooter = false, depth = 0, businesses = [] }) {
  if (!urlInfo) return null;
  if (isExcludedPath(urlInfo.path)) return null;
  const pathText = normalizeText(decodeURIComponentSafe(urlInfo.path || '/').replace(/[/_-]+/g, ' '));
  const anchor = normalizeText(anchorText);
  const pathKind = pageKindFromText(pathText);
  const anchorKind = pageKindFromText(anchor);
  const kind = pathKind || anchorKind;
  const branch = branchNameMatch(urlInfo, anchorText, businesses);
  let priority = 0;
  let pageKind = kind || 'other';
  let reason = kind ? `keyword:${kind}` : null;
  const base = { contact: 100, location: 90, branch: 85, about: 80, directory: 75, legal: 60 };
  if (kind) priority += base[kind];
  if (anchorKind && pathKind && anchorKind !== pathKind) priority += 5;
  if (branch.matched) {
    priority += 60;
    if (!kind) pageKind = 'branch';
    reason = reason ? `${reason}+branch_name` : 'branch_name';
  }
  if (navFooter) {
    priority += 15;
    if (!reason) reason = 'nav_or_footer_link';
  }
  if (!kind && !branch.matched && navFooter && depth === 0) priority = Math.max(priority, 25);
  if (!kind && !branch.matched && !navFooter) return null;
  if (depth > 0) priority -= depth * 4;
  if (priority < 20) return null;
  return {
    priority,
    pageKind,
    reason: reason || 'internal_link',
    branchTokens: branch.tokens
  };
}

module.exports = {
  PAGE_KEYWORDS,
  EXCLUDED_SEGMENTS,
  EXCLUDED_EXTENSIONS,
  classifyPage,
  pageKindFromText,
  isExcludedPath,
  scoreLink,
  containsKeyword,
  decodeURIComponentSafe
};
