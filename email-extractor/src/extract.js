'use strict';

const cheerio = require('cheerio');
const {
  normalizeEmail,
  classifyEmail,
  normalizePageUrl,
  isSameSite,
  extractEmailMatches
} = require('./normalize');
const { scoreLink } = require('./discovery');
const { truncateUnicode } = require('./unicode');

function cleanText(value) {
  return String(value || '').replace(/\s+/g, ' ').trim();
}

function snippetAround(text, needle, radius = 70) {
  const index = text.indexOf(needle);
  if (index < 0) return text.slice(0, radius * 2);
  return text.slice(Math.max(0, index - radius), Math.min(text.length, index + needle.length + radius));
}

function walkJson(value, onString, depth = 0) {
  if (depth > 12 || value === null || value === undefined) return;
  if (typeof value === 'string') {
    onString(value);
    return;
  }
  if (Array.isArray(value)) {
    for (const item of value) walkJson(item, onString, depth + 1);
    return;
  }
  if (typeof value === 'object') {
    for (const [key, item] of Object.entries(value)) {
      if (typeof item === 'string' && /email|mail|courriel/i.test(key)) {
        onString(item);
      } else {
        walkJson(item, onString, depth + 1);
      }
    }
  }
}

function extractPage(html, pageUrl, options = {}) {
  const {
    rendered = false,
    maxTextExcerptChars = 2000,
    maxLinks = 500,
    businesses = []
  } = options;
  const pageInfo = normalizePageUrl(pageUrl);
  const $ = cheerio.load(String(html || ''), { decodeEntities: true });
  const occurrences = new Map();
  const filtered = { total: 0, byReason: {}, samples: {} };

  function addEmail(rawValue, method, context = {}) {
    if (rawValue === null || rawValue === undefined) return;
    const raw = String(rawValue).trim();
    if (!raw) return;
    const normalized = normalizeEmail(raw);
    if (!normalized.valid) {
      filtered.total += 1;
      const reason = `invalid_${normalized.reason || 'syntax'}`;
      filtered.byReason[reason] = (filtered.byReason[reason] || 0) + 1;
      if (!filtered.samples[reason]) filtered.samples[reason] = [];
      if (filtered.samples[reason].length < 5) filtered.samples[reason].push(truncateUnicode(raw, 200));
      return;
    }
    const classified = classifyEmail(normalized.normalized);
    if (!classified.accepted) {
      filtered.total += 1;
      const reason = classified.reason;
      filtered.byReason[reason] = (filtered.byReason[reason] || 0) + 1;
      if (!filtered.samples[reason]) filtered.samples[reason] = [];
      if (filtered.samples[reason].length < 5) filtered.samples[reason].push(truncateUnicode(raw, 200));
      return;
    }
    const key = `${method}|${normalized.normalized}`;
    if (!occurrences.has(key)) {
      occurrences.set(key, {
        normalizedEmail: normalized.normalized,
        originalValue: truncateUnicode(raw, 320),
        extractionMethod: method,
        context: {
          ...context,
          role: classified.role,
          roleToken: classified.roleToken,
          isExternalProvider: classified.isExternalProvider,
          domain: normalized.domain,
          registeredDomain: normalized.registeredDomain,
          localPart: normalized.localPart
        }
      });
    }
  }

  // 1. mailto: links
  $('a[href], area[href]').each((_index, element) => {
    const href = ($(element).attr('href') || '').trim();
    if (!/^mailto:/i.test(href)) return;
    const addressPart = href.slice(7).split('?')[0];
    let decoded = addressPart;
    try {
      decoded = decodeURIComponent(addressPart);
    } catch {
      // Keep raw address part.
    }
    for (const recipient of decoded.split(',')) {
      addEmail(recipient, 'mailto', { href: truncateUnicode(href, 320), tag: element.tagName });
    }
  });

  // 2. JSON-LD and embedded JSON structured data.
  $('script').each((_index, element) => {
    const type = ($(element).attr('type') || '').toLowerCase();
    const id = ($(element).attr('id') || '').toLowerCase();
    const isLd = type.includes('ld+json');
    const isJson = type === 'application/json' || type.includes('+json') || id.includes('__next_data__');
    if (!isLd && !isJson) return;
    const raw = $(element).html() || '';
    if (!raw.trim() || raw.length > 1000000) return;
    let parsed;
    try {
      parsed = JSON.parse(raw.trim().replace(/^<!--/, '').replace(/-->$/, ''));
    } catch {
      return;
    }
    const method = isLd ? 'json_ld' : 'structured_data';
    walkJson(parsed, (value) => {
      for (const match of extractEmailMatches(value)) {
        addEmail(match, method, { source: 'json_script' });
      }
    });
  });

  // 3. Microdata, meta tags and data attributes.
  $('[itemprop]').each((_index, element) => {
    const itemprop = ($(element).attr('itemprop') || '').toLowerCase();
    if (!itemprop.includes('email')) return;
    const value = $(element).attr('content') || $(element).text() || $(element).attr('href') || '';
    const text = String(value).trim();
    if (/^mailto:/i.test(text)) {
      addEmail(text.slice(7).split('?')[0], 'structured_data', { tag: element.tagName, itemprop });
    } else {
      addEmail(text, 'structured_data', { tag: element.tagName, itemprop });
    }
  });
  $('meta[content]').each((_index, element) => {
    const key = `${$(element).attr('name') || ''} ${$(element).attr('property') || ''} ${$(element).attr('itemprop') || ''}`.toLowerCase();
    if (!key.includes('email')) return;
    const content = $(element).attr('content') || '';
    for (const match of extractEmailMatches(content)) {
      addEmail(match, 'structured_data', { tag: 'meta' });
    }
  });
  $('[data-email]').each((_index, element) => {
    addEmail($(element).attr('data-email'), 'structured_data', { tag: element.tagName, attribute: 'data-email' });
  });

  // 4. Link discovery before stripping script/style nodes.
  const linksByUrl = new Map();
  $('a[href], area[href]').each((_index, element) => {
    if (linksByUrl.size >= maxLinks * 4) return;
    const href = ($(element).attr('href') || '').trim();
    if (!href || /^(?:#|mailto:|tel:|javascript:|data:|sms:|whatsapp:)/i.test(href)) return;
    const urlInfo = normalizePageUrl(href, pageUrl);
    if (!urlInfo) return;
    if (!pageInfo || !isSameSite(urlInfo, pageInfo)) return;
    if (urlInfo.url === pageInfo.url) return;
    const anchorText = truncateUnicode(cleanText([
      $(element).text(),
      $(element).attr('title'),
      $(element).attr('aria-label')
    ].filter(Boolean).join(' ')), 300);
    const navFooter = $(element).closest('nav, header, footer').length > 0;
    const scored = scoreLink({
      urlInfo,
      anchorText,
      navFooter,
      depth: 0,
      businesses
    });
    if (!scored) return;
    const existing = linksByUrl.get(urlInfo.url);
    if (!existing || scored.priority > existing.priority) {
      linksByUrl.set(urlInfo.url, {
        url: urlInfo.url,
        urlInfo,
        anchorText,
        navFooter,
        priority: scored.priority,
        pageKind: scored.pageKind,
        reason: scored.reason,
        branchTokens: scored.branchTokens
      });
    }
  });
  const links = [...linksByUrl.values()]
    .sort((a, b) => b.priority - a.priority || a.url.localeCompare(b.url))
    .slice(0, maxLinks);

  // 5. Visible text and textual obfuscation handling.
  const title = cleanText($('title').first().text());
  const description = cleanText(
    $('meta[name="description"]').attr('content') ||
    $('meta[property="og:description"]').attr('content') ||
    $('meta[name="twitter:description"]').attr('content') ||
    ''
  );
  const headings = [];
  $('h1, h2, h3').each((_index, element) => {
    const text = cleanText($(element).text());
    if (text && !headings.includes(text) && headings.length < 12) headings.push(truncateUnicode(text, 300));
  });
  const language = truncateUnicode(($('html').attr('lang') || '').trim(), 32) || null;
  $('script, style, noscript, template, svg').remove();
  $('br').replaceWith(' ');
  $('p, div, li, ul, ol, tr, td, th, table, h1, h2, h3, h4, h5, h6, section, article, header, footer, nav, address, blockquote')
    .each((_index, element) => {
      $(element).prepend(' ').append(' ');
    });
  const visibleText = cleanText($('body').text() || $.root().text());
  const method = rendered ? 'rendered_dom' : 'visible_text';
  for (const match of extractEmailMatches(visibleText)) {
    addEmail(match, method, { snippet: truncateUnicode(snippetAround(visibleText, match), 240) });
  }

  const obfuscatedPatterns = [
    /([A-Za-z0-9._%+-]{1,64})\s*(?:\[at\]|\(at\)|\{at\}|<at>|&#64;|&#x40;)\s*([A-Za-z0-9-]+(?:\s*(?:\[dot\]|\(dot\)|\{dot\}|<dot>|\.)\s*[A-Za-z0-9-]+)+)/gi,
    /([A-Za-z0-9._%+-]{2,64})\s+at\s+([A-Za-z0-9-]{2,}(?:\s+dot\s+[A-Za-z0-9-]{2,})+)/gi
  ];
  for (const pattern of obfuscatedPatterns) {
    pattern.lastIndex = 0;
    let match;
    while ((match = pattern.exec(visibleText)) !== null) {
      const domain = match[2]
        .replace(/\s*(?:\[dot\]|\(dot\)|\{dot\}|<dot>|\.)\s*/gi, '.')
        .replace(/\s+dot\s+/gi, '.')
        .replace(/\s+/g, '');
      const candidate = `${match[1]}@${domain}`;
      addEmail(candidate, 'text_representation', { snippet: truncateUnicode(match[0], 200) });
    }
  }

  return {
    occurrences: [...occurrences.values()],
    links,
    metadata: {
      title,
      description,
      headings,
      textExcerpt: truncateUnicode(visibleText, maxTextExcerptChars),
      language,
      rendered: Boolean(rendered),
      visibleTextLength: visibleText.length
    },
    filtered
  };
}

function needsBrowserFallback({ html, status, occurrences = [], links = [], metadata = {} }) {
  if (status !== 200) return false;
  const source = String(html || '');
  if (!source) return false;
  const hasScripts = /<script\b/i.test(source);
  const appMarkers = /id=["'](?:root|app|__next|__nuxt)["']|ng-app|data-reactroot|data-v-app|__NEXT_DATA__|__NUXT__/i.test(source);
  const noscript = /<noscript\b[^>]*>[\s\S]{0,500}?(?:javascript|enable js|activer|activa)/i.test(source);
  const visibleLength = metadata.visibleTextLength ?? source.length;
  if (occurrences.length > 0 && links.length >= 3 && visibleLength > 400) return false;
  if ((hasScripts && appMarkers) && (visibleLength < 600 || occurrences.length === 0)) return true;
  if (hasScripts && noscript && visibleLength < 800) return true;
  if (hasScripts && occurrences.length === 0 && links.length === 0 && visibleLength < 300) return true;
  return false;
}

module.exports = {
  extractPage,
  needsBrowserFallback,
  walkJson,
  cleanText
};
