'use strict';

const { normalizeText, FREE_EMAIL_DOMAINS } = require('./normalize');

const GENERIC_NAME_TOKENS = new Set([
  'dental', 'dentaire', 'dentiste', 'dentistes', 'dentisterie', 'dentist', 'dentistry',
  'clinic', 'clinique', 'clinica', 'clinique', 'centre', 'center', 'centro', 'cabinet',
  'dr', 'docteur', 'doctor', 'doctors', 'medical', 'medicale', 'medecin', 'medecins',
  'sante', 'santé', 'health', 'care', 'spa', 'hotel', 'restaurant', 'cafe', 'café',
  'salon', 'beauty', 'beaute', 'beauté', 'auto', 'group', 'groupe', 'company',
  'compagnie', 'sarl', 'sas', 'sa', 'bv', 'llc', 'inc', 'ltd', 'limited', 'services',
  'service', 'solutions', 'solution', 'marrakech', 'amsterdam', 'istanbul', 'casablanca',
  'morocco', 'maroc', 'netherlands', 'pays', 'bas', 'turkey', 'turkiye', 'turquie',
  'the', 'and', 'for', 'les', 'des', 'du', 'de', 'la', 'le', 'et', 'of', 'el', 'al',
  'bin', 'ben', 'office', 'offices', 'bureau', 'succursale', 'branch', 'agence'
]);

const ROLE_SCORES = {
  professional_generic: 25,
  professional_specific: 22,
  personal: 15,
  technical: 0,
  no_reply: -20
};

const VALIDATION_SCORES = {
  domain_valid: 25,
  syntax_valid: 10,
  temporary_failure: 5,
  pending: 0,
  invalid_syntax: 0,
  invalid_domain: 0,
  no_mail_route: 0,
  null_mx: 0
};

const PAGE_KIND_SCORES = {
  contact: 15,
  location: 13,
  branch: 13,
  directory: 10,
  about: 10,
  legal: 8,
  homepage: 5,
  other: 2
};

const METHOD_SCORES = {
  mailto: 5,
  json_ld: 4,
  structured_data: 4,
  visible_text: 3,
  rendered_dom: 3,
  text_representation: 1
};

const ASSOCIATION_STATUS_RANK = {
  confirmed: 4,
  likely: 3,
  uncertain: 2,
  rejected: 1
};

function nameTokens(name) {
  const normalized = normalizeText(name);
  if (!normalized) return [];
  const tokens = normalized.split(' ').filter((token) => {
    if (!token) return false;
    if (GENERIC_NAME_TOKENS.has(token)) return false;
    if (/^[a-z0-9]+$/.test(token)) return token.length >= 3;
    return token.length >= 2;
  });
  return [...new Set(tokens)];
}

function field(obj, camel, snake) {
  if (!obj) return undefined;
  return obj[camel] !== undefined ? obj[camel] : obj[snake];
}

function domainMatch(email, website) {
  const websiteDomain = field(website, 'registeredDomain', 'registered_domain') ||
    field(website, 'hostname', 'hostname');
  const websiteHost = field(website, 'hostname', 'hostname');
  const emailDomain = field(email, 'domain', 'domain') ||
    String(field(email, 'normalizedEmail', 'normalized_email') || '').split('@')[1];
  const emailRegistered = field(email, 'registeredDomain', 'registered_domain') || emailDomain;
  if (!websiteDomain) {
    if (FREE_EMAIL_DOMAINS.has(emailRegistered)) return { type: 'external_provider', score: 10 };
    return { type: 'unknown', score: 0 };
  }
  if (emailRegistered === websiteDomain || emailDomain === websiteDomain ||
      emailDomain === websiteHost || emailDomain.endsWith(`.${websiteDomain}`)) {
    return { type: 'matching_domain', score: 20 };
  }
  if (FREE_EMAIL_DOMAINS.has(emailRegistered) || FREE_EMAIL_DOMAINS.has(emailDomain)) {
    return { type: 'external_provider', score: 10 };
  }
  return { type: 'third_party', score: 0 };
}

function pageHaystacks(page = {}) {
  const pathText = normalizeText(String(field(page, 'path', 'path') || '').replace(/[/_-]+/g, ' '));
  const title = normalizeText(field(page, 'title', 'title'));
  const description = normalizeText(field(page, 'description', 'description'));
  const headings = normalizeText(Array.isArray(page.headings) ? page.headings.join(' ') : (page.headings || ''));
  const excerpt = normalizeText(field(page, 'textExcerpt', 'text_excerpt'));
  const anchor = normalizeText(field(page, 'anchorText', 'anchor_text'));
  return {
    pathText,
    title,
    headings,
    description,
    excerpt,
    anchor,
    allText: `${title} ${headings} ${description} ${excerpt}`
  };
}

function computeBusinessBranchEvidence({ business, website, page, email }) {
  const name = field(business, 'canonicalName', 'canonical_name') || '';
  const tokens = nameTokens(name);
  const normalizedName = normalizeText(name);
  if (!tokens.length) return { score: 0, matchedTokens: [], signals: [] };
  const emailLocal = normalizeText(String(field(email, 'localPart', 'local_part') ||
    String(field(email, 'normalizedEmail', 'normalized_email') || '').split('@')[0] || ''));
  const websitePath = normalizeText(String(field(website, 'path', 'path') || '').replace(/[/_-]+/g, ' '));
  const hay = pageHaystacks(page);
  const signals = [];
  const matchedTokens = [];
  let score = 0;
  let pathHits = 0;
  for (const token of tokens) {
    let matched = false;
    if (` ${hay.pathText} `.includes(` ${token} `) || ` ${websitePath} `.includes(` ${token} `)) {
      pathHits += 1;
      matched = true;
      signals.push(`path:${token}`);
    }
    if (` ${emailLocal} `.includes(` ${token} `)) {
      matched = true;
      score += 30;
      signals.push(`email_local:${token}`);
    }
    if (` ${hay.title} ${hay.headings} `.includes(` ${token} `)) {
      matched = true;
      score += 25;
      signals.push(`title_or_heading:${token}`);
    }
    if (` ${hay.description} ${hay.excerpt} `.includes(` ${token} `)) {
      matched = true;
      score += 12;
      signals.push(`page_text:${token}`);
    }
    if (` ${hay.anchor} `.includes(` ${token} `)) {
      matched = true;
      score += 15;
      signals.push(`anchor:${token}`);
    }
    if (matched) matchedTokens.push(token);
  }
  if (pathHits > 0) {
    score += Math.min(60, pathHits * 40);
    signals.push(`path_hits:${pathHits}`);
  }
  if (normalizedName && hay.pathText.includes(normalizedName)) {
    score += 20;
    signals.push('full_name_in_path');
  }
  if (normalizedName && websitePath.includes(normalizedName)) {
    score += 20;
    signals.push('full_name_in_website_path');
  }
  return {
    score: Math.min(100, score),
    matchedTokens: [...new Set(matchedTokens)],
    signals: [...new Set(signals)]
  };
}

function computeAssociation({ email, website, page = {}, businesses = [] }) {
  const list = Array.isArray(businesses) ? businesses.filter(Boolean) : [];
  if (!list.length) return [];
  const match = domainMatch(email, website);
  if (list.length === 1) {
    const business = list[0];
    const evidence = computeBusinessBranchEvidence({ business, website, page, email });
    let status;
    if (match.type === 'third_party') status = 'uncertain';
    else if (match.type === 'matching_domain' || match.type === 'external_provider') status = 'confirmed';
    else status = 'likely';
    const associationScore = Math.min(100, 55 + match.score + Math.round(evidence.score * 0.2));
    return [{
      business,
      status,
      associationScore,
      evidence: {
        reason: status === 'uncertain' ? 'third_party_domain' : 'single_business_website',
        domainMatch: match.type,
        domainScore: match.score,
        branchEvidence: evidence,
        sharedWebsite: false
      }
    }];
  }
  const ranked = list.map((business) => ({
    business,
    evidence: computeBusinessBranchEvidence({ business, website, page, email })
  })).sort((a, b) => b.evidence.score - a.evidence.score);
  const top = ranked[0];
  const second = ranked[1];
  if (top.evidence.score >= 20 && (!second || top.evidence.score - second.evidence.score >= 10)) {
    const status = top.evidence.score >= 40 || match.type === 'matching_domain' ? 'confirmed' : 'likely';
    const associationScore = Math.min(100, 45 + Math.round(top.evidence.score * 0.5) + Math.round(match.score * 0.5));
    return [{
      business: top.business,
      status,
      associationScore,
      evidence: {
        reason: 'branch_evidence',
        domainMatch: match.type,
        domainScore: match.score,
        branchEvidence: top.evidence,
        competingEvidence: ranked.slice(1).map((item) => ({
          businessId: field(item.business, 'businessId', 'business_id'),
          score: item.evidence.score
        })),
        sharedWebsite: true
      }
    }];
  }
  const ambiguousReason = top.evidence.score > 0
    ? 'shared_website_ambiguous_branch_evidence'
    : 'shared_website_no_branch_evidence';
  return list.map((business) => {
    const item = ranked.find((entry) => entry.business === business);
    return {
      business,
      status: 'uncertain',
      associationScore: Math.min(40, 15 + Math.round((item?.evidence.score || 0) * 0.25)),
      evidence: {
        reason: ambiguousReason,
        domainMatch: match.type,
        domainScore: match.score,
        branchEvidence: item?.evidence || { score: 0, matchedTokens: [], signals: [] },
        sharedWebsite: true,
        linkedBusinessCount: list.length
      }
    };
  });
}

function computeEmailQuality({
  email = {},
  website = {},
  page = {},
  extractionMethod = 'visible_text',
  validationStatus = 'pending',
  role = null,
  isExternalProvider = null,
  association = null
}) {
  const effectiveRole = role || field(email, 'role', 'role') || 'personal';
  const effectiveValidation = validationStatus || field(email, 'validationStatus', 'validation_status') || 'pending';
  const effectiveExternal = isExternalProvider === null
    ? Boolean(field(email, 'isExternalProvider', 'is_external_provider'))
    : Boolean(isExternalProvider);
  const match = domainMatch(email, website);
  const pageKind = field(page, 'pageKind', 'page_kind') || 'other';
  const breakdown = {
    validation: VALIDATION_SCORES[effectiveValidation] ?? 0,
    role: ROLE_SCORES[effectiveRole] ?? 0,
    domainMatch: match.score,
    pageRelevance: PAGE_KIND_SCORES[pageKind] ?? 2,
    association: 0,
    extractionMethod: METHOD_SCORES[extractionMethod] ?? 2,
    penalties: 0
  };
  if (match.type === 'third_party') breakdown.penalties -= 15;
  if (effectiveRole === 'no_reply') breakdown.penalties -= 5;
  if (effectiveRole === 'technical') breakdown.penalties -= 3;
  if (effectiveExternal && effectiveRole === 'professional_generic') breakdown.domainMatch = Math.max(breakdown.domainMatch, 10);
  if (association) {
    const status = field(association, 'status', 'status');
    const evidence = field(association, 'evidence', 'evidence') || {};
    const shared = Boolean(evidence.sharedWebsite);
    const branchScore = evidence.branchEvidence?.score || 0;
    if (status === 'confirmed' || status === 'likely') {
      if (shared) breakdown.association = Math.min(15, Math.round(branchScore / 4));
      else breakdown.association = 8;
    } else {
      breakdown.association = 0;
    }
  }
  const raw = Object.values(breakdown).reduce((sum, value) => sum + value, 0);
  const score = Math.max(0, Math.min(100, raw));
  return { score, breakdown, domainMatch: match };
}

function associationStatusRank(status) {
  return ASSOCIATION_STATUS_RANK[status] || 0;
}

function isQualifiedAssociation(association, email) {
  const status = field(association, 'status', 'status');
  const validation = field(email, 'validationStatus', 'validation_status');
  const role = field(email, 'role', 'role') || 'personal';
  return ['confirmed', 'likely'].includes(status) &&
    validation === 'domain_valid' &&
    !['no_reply', 'technical'].includes(role);
}

function comparePreferredEmails(a, b) {
  const statusDiff = associationStatusRank(field(b, 'associationStatus', 'status')) -
    associationStatusRank(field(a, 'associationStatus', 'status'));
  if (statusDiff !== 0) return statusDiff;
  const qualityDiff = Number(field(b, 'qualityScore', 'quality_score') || 0) -
    Number(field(a, 'qualityScore', 'quality_score') || 0);
  if (qualityDiff !== 0) return qualityDiff;
  const validationDiff = (VALIDATION_SCORES[field(b, 'validationStatus', 'validation_status')] ?? 0) -
    (VALIDATION_SCORES[field(a, 'validationStatus', 'validation_status')] ?? 0);
  if (validationDiff !== 0) return validationDiff;
  const emailA = field(a, 'normalizedEmail', 'normalized_email') || '';
  const emailB = field(b, 'normalizedEmail', 'normalized_email') || '';
  return emailA.localeCompare(emailB);
}

module.exports = {
  GENERIC_NAME_TOKENS,
  ROLE_SCORES,
  VALIDATION_SCORES,
  PAGE_KIND_SCORES,
  METHOD_SCORES,
  ASSOCIATION_STATUS_RANK,
  nameTokens,
  domainMatch,
  computeBusinessBranchEvidence,
  computeAssociation,
  computeEmailQuality,
  associationStatusRank,
  isQualifiedAssociation,
  comparePreferredEmails
};
