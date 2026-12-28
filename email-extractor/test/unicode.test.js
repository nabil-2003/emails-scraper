'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { extractPage } = require('../src/extract');
const { EmailExtractorRepository } = require('../src/repository');
const { ExtractionService } = require('../src/service');
const {
  hasUnpairedSurrogate,
  sanitizeJson,
  truncateUnicode
} = require('../src/unicode');

const EMOJI = '\uD83D\uDE00';
const HIGH = '\uD800';
const LOW = '\uDE00';

function parsedContext(parameters) {
  return JSON.parse(parameters[12]);
}

test('UTF-16 truncation keeps complete emoji pairs and drops isolated surrogates', () => {
  assert.equal(truncateUnicode(`${'a'.repeat(299)}${EMOJI}`, 300), 'a'.repeat(299));
  assert.equal(truncateUnicode(`${'a'.repeat(298)}${EMOJI}`, 300), `${'a'.repeat(298)}${EMOJI}`);
  assert.equal(truncateUnicode(`${HIGH}info@clinique.ma${LOW}`, 80), 'info@clinique.ma');
  assert.equal(truncateUnicode(`مراكش ${EMOJI} info@clinique.ma\u0000`, 80), `مراكش ${EMOJI} info@clinique.ma`);
  assert.equal(hasUnpairedSurrogate(truncateUnicode(HIGH + EMOJI + LOW, 1)), false);
  assert.equal(JSON.stringify({ snippet: HIGH }).includes('\\ud800'), true);
  assert.equal(hasUnpairedSurrogate(sanitizeJson({ snippet: HIGH }).snippet), false);
});

test('insertObservation parameter $13 is valid jsonb and keeps nested evidence', async () => {
  let parameters;
  const repository = new EmailExtractorRepository({
    query: async (_sql, values) => { parameters = values; return { rows: [{ observation_id: 'obs' }] }; }
  });
  const raw = {
    snippet: `${HIGH}bonjour${EMOJI}`,
    href: `mailto:info@clinique.ma${LOW}`,
    nested: {
      headings: ['مراكش', `${EMOJI} contact`],
      note: 'café\u0000'
    }
  };
  await repository.insertObservation({
    emailId: 'email-1',
    jobId: 'job-1',
    websiteId: 'web-1',
    websiteTaskId: 'task-1',
    pageTaskId: 'page-1',
    sourceUrl: `https://clinique.ma/${HIGH}`,
    pageFinalUrl: 'https://clinique.ma/contact',
    pageKind: 'contact',
    originalValue: `info@clinique.ma${LOW}`,
    extractionMethod: 'visible_text',
    fetchMethod: 'http',
    context: raw
  });
  const context = parsedContext(parameters);
  assert.equal(hasUnpairedSurrogate(parameters[12]), false);
  assert.equal(context.snippet, `bonjour${EMOJI}`);
  assert.equal(context.href, 'mailto:info@clinique.ma');
  assert.deepEqual(context.nested.headings, ['مراكش', `${EMOJI} contact`]);
  assert.equal(context.nested.note, 'café');
  assert.equal(parameters[6], 'https://clinique.ma/');
  assert.equal(parameters[9], 'info@clinique.ma');
  assert.equal(hasUnpairedSurrogate(JSON.parse(JSON.stringify(raw)).snippet), true);
});

test('a heading truncated on a surrogate pair does not keep a lone high surrogate', () => {
  const heading = `${'ا'.repeat(299)}${EMOJI}`;
  const html = `<html><body><h1>${heading}</h1><p>info@clinique.ma</p></body></html>`;
  const result = extractPage(html, 'https://clinique.ma/');
  assert.equal(result.metadata.headings[0], 'ا'.repeat(299));
  assert.equal(hasUnpairedSurrogate(result.metadata.headings[0]), false);
  assert.equal(result.occurrences[0].normalizedEmail, 'info@clinique.ma');
});

test('a 22P02 observation does not fail the website task or drop the next email', async () => {
  const calls = [];
  const repository = {
    findOrCreateEmail: async () => ({
      email_id: 'email-1', local_part: 'info', domain: 'clinique.ma',
      registered_domain: 'clinique.ma', role: 'professional_generic',
      is_external_provider: false, validation_status: 'pending'
    }),
    insertObservation: async (row) => {
      calls.push(row.extractionMethod);
      if (row.context.snippet === HIGH) {
        const error = new Error('invalid input syntax for type json');
        error.code = '22P02';
        error.detail = 'Unicode low surrogate must follow a high surrogate.';
        throw error;
      }
      return { observation_id: 'ok' };
    },
    recordAnomaly: async (_jobId, code) => { calls.push(code); },
    updateEmailQuality: async () => {},
    upsertWebsiteEmail: async () => {},
    upsertBusinessEmail: async () => {}
  };
  const service = Object.create(ExtractionService.prototype);
  service.repository = repository;
  await service.persistPageEmails({
    job: { job_id: 'job-1' },
    websiteTask: { website_id: 'web-1', task_id: 'task-1', businesses: [] },
    pageTask: { page_task_id: 'page-1', normalized_url: 'https://clinique.ma/' },
    siteInfo: { hostname: 'clinique.ma', registeredDomain: 'clinique.ma', path: '/' },
    pageInfo: { path: '/', pageKind: 'contact' },
    sourceUrl: 'https://clinique.ma/',
    pageFinalUrl: 'https://clinique.ma/',
    pageKind: 'contact',
    fetchMethod: 'http',
    extraction: {
      occurrences: [
        { normalizedEmail: 'info@clinique.ma', originalValue: 'info@clinique.ma', extractionMethod: 'visible_text', context: { snippet: HIGH, localPart: 'info', domain: 'clinique.ma', role: 'professional_generic' } },
        { normalizedEmail: 'info@clinique.ma', originalValue: 'info@clinique.ma', extractionMethod: 'mailto', context: { href: 'mailto:info@clinique.ma', localPart: 'info', domain: 'clinique.ma', role: 'professional_generic' } }
      ]
    }
  });
  assert.deepEqual(calls, ['visible_text', 'observation_unicode', 'mailto']);
  assert.equal(calls.includes('website_task_error'), false);
});
