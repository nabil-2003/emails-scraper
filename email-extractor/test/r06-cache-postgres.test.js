'use strict';

const { test } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Pool } = require('pg');
const { EmailExtractorRepository, runMigrations } = require('../src/repository');

test('parsed cache compaction releases HTML while retaining reusable extraction', {
  skip: !process.env.TEST_DATABASE_URL && 'TEST_DATABASE_URL is required'
}, async () => {
  const pool = new Pool({ connectionString: process.env.TEST_DATABASE_URL });
  const repo = new EmailExtractorRepository(pool);
  const id = randomUUID();
  const parsedUrl = `https://parsed-${id}.example/`;
  const legacyUrl = `https://legacy-${id}.example/`;
  try {
    await runMigrations(pool);
    await repo.upsertCacheSuccess({ normalizedUrl: parsedUrl, httpStatus: 200,
      finalUrl: parsedUrl, contentType: 'text/html', fetchMethod: 'http',
      html: '<p>contact@example.org</p>', htmlBytes: 26,
      extraction: { occurrences: [{ email: 'contact@example.org' }], metadata: {}, links: [] },
      expiresAt: new Date(Date.now() + 3600000) });
    await repo.upsertCacheSuccess({ normalizedUrl: legacyUrl, httpStatus: 200,
      finalUrl: legacyUrl, contentType: 'text/html', fetchMethod: 'http',
      html: '<p>legacy@example.org</p>', htmlBytes: 25, extraction: {},
      expiresAt: new Date(Date.now() + 3600000) });
    assert.equal(await repo.compactParsedCacheHtmlBatch(1), 1);
    const parsed = await repo.getFreshCache(parsedUrl);
    assert.equal(parsed.html, null);
    assert.equal(parsed.extraction.occurrences[0].email, 'contact@example.org');
    assert.ok((await repo.getFreshCache(legacyUrl)).html);
    assert.equal(await repo.compactParsedCacheHtmlBatch(1), 0);
  } finally {
    await pool.query(`DELETE FROM email_extractor.crawl_cache
      WHERE normalized_url = ANY($1)`, [[parsedUrl, legacyUrl]]);
    await pool.end();
  }
});
