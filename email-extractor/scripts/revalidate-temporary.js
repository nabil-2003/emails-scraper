'use strict';

const { Pool } = require('pg');
const { loadConfig } = require('../src/config');
const { EmailExtractorRepository } = require('../src/repository');
const { DnsValidator } = require('../src/dns');
const { DohResolver } = require('../src/doh-resolver');

async function main() {
  const jobId = process.argv[2];
  if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(jobId || '')) {
    throw new Error('Usage: node email-extractor/scripts/revalidate-temporary.js <source-job-uuid>');
  }
  const config = loadConfig();
  if (!config.databaseUrl) throw new Error('DATABASE_URL is required');
  const pool = new Pool({ connectionString: config.databaseUrl, max: config.databasePoolSize });
  try {
    const repository = new EmailExtractorRepository(pool);
    if (!await repository.getJob(jobId)) throw new Error('Source job was not found');
    const uncachedRepository = Object.create(repository);
    uncachedRepository.getDnsCache = async (hostname, type) => {
      const row = await repository.getDnsCache(hostname, type);
      return row?.status === 'tempfail' ? null : row;
    };
    const validator = new DnsValidator({ repository: uncachedRepository, config, resolver: new DohResolver({ config }) });
    const emails = await repository.getTemporaryEmailsForJob(jobId, 10000);
    let updated = 0;
    for (const email of emails) {
      const result = await validator.validateEmail(email.normalized_email);
      await repository.updateEmailValidation(email.email_id, result, {
        jobId, retrySeconds: config.validationRetrySeconds
      });
      updated++;
    }
    console.log(JSON.stringify({ sourceJobId: jobId, selected: emails.length, updated }));
  } finally {
    await pool.end();
  }
}

main().catch((error) => { console.error(error); process.exitCode = 1; });
