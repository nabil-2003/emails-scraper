'use strict';

const { Resolver } = require('node:dns').promises;
const { normalizeEmail, classifyEmail } = require('./normalize');
const { AdaptiveSemaphore } = require('./concurrency');

const TEMP_CODES = new Set([
  'ETIMEOUT', 'ESERVFAIL', 'EAI_AGAIN', 'ECONNREFUSED', 'ECANCELLED', 'EREFUSED',
  'EBUSY', 'ELOOP', 'UND_ERR_CONNECT_TIMEOUT'
]);

function isTempCode(code) {
  return TEMP_CODES.has(String(code || ''));
}

function withTimeout(promise, ms, label, signal = null) {
  let timer;
  const timeout = new Promise((_resolve, reject) => {
    timer = setTimeout(() => {
      const error = new Error(`DNS ${label} timeout after ${ms}ms`);
      error.code = 'ETIMEOUT';
      reject(error);
    }, ms);
    timer.unref?.();
  });
  let onAbort;
  const aborted = signal && new Promise((_resolve, reject) => {
    onAbort = () => reject(Object.assign(new Error('DNS validation paused'), { code: 'ECANCELLED' }));
    if (signal.aborted) onAbort();
    else signal.addEventListener('abort', onAbort, { once: true });
  });
  return Promise.race(aborted ? [promise, timeout, aborted] : [promise, timeout]).finally(() => {
    clearTimeout(timer);
    if (onAbort) signal.removeEventListener('abort', onAbort);
  });
}

class DnsValidator {
  constructor({ repository, config, resolver = null, pool = null, logger = null, clock = () => Date.now() }) {
    this.repository = repository;
    this.config = config;
    this.clock = clock;
    this.logger = logger;
    if (resolver) {
      this.resolver = resolver;
    } else {
      const nodeResolver = new Resolver({ timeout: config.dnsTimeoutMs, tries: 1 });
      this.resolver = {
        resolveMx: (domain) => nodeResolver.resolveMx(domain),
        resolve4: (domain) => nodeResolver.resolve4(domain),
        resolve6: (domain) => nodeResolver.resolve6(domain)
      };
    }
    this.pool = pool || new AdaptiveSemaphore({
      max: config.dnsConcurrency,
      min: config.dnsMinConcurrency,
      adaptive: config.adaptiveConcurrency,
      intervalMs: config.adaptiveIntervalMs,
      logger,
      name: 'dns'
    });
    this.inFlight = new Map();
  }

  async cached(hostname, recordType) {
    if (!this.repository?.getDnsCache) return null;
    const row = await this.repository.getDnsCache(hostname, recordType);
    if (!row) return null;
    if (new Date(row.expires_at).getTime() <= this.clock()) return null;
    return row;
  }

  async store(hostname, recordType, { records, status, reason, ttlSeconds, transient, lastSuccessAt }, signal = null) {
    if (signal?.aborted) return;
    if (!this.repository?.upsertDnsCache) return;
    const now = this.clock();
    await this.repository.upsertDnsCache({
      hostname,
      recordType,
      records: records || [],
      status,
      reason: reason || null,
      expiresAt: new Date(now + Math.max(0, ttlSeconds) * 1000).toISOString(),
      transient: Boolean(transient),
      lastSuccessAt: lastSuccessAt || (status === 'ok' ? new Date(now).toISOString() : null)
    });
  }

  async lookupMx(domain, signal = null) {
    if (signal?.aborted) throw Object.assign(new Error('DNS validation paused'), { code: 'ECANCELLED' });
    const key = `mx:${domain}`;
    const cached = await this.cached(domain, 'mx');
    if (signal?.aborted) throw Object.assign(new Error('DNS validation paused'), { code: 'ECANCELLED' });
    if (cached) {
      return {
        status: cached.status,
        reason: cached.reason,
        records: cached.records || [],
        cached: true
      };
    }
    if (this.inFlight.has(key)) {
      const result = await withTimeout(this.inFlight.get(key), this.config.dnsTimeoutMs, 'shared lookup', signal);
      return { ...result, cached: false, deduped: true };
    }
    const promise = this.pool.run(async () => {
      if (signal?.aborted) throw Object.assign(new Error('DNS validation paused'), { code: 'ECANCELLED' });
      try {
        const raw = await withTimeout(this.resolver.resolveMx(domain), this.config.dnsTimeoutMs, 'MX', signal);
        const records = (Array.isArray(raw) ? raw : []).map((item) => ({
          priority: Number(item.priority ?? item.Priority ?? 0),
          exchange: String(item.exchange ?? item.Exchange ?? '').toLowerCase().replace(/\.$/, '')
        })).sort((a, b) => a.priority - b.priority || a.exchange.localeCompare(b.exchange));
        if (!records.length) {
          await this.store(domain, 'mx', {
            records: [], status: 'nodata', reason: 'no_mx_records',
            ttlSeconds: this.config.dnsNegativeTtlSeconds, transient: false
          });
          return { status: 'nodata', reason: 'no_mx_records', records: [] };
        }
        const nonNull = records.filter((record) => record.exchange && record.exchange !== '.');
        if (nonNull.length === 0) {
          await this.store(domain, 'mx', {
            records, status: 'ok', reason: 'null_mx',
            ttlSeconds: raw.ttlSeconds ?? this.config.dnsCacheTtlSeconds, transient: false
          });
          return { status: 'ok', reason: 'null_mx', records };
        }
        await this.store(domain, 'mx', {
          records, status: 'ok', reason: 'mx_present',
          ttlSeconds: raw.ttlSeconds ?? this.config.dnsCacheTtlSeconds, transient: false
        });
        return { status: 'ok', reason: 'mx_present', records };
      } catch (error) {
        if (signal?.aborted) throw error;
        const code = String(error?.code || '');
        if (['ENOTFOUND', 'NXDOMAIN'].includes(code)) {
          await this.store(domain, 'mx', {
            records: [], status: 'nxdomain', reason: code,
            ttlSeconds: this.config.dnsNegativeTtlSeconds, transient: false
          });
          return { status: 'nxdomain', reason: code, records: [] };
        }
        if (code === 'ENODATA' || code === 'ENODOMAIN') {
          await this.store(domain, 'mx', {
            records: [], status: 'nodata', reason: 'no_mx_records',
            ttlSeconds: this.config.dnsNegativeTtlSeconds, transient: false
          });
          return { status: 'nodata', reason: 'no_mx_records', records: [] };
        }
        if (isTempCode(code) || !code) {
          await this.store(domain, 'mx', {
            records: [], status: 'tempfail', reason: code || 'dns_timeout',
            ttlSeconds: this.config.dnsTempTtlSeconds, transient: true
          });
          return { status: 'tempfail', reason: code || 'dns_timeout', records: [] };
        }
        await this.store(domain, 'mx', {
          records: [], status: 'error', reason: code,
          ttlSeconds: this.config.dnsTempTtlSeconds, transient: false
        });
        return { status: 'error', reason: code, records: [] };
      }
    });
    this.inFlight.set(key, promise);
    void promise.finally(() => { if (this.inFlight.get(key) === promise) this.inFlight.delete(key); }).catch(() => {});
    return withTimeout(promise, this.config.dnsTimeoutMs * 3, 'queued lookup', signal);
  }

  async lookupAddr(domain, signal = null) {
    if (signal?.aborted) throw Object.assign(new Error('DNS validation paused'), { code: 'ECANCELLED' });
    const key = `addr:${domain}`;
    const cached = await this.cached(domain, 'addr');
    if (signal?.aborted) throw Object.assign(new Error('DNS validation paused'), { code: 'ECANCELLED' });
    if (cached) {
      return {
        status: cached.status,
        reason: cached.reason,
        records: cached.records || [],
        cached: true
      };
    }
    if (this.inFlight.has(key)) {
      const result = await withTimeout(this.inFlight.get(key), this.config.dnsTimeoutMs, 'shared lookup', signal);
      return { ...result, cached: false, deduped: true };
    }
    const promise = this.pool.run(async () => {
      if (signal?.aborted) throw Object.assign(new Error('DNS validation paused'), { code: 'ECANCELLED' });
      const settle = async (fn) => {
        try {
          return { ok: true, values: await withTimeout(fn(domain), this.config.dnsTimeoutMs, 'address', signal) };
        } catch (error) {
          return { ok: false, code: String(error?.code || '') };
        }
      };
      if (signal?.aborted) throw Object.assign(new Error('DNS validation paused'), { code: 'ECANCELLED' });
      const [v4, v6] = await Promise.all([
        settle(this.resolver.resolve4),
        settle(this.resolver.resolve6)
      ]);
      if (signal?.aborted) throw Object.assign(new Error('DNS validation paused'), { code: 'ECANCELLED' });
      const records = [];
      if (v4.ok) for (const address of v4.values || []) records.push({ address, family: 4 });
      if (v6.ok) for (const address of v6.values || []) records.push({ address, family: 6 });
      if (records.length) {
        const ttlSeconds = Math.min(this.config.dnsCacheTtlSeconds,
          ...(v4.ok ? [v4.values.ttlSeconds ?? this.config.dnsCacheTtlSeconds] : []),
          ...(v6.ok ? [v6.values.ttlSeconds ?? this.config.dnsCacheTtlSeconds] : []));
        await this.store(domain, 'addr', {
          records, status: 'ok', reason: 'addresses_present',
          ttlSeconds, transient: false
        });
        return { status: 'ok', reason: 'addresses_present', records };
      }
      const codes = [v4, v6].filter((item) => !item.ok).map((item) => item.code);
      if (codes.some(isTempCode)) {
        await this.store(domain, 'addr', {
          records: [], status: 'tempfail', reason: codes.find(isTempCode),
          ttlSeconds: this.config.dnsTempTtlSeconds, transient: true
        });
        return { status: 'tempfail', reason: codes.find(isTempCode), records: [] };
      }
      if (codes.some((code) => ['ENOTFOUND', 'NXDOMAIN'].includes(code)) && codes.every((code) => ['ENOTFOUND', 'NXDOMAIN', 'ENODATA', 'ENODOMAIN'].includes(code))) {
        if (codes.every((code) => ['ENOTFOUND', 'NXDOMAIN'].includes(code))) {
          await this.store(domain, 'addr', {
            records: [], status: 'nxdomain', reason: 'NXDOMAIN',
            ttlSeconds: this.config.dnsNegativeTtlSeconds, transient: false
          });
          return { status: 'nxdomain', reason: 'NXDOMAIN', records: [] };
        }
      }
      if (codes.every((code) => ['ENODATA', 'ENODOMAIN'].includes(code))) {
        await this.store(domain, 'addr', {
          records: [], status: 'nodata', reason: 'no_address_records',
          ttlSeconds: this.config.dnsNegativeTtlSeconds, transient: false
        });
        return { status: 'nodata', reason: 'no_address_records', records: [] };
      }
      if (codes.some((code) => ['ENOTFOUND', 'NXDOMAIN'].includes(code))) {
        await this.store(domain, 'addr', {
          records: [], status: 'nxdomain', reason: 'NXDOMAIN',
          ttlSeconds: this.config.dnsNegativeTtlSeconds, transient: false
        });
        return { status: 'nxdomain', reason: 'NXDOMAIN', records: [] };
      }
      await this.store(domain, 'addr', {
        records: [], status: 'error', reason: codes.join(',') || 'dns_error',
        ttlSeconds: this.config.dnsTempTtlSeconds, transient: false
      });
      return { status: 'error', reason: codes.join(',') || 'dns_error', records: [] };
    });
    this.inFlight.set(key, promise);
    void promise.finally(() => { if (this.inFlight.get(key) === promise) this.inFlight.delete(key); }).catch(() => {});
    return withTimeout(promise, this.config.dnsTimeoutMs * 3, 'queued lookup', signal);
  }

  async validateEmail(rawEmail, { signal = null } = {}) {
    if (signal?.aborted) throw Object.assign(new Error('DNS validation paused'), { code: 'ECANCELLED' });
    const started = this.clock();
    const parsed = normalizeEmail(rawEmail);
    if (!parsed.valid) {
      return {
        status: 'invalid_syntax',
        reason: parsed.reason || 'invalid_syntax',
        syntaxValid: false,
        domain: null,
        dnsStatus: null,
        mxStatus: null,
        mailRoute: null,
        mxRecords: [],
        aRecords: [],
        temporary: false,
        cacheHit: false,
        durationMs: Math.max(0, this.clock() - started),
        details: { mailboxVerified: false, deliverabilityClaimed: false }
      };
    }
    const classified = classifyEmail(parsed.normalized);
    if (!classified.accepted) {
      return {
        status: 'invalid_domain',
        reason: classified.reason,
        syntaxValid: true,
        domain: parsed.domain,
        dnsStatus: null,
        mxStatus: null,
        mailRoute: null,
        mxRecords: [],
        aRecords: [],
        temporary: false,
        cacheHit: false,
        durationMs: Math.max(0, this.clock() - started),
        details: { mailboxVerified: false, deliverabilityClaimed: false }
      };
    }
    const domain = parsed.domain;
    const mx = await this.lookupMx(domain, signal);
    if (signal?.aborted) throw Object.assign(new Error('DNS validation paused'), { code: 'ECANCELLED' });
    const base = {
      syntaxValid: true,
      domain,
      mxRecords: mx.records || [],
      aRecords: [],
      temporary: false,
      cacheHit: Boolean(mx.cached),
      durationMs: 0,
      details: {
        mailboxVerified: false,
        deliverabilityClaimed: false,
        dnsCacheHit: Boolean(mx.cached)
      }
    };
    let result;
    if (mx.status === 'tempfail') {
      result = {
        ...base,
        status: 'temporary_failure',
        reason: 'dns_mx_temporary_failure',
        dnsStatus: 'tempfail',
        mxStatus: 'unknown',
        mailRoute: 'unknown',
        temporary: true
      };
    } else if (mx.status === 'nxdomain') {
      result = {
        ...base,
        status: 'invalid_domain',
        reason: 'dns_nxdomain',
        dnsStatus: 'nxdomain',
        mxStatus: 'absent',
        mailRoute: 'none'
      };
    } else if (mx.status === 'error') {
      result = {
        ...base,
        status: 'invalid_domain',
        reason: mx.reason || 'dns_error',
        dnsStatus: 'error',
        mxStatus: 'unknown',
        mailRoute: 'unknown'
      };
    } else if (mx.status === 'ok' && mx.reason === 'null_mx') {
      result = {
        ...base,
        status: 'null_mx',
        reason: 'null_mx',
        dnsStatus: 'ok',
        mxStatus: 'null_mx',
        mailRoute: 'none'
      };
    } else if (mx.status === 'ok') {
      result = {
        ...base,
        status: 'domain_valid',
        reason: 'mx_present',
        dnsStatus: 'ok',
        mxStatus: 'present',
        mailRoute: 'mx'
      };
    } else {
      const addr = await this.lookupAddr(domain, signal);
      if (signal?.aborted) throw Object.assign(new Error('DNS validation paused'), { code: 'ECANCELLED' });
      base.aRecords = addr.records || [];
      base.cacheHit = Boolean(base.cacheHit && addr.cached);
      base.details.dnsCacheHit = Boolean(mx.cached && addr.cached);
      if (addr.status === 'tempfail') {
        result = {
          ...base,
          status: 'temporary_failure',
          reason: 'dns_addr_temporary_failure',
          dnsStatus: 'tempfail',
          mxStatus: 'absent',
          mailRoute: 'unknown',
          temporary: true
        };
      } else if (addr.status === 'nxdomain') {
        result = {
          ...base,
          status: 'invalid_domain',
          reason: 'dns_nxdomain',
          dnsStatus: 'nxdomain',
          mxStatus: 'absent',
          mailRoute: 'none'
        };
      } else if (addr.status === 'error') {
        result = {
          ...base,
          status: 'invalid_domain',
          reason: addr.reason || 'dns_error',
          dnsStatus: 'error',
          mxStatus: 'absent',
          mailRoute: 'none'
        };
      } else if (addr.status === 'ok' && base.aRecords.length > 0) {
        result = {
          ...base,
          status: 'domain_valid',
          reason: 'implicit_mx_a_record',
          dnsStatus: 'ok',
          mxStatus: 'absent',
          mailRoute: 'implicit_mx'
        };
      } else {
        result = {
          ...base,
          status: 'no_mail_route',
          reason: 'no_mx_and_no_a_record',
          dnsStatus: 'nodata',
          mxStatus: 'absent',
          mailRoute: 'none'
        };
      }
    }
    result.durationMs = Math.max(0, this.clock() - started);
    return result;
  }

  snapshot() {
    return this.pool.snapshot();
  }
}

module.exports = { DnsValidator, isTempCode };
