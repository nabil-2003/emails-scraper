'use strict';

const { Resolver } = require('node:dns').promises;
const net = require('node:net');

const TYPES = { A: 1, AAAA: 28, MX: 15 };
const TRANSIENT = new Set(['ETIMEOUT', 'ESERVFAIL', 'EAI_AGAIN', 'ECONNREFUSED', 'ECANCELLED', 'EREFUSED', 'EBUSY']);

function dnsError(code) {
  const error = new Error(`DNS ${code}`);
  error.code = code;
  return error;
}

function bounded(promise, ms) {
  let timer;
  return Promise.race([promise, new Promise((_resolve, reject) => {
    timer = setTimeout(() => reject(dnsError('ETIMEOUT')), ms);
    timer.unref?.();
  })]).finally(() => clearTimeout(timer));
}

class DohResolver {
  constructor({ config, native = null, fetchImpl = globalThis.fetch, clock = () => Date.now() }) {
    this.config = config;
    this.clock = clock;
    this.fetchImpl = fetchImpl;
    this.native = native || new Resolver({ timeout: config.dnsTimeoutMs, tries: 1 });
    this.cache = new Map();
    this.inFlight = new Map();
    this.metrics = { attempts: 0, successes: 0, failures: 0, cacheHits: 0, deduplicated: 0, byType: { A: 0, AAAA: 0, MX: 0 } };
  }

  async query(hostname, type) {
    const host = String(hostname).toLowerCase().replace(/\.$/, '');
    const key = `${type}:${host}`;
    const cached = this.cache.get(key);
    if (cached && cached.expires > this.clock()) {
      this.metrics.cacheHits++;
      if (cached.error) throw dnsError(cached.error);
      return cached.records;
    }
    if (this.inFlight.has(key)) {
      this.metrics.deduplicated++;
      return this.inFlight.get(key);
    }
    const pending = this._query(host, type).finally(() => this.inFlight.delete(key));
    this.inFlight.set(key, pending);
    return pending;
  }

  async _query(host, type) {
    const method = { A: 'resolve4', AAAA: 'resolve6', MX: 'resolveMx' }[type];
    try {
      const result = await bounded(Promise.resolve().then(() => this.native[method](host, type === 'MX' ? undefined : { ttl: true })), this.config.dnsTimeoutMs);
      const values = (result || []).map((entry) => typeof entry === 'string' ? { address: entry } : entry);
      const ttl = Math.min(this.config.dnsCacheTtlSeconds, ...values.map((entry) => Number(entry.ttl) || this.config.dnsCacheTtlSeconds));
      const records = type === 'MX' ? values : values.map((entry) => entry.address);
      Object.defineProperty(records, 'ttlSeconds', { value: ttl });
      this.cache.set(`${type}:${host}`, { records, expires: this.clock() + Math.max(0, ttl) * 1000 });
      return records;
    } catch (error) {
      if (!this.config.dohEnabled || !TRANSIENT.has(error?.code)) throw error;
      this.metrics.attempts++;
      this.metrics.byType[type]++;
      try {
        const endpoint = new URL(this.config.dohUrl);
        endpoint.searchParams.set('name', host);
        endpoint.searchParams.set('type', type);
        const response = await this.fetchImpl(endpoint, {
          headers: { accept: 'application/dns-json' },
          signal: AbortSignal.timeout(this.config.dohTimeoutMs),
          redirect: 'error'
        });
        if (!response.ok) throw dnsError('ESERVFAIL');
        const body = await response.json();
        if (body.Status === 3) return this.negative(host, type, 'ENOTFOUND', body);
        if (body.Status !== 0) throw dnsError(body.Status === 2 ? 'ESERVFAIL' : 'ETIMEOUT');
        const answers = (body.Answer || []).filter((answer) => answer.type === TYPES[type]);
        if (!answers.length) return this.negative(host, type, 'ENODATA', body);
        const records = answers.map((answer) => type === 'MX'
          ? { priority: Number(String(answer.data).trim().split(/\s+/)[0]), exchange: String(answer.data).trim().replace(/^\d+\s+/, '').replace(/\.$/, '') || '.' }
          : String(answer.data).trim()).filter((record) => type === 'MX'
            ? Number.isInteger(record.priority) && record.priority >= 0 && record.priority <= 65535 && Boolean(record.exchange)
            : net.isIP(record) === (type === 'A' ? 4 : 6));
        if (!records.length) throw dnsError('ESERVFAIL');
        const ttl = Math.min(this.config.dnsCacheTtlSeconds, ...answers.map((answer) => Number(answer.TTL) || 0));
        Object.defineProperty(records, 'ttlSeconds', { value: ttl });
        this.cache.set(`${type}:${host}`, { records, expires: this.clock() + Math.max(0, ttl) * 1000 });
        this.metrics.successes++;
        return records;
      } catch (fallbackError) {
        if (fallbackError.code === 'ENOTFOUND' || fallbackError.code === 'ENODATA') throw fallbackError;
        this.metrics.failures++;
        throw dnsError(fallbackError.code || 'ETIMEOUT');
      }
    }
  }

  negative(host, type, code, body) {
    const soaTtl = (body.Authority || []).find((item) => item.type === 6)?.TTL;
    const ttl = Math.min(this.config.dnsNegativeTtlSeconds, Number(soaTtl) || this.config.dnsNegativeTtlSeconds);
    this.cache.set(`${type}:${host}`, { error: code, expires: this.clock() + Math.max(0, ttl) * 1000 });
    this.metrics.successes++;
    throw dnsError(code);
  }

  resolve4(host) { return this.query(host, 'A'); }
  resolve6(host) { return this.query(host, 'AAAA'); }
  resolveMx(host) { return this.query(host, 'MX'); }

  async lookup(host, options = {}) {
    const [v4, v6] = await Promise.allSettled([this.resolve4(host), this.resolve6(host)]);
    const addresses = [];
    if (v4.status === 'fulfilled') addresses.push(...v4.value.map((address) => ({ address, family: 4 })));
    if (v6.status === 'fulfilled') addresses.push(...v6.value.map((address) => ({ address, family: 6 })));
    if (!addresses.length) throw (v4.reason?.code === 'ENOTFOUND' && v6.reason?.code === 'ENOTFOUND' ? v4.reason :
      [v4.reason, v6.reason].find((error) => TRANSIENT.has(error?.code)) || v4.reason || v6.reason || dnsError('ENODATA'));
    return options.all ? addresses : addresses[0];
  }
}

module.exports = { DohResolver, bounded };
