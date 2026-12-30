'use strict';

const dns = require('node:dns');
const { Resolver } = require('node:dns').promises;
const fs = require('node:fs');
const net = require('node:net');
const ipaddr = require('ipaddr.js');

const TYPES = { A: 1, AAAA: 28, MX: 15 };
const TRANSIENT = new Set([
  'ETIMEOUT', 'ESERVFAIL', 'EAI_AGAIN', 'ECONNREFUSED', 'ECANCELLED',
  'EREFUSED', 'EBUSY', 'EAI_ADDRFAMILY', 'UND_ERR_CONNECT_TIMEOUT'
]);
const DEFAULT_PRIMARY_URL = 'https://cloudflare-dns.com/dns-query';
const DEFAULT_SECONDARY_URL = 'https://dns.google/dns-query';
const CHROMIUM_POLICY_DIRECTORIES = [
  '/etc/opt/chrome_for_testing/policies/managed',
  '/etc/opt/chrome/policies/managed',
  '/etc/chromium/policies/managed'
];

// Well-known resolver anycast addresses. These bootstrap DoH only.
// They are not GeoNames, Google Maps, or target-website addresses.
const PROVIDERS = {
  cloudflare: {
    id: 'cloudflare',
    servername: 'cloudflare-dns.com',
    jsonUrl: 'https://cloudflare-dns.com/dns-query',
    chromiumTemplate: 'https://chrome.cloudflare-dns.com/dns-query',
    chromiumHosts: ['chrome.cloudflare-dns.com', 'cloudflare-dns.com', 'one.one.one.one'],
    addresses: [
      { address: '1.1.1.1', family: 4 },
      { address: '1.0.0.1', family: 4 }
    ]
  },
  google: {
    id: 'google',
    servername: 'dns.google',
    jsonUrl: 'https://dns.google/resolve',
    chromiumTemplate: 'https://dns.google/dns-query',
    chromiumHosts: ['dns.google', 'dns.google.com'],
    addresses: [
      { address: '8.8.8.8', family: 4 },
      { address: '8.8.4.4', family: 4 }
    ]
  }
};

const HOST_PROVIDERS = {
  '1.1.1.1': 'cloudflare',
  '1.0.0.1': 'cloudflare',
  'cloudflare-dns.com': 'cloudflare',
  'chrome.cloudflare-dns.com': 'cloudflare',
  'one.one.one.one': 'cloudflare',
  '8.8.8.8': 'google',
  '8.8.4.4': 'google',
  'dns.google': 'google',
  'dns.google.com': 'google'
};

function dnsError(code, message) {
  const error = new Error(message || `DNS ${code}`);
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

function normalizeHost(hostname) {
  return String(hostname || '').trim().replace(/^\[/, '').replace(/\]$/, '').replace(/\.$/, '').toLowerCase();
}

function isInternalHostname(hostname) {
  const host = normalizeHost(hostname);
  if (!host || net.isIP(host)) return false;
  if (host === 'localhost' || host === 'localhost.localdomain' || host === 'host.docker.internal') return true;
  if (host.endsWith('.localhost') || host.endsWith('.local') || host.endsWith('.internal') ||
      host.endsWith('.localdomain') || host.endsWith('.home.arpa') || host.endsWith('.docker.internal')) {
    return true;
  }
  return !host.includes('.');
}

function isPublicUnicast(address) {
  let parsed;
  try {
    parsed = ipaddr.parse(normalizeHost(address));
  } catch {
    return false;
  }
  if (parsed.kind() === 'ipv6' && parsed.isIPv4MappedAddress()) parsed = parsed.toIPv4Address();
  try {
    return parsed.range() === 'unicast';
  } catch {
    return false;
  }
}

function parseDohEndpoint(value, name) {
  let parsed;
  try {
    parsed = new URL(value);
  } catch {
    throw new Error(`${name} must be an HTTPS DoH endpoint`);
  }
  if (parsed.protocol !== 'https:' || parsed.username || parsed.password || parsed.search || parsed.hash) {
    throw new Error(`${name} must be an HTTPS endpoint without credentials or query`);
  }
  return value;
}

function readDohUrl(env, name, fallback) {
  if (!Object.prototype.hasOwnProperty.call(env, name) || env[name] === undefined) return fallback;
  if (env[name] === '' || env[name] === 'off') return '';
  return parseDohEndpoint(env[name], name);
}

function normalizeDohConfig(config = {}) {
  return {
    dohEnabled: config.dohEnabled !== false,
    dohUrl: config.dohUrl || DEFAULT_PRIMARY_URL,
    dohSecondaryUrl: config.dohSecondaryUrl === undefined ? DEFAULT_SECONDARY_URL : config.dohSecondaryUrl,
    conventionalDnsFallback: config.conventionalDnsFallback === true,
    dohTimeoutMs: config.dohTimeoutMs || config.dnsTimeoutMs || 4000,
    dnsTimeoutMs: config.dnsTimeoutMs || config.dohTimeoutMs || 5000,
    dnsCacheTtlSeconds: config.dnsCacheTtlSeconds ?? 3600,
    dnsNegativeTtlSeconds: config.dnsNegativeTtlSeconds ?? 300
  };
}

function identifyDohUrl(value) {
  const parsed = new URL(value);
  const host = normalizeHost(parsed.hostname);
  const id = HOST_PROVIDERS[host];
  if (!id) {
    return {
      id: 'custom',
      servername: net.isIP(host) ? null : host,
      jsonUrl: value,
      chromiumTemplate: null,
      chromiumHosts: [],
      addresses: net.isIP(host) ? [{ address: host, family: net.isIP(host) }] : [],
      configuredUrl: value
    };
  }
  return { ...PROVIDERS[id], configuredUrl: value };
}

function resolveProviders(config) {
  const normalized = config.dohUrl ? config : normalizeDohConfig(config);
  const primary = identifyDohUrl(normalized.dohUrl || DEFAULT_PRIMARY_URL);
  const providers = [primary];
  if (normalized.dohSecondaryUrl) {
    const secondary = identifyDohUrl(normalized.dohSecondaryUrl);
    if (secondary.id !== primary.id) providers.push(secondary);
  }
  return providers;
}

function dohBootstrapLookup(provider, hostname, options, callback) {
  const host = normalizeHost(hostname);
  const allowed = new Set([
    provider.servername,
    ...(provider.chromiumHosts || []),
    ...(provider.addresses || []).map((item) => item.address)
  ].filter(Boolean));
  if (!allowed.has(host) || !provider.addresses?.length) {
    callback(dnsError('EAI_AGAIN', `Refusing conventional DNS bootstrap for ${host || 'DoH endpoint'}`));
    return;
  }
  if (options && options.all) {
    callback(null, provider.addresses.map((item) => ({ address: item.address, family: item.family })));
    return;
  }
  callback(null, provider.addresses[0].address, provider.addresses[0].family);
}

function createPinnedLookup(resolver, { rejectPrivate = false } = {}) {
  return function lookup(hostname, options, callback) {
    if (typeof options === 'function') {
      callback = options;
      options = {};
    }
    const host = normalizeHost(hostname);
    Promise.resolve()
      .then(() => resolver.lookup(host, { all: true, verbatim: true, family: options?.family }))
      .then((resolved) => {
        const list = (Array.isArray(resolved) ? resolved : [resolved]).filter((item) => item?.address);
        if (!list.length) {
          callback(dnsError('ENOTFOUND'));
          return;
        }
        if (rejectPrivate && !isInternalHostname(host) && !net.isIP(host)) {
          const blocked = list.find((item) => !isPublicUnicast(item.address));
          if (blocked) {
            callback(dnsError('EBADHOST', `Refusing non-public address ${blocked.address} for ${host}`));
            return;
          }
        }
        if (options && options.all) {
          callback(null, list.map((item) => ({ address: item.address, family: item.family })));
          return;
        }
        callback(null, list[0].address, list[0].family);
      })
      .catch((error) => callback(error));
  };
}

function createDohBackedFetch(config = {}) {
  const { Agent, fetch: undiciFetch } = require('undici');
  const resolver = config.dnsResolver || new DohResolver({ config });
  const lookup = createPinnedLookup(resolver, { rejectPrivate: config.rejectPrivateAddresses !== false });
  const agent = new Agent({
    connect: {
      timeout: config.connectTimeoutMs || config.geonamesTimeoutMs || config.dohTimeoutMs || 10000,
      rejectUnauthorized: true,
      lookup
    }
  });
  const fetchFn = config.undiciFetch || undiciFetch;
  const bound = (url, options = {}) => fetchFn(url, { ...options, dispatcher: agent });
  bound.close = async () => agent.close?.();
  bound.lookup = lookup;
  bound.resolver = resolver;
  return bound;
}

function chromiumSecureDnsSpec(config = {}) {
  const normalized = normalizeDohConfig(config);
  const executablePath = config.chromiumExecutablePath || config.executablePath || undefined;
  if (!normalized.dohEnabled) {
    return {
      enabled: false,
      args: [],
      templates: [],
      rules: [],
      channel: undefined,
      effectiveInHeadless: false,
      mode: 'off'
    };
  }
  const providers = resolveProviders(normalized).filter((provider) => provider.chromiumTemplate && provider.addresses.length);
  const templates = providers.map((provider) => provider.chromiumTemplate);
  const rules = [];
  for (const provider of providers) {
    for (const host of provider.chromiumHosts) {
      for (const address of provider.addresses) {
        if (address.family === 4) rules.push(`MAP ${host} ${address.address}`);
      }
    }
  }
  const shell = Boolean(executablePath && /headless-shell/i.test(executablePath));
  return {
    enabled: templates.length > 0,
    args: templates.length ? [
      '--dns-over-https-mode=secure',
      `--dns-over-https-templates=${templates.join(' ')}`,
      `--host-resolver-rules=${rules.join(',')}`
    ] : [],
    templates,
    rules,
    channel: executablePath ? undefined : 'chromium',
    effectiveInHeadless: templates.length > 0 && !shell,
    mode: 'secure'
  };
}

function resolveHeadless(config) {
  if (typeof config.browserHeadless === 'boolean') return config.browserHeadless;
  if (typeof config.headless === 'boolean') return config.headless;
  return true;
}

function chromiumLaunchOptions(config = {}, extraArgs = []) {
  const spec = chromiumSecureDnsSpec(config);
  const executablePath = config.chromiumExecutablePath || config.executablePath || undefined;
  const options = {
    headless: resolveHeadless(config),
    args: [...extraArgs.filter(Boolean), ...spec.args]
  };
  if (spec.channel) options.channel = spec.channel;
  if (executablePath) options.executablePath = executablePath;
  return { options, spec };
}

function installChromiumSecureDnsPolicy(config = {}, {
  directories = CHROMIUM_POLICY_DIRECTORIES,
  fsImpl = fs
} = {}) {
  const spec = chromiumSecureDnsSpec(config);
  if (!spec.enabled) return [];
  const body = `${JSON.stringify({
    DnsOverHttpsMode: 'secure',
    DnsOverHttpsTemplates: spec.templates.join(' '),
    BuiltInDnsClientEnabled: true
  }, null, 2)}\n`;
  const written = [];
  for (const dir of directories) {
    try {
      fsImpl.mkdirSync(dir, { recursive: true });
      const file = `${dir}/micro-scraper-doh.json`;
      fsImpl.writeFileSync(file, body);
      written.push(file);
    } catch {
      // Non-root hosts keep the command-line switches on full Chromium.
    }
  }
  return written;
}

class DohResolver {
  constructor({
    config = {},
    native = null,
    fetchImpl = null,
    clock = () => Date.now(),
    systemLookup = null
  } = {}) {
    this.config = normalizeDohConfig(config);
    this.clock = clock;
    this.fetchImpl = fetchImpl;
    this.native = native || new Resolver({ timeout: this.config.dnsTimeoutMs, tries: 1 });
    this.systemLookup = systemLookup;
    this.providers = resolveProviders(this.config);
    this.cache = new Map();
    // This is only a short-lived lookup accelerator. The durable validation
    // cache lives in PostgreSQL, so old entries can be evicted safely.
    this.maxCacheEntries = Math.max(256, 64 * (
      (Number(config.httpConcurrency) || 1) + (Number(config.dnsConcurrency) || 1)));
    this.cacheAccesses = 0;
    this.inFlight = new Map();
    this.dispatchers = new Map();
    this.metrics = {
      attempts: 0,
      successes: 0,
      failures: 0,
      cacheHits: 0,
      deduplicated: 0,
      systemLookups: 0,
      fallbacks: 0,
      byType: { A: 0, AAAA: 0, MX: 0 },
      byProvider: { cloudflare: 0, google: 0, custom: 0 }
    };
  }

  async query(hostname, type) {
    if (++this.cacheAccesses % 256 === 0) this.prune();
    const host = normalizeHost(hostname);
    const key = `${type}:${host}`;
    const cached = this.cache.get(key);
    if (cached && cached.expires > this.clock()) {
      this.cache.delete(key);
      this.cache.set(key, cached);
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

  prune() {
    const now = this.clock();
    for (const [key, entry] of this.cache) {
      if (entry.expires <= now) this.cache.delete(key);
    }
  }

  async _query(host, type) {
    if (!this.config.dohEnabled || isInternalHostname(host)) return this.querySystem(host, type);
    let lastError = null;
    for (const provider of this.providers) {
      try {
        return await this.queryDoh(host, type, provider);
      } catch (error) {
        if (error?.code === 'ENOTFOUND' || error?.code === 'ENODATA') throw error;
        if (!TRANSIENT.has(error?.code)) throw error;
        lastError = error;
      }
    }
    if (this.config.conventionalDnsFallback) {
      this.metrics.fallbacks++;
      return this.querySystem(host, type);
    }
    throw lastError || dnsError('ETIMEOUT');
  }

  async queryDoh(host, type, provider) {
    this.metrics.attempts++;
    this.metrics.byType[type]++;
    this.metrics.byProvider[provider.id] = (this.metrics.byProvider[provider.id] || 0) + 1;
    try {
      const endpoint = new URL(this.fetchImpl ? provider.configuredUrl : provider.jsonUrl);
      endpoint.searchParams.set('name', host);
      endpoint.searchParams.set('type', type);
      const response = await this.fetchDoh(provider, endpoint);
      if (!response.ok) throw dnsError('ESERVFAIL');
      let body;
      try {
        body = await response.json();
      } catch {
        throw dnsError('ETIMEOUT');
      }
      if (body.Status === 3) return this.negative(host, type, 'ENOTFOUND', body, true);
      if (body.Status !== 0) throw dnsError(body.Status === 2 ? 'ESERVFAIL' : body.Status === 5 ? 'EREFUSED' : 'ETIMEOUT');
      const answers = (body.Answer || []).filter((answer) => answer.type === TYPES[type]);
      if (!answers.length) return this.negative(host, type, 'ENODATA', body, true);
      const records = answers.map((answer) => type === 'MX'
        ? {
          priority: Number(String(answer.data).trim().split(/\s+/)[0]),
          exchange: String(answer.data).trim().replace(/^\d+\s+/, '').replace(/\.$/, '') || '.'
        }
        : String(answer.data).trim()).filter((record) => type === 'MX'
          ? Number.isInteger(record.priority) && record.priority >= 0 && record.priority <= 65535 && Boolean(record.exchange)
          : net.isIP(record) === (type === 'A' ? 4 : 6));
      if (!records.length) throw dnsError('ESERVFAIL');
      const ttl = Math.min(this.config.dnsCacheTtlSeconds, ...answers.map((answer) => Number(answer.TTL) || 0));
      this.metrics.successes++;
      return this.store(host, type, records, ttl);
    } catch (error) {
      if (error.code === 'ENOTFOUND' || error.code === 'ENODATA') throw error;
      this.metrics.failures++;
      throw dnsError(error.code || 'ETIMEOUT');
    }
  }

  async fetchDoh(provider, endpoint) {
    const init = {
      headers: { accept: 'application/dns-json' },
      signal: AbortSignal.timeout(this.config.dohTimeoutMs),
      redirect: 'error'
    };
    if (this.fetchImpl) return this.fetchImpl(endpoint, init);
    if (!provider.servername || !provider.addresses.length) {
      throw dnsError('EAI_AGAIN', `No pinned bootstrap address for ${provider.configuredUrl}`);
    }
    const { fetch: undiciFetch } = require('undici');
    const url = new URL(provider.jsonUrl);
    url.search = endpoint.search;
    return undiciFetch(url, { ...init, dispatcher: this.dispatcherFor(provider) });
  }

  dispatcherFor(provider) {
    if (this.dispatchers.has(provider.id)) return this.dispatchers.get(provider.id);
    const { Agent } = require('undici');
    const agent = new Agent({
      connect: {
        servername: provider.servername,
        timeout: this.config.dohTimeoutMs,
        rejectUnauthorized: true,
        lookup: (hostname, options, callback) => dohBootstrapLookup(provider, hostname, options, callback)
      }
    });
    this.dispatchers.set(provider.id, agent);
    return agent;
  }

  async querySystem(host, type) {
    this.metrics.systemLookups++;
    if (type !== 'MX' && isInternalHostname(host)) {
      const family = type === 'A' ? 4 : 6;
      try {
        const results = await bounded(
          Promise.resolve().then(() => this.lookupSystemRecords(host, family)),
          this.config.dnsTimeoutMs
        );
        const records = results.filter((item) => item.family === family).map((item) => item.address);
        if (!records.length) return this.negative(host, type, 'ENODATA', {});
        return this.store(host, type, records, this.config.dnsCacheTtlSeconds);
      } catch (error) {
        if (error?.code === 'ENOTFOUND' || error?.code === 'ENODATA') return this.negative(host, type, error.code, {});
        throw error?.code ? error : dnsError('ETIMEOUT');
      }
    }
    const method = { A: 'resolve4', AAAA: 'resolve6', MX: 'resolveMx' }[type];
    const result = await bounded(
      Promise.resolve().then(() => this.native[method](host, type === 'MX' ? undefined : { ttl: true })),
      this.config.dnsTimeoutMs
    );
    const values = (result || []).map((entry) => typeof entry === 'string' ? { address: entry } : entry);
    const records = type === 'MX'
      ? values.map((entry) => ({
        priority: Number(entry.priority),
        exchange: String(entry.exchange || '').replace(/\.$/, '')
      }))
      : values.map((entry) => entry.address).filter((address) => net.isIP(address));
    if (!records.length) return this.negative(host, type, 'ENODATA', {});
    const ttl = Math.min(
      this.config.dnsCacheTtlSeconds,
      ...values.map((entry) => Number(entry.ttl) || this.config.dnsCacheTtlSeconds)
    );
    return this.store(host, type, records, ttl);
  }

  lookupSystemRecords(host, family) {
    if (this.systemLookup) return this.systemLookup(host, { all: true, verbatim: true, family });
    const options = { all: true, verbatim: true };
    if (family === 4 || family === 6) options.family = family;
    return dns.promises.lookup(host, options);
  }

  cacheEntry(key, value) {
    this.cache.delete(key);
    this.cache.set(key, value);
    while (this.cache.size > this.maxCacheEntries) {
      this.cache.delete(this.cache.keys().next().value);
    }
  }

  store(host, type, records, ttl) {
    const ttlSeconds = Math.max(0, Math.min(this.config.dnsCacheTtlSeconds, Number.isFinite(ttl) ? ttl : 0));
    Object.defineProperty(records, 'ttlSeconds', { value: ttlSeconds });
    this.cacheEntry(`${type}:${host}`, { records, expires: this.clock() + ttlSeconds * 1000 });
    return records;
  }

  negative(host, type, code, body, countSuccess = false) {
    const soaTtl = (body?.Authority || []).find((item) => item.type === 6)?.TTL;
    const ttl = Math.min(this.config.dnsNegativeTtlSeconds, Number(soaTtl) || this.config.dnsNegativeTtlSeconds);
    this.cacheEntry(`${type}:${host}`, { error: code, expires: this.clock() + Math.max(0, ttl) * 1000 });
    if (countSuccess) this.metrics.successes++;
    throw dnsError(code);
  }

  resolve4(host) { return this.query(host, 'A'); }
  resolve6(host) { return this.query(host, 'AAAA'); }
  resolveMx(host) { return this.query(host, 'MX'); }

  async lookup(host, options = {}) {
    const normalized = normalizeHost(host);
    if (net.isIP(normalized)) {
      const family = net.isIP(normalized);
      const item = { address: normalized, family };
      return options.all ? [item] : item;
    }
    const [v4, v6] = await Promise.allSettled([this.resolve4(normalized), this.resolve6(normalized)]);
    const addresses = [];
    if (v4.status === 'fulfilled') addresses.push(...v4.value.map((address) => ({ address, family: 4 })));
    if (v6.status === 'fulfilled') addresses.push(...v6.value.map((address) => ({ address, family: 6 })));
    if (!addresses.length) {
      throw (v4.reason?.code === 'ENOTFOUND' && v6.reason?.code === 'ENOTFOUND' ? v4.reason
        : [v4.reason, v6.reason].find((error) => TRANSIENT.has(error?.code)) || v4.reason || v6.reason || dnsError('ENODATA'));
    }
    let filtered = addresses;
    if (options.family === 4) filtered = addresses.filter((item) => item.family === 4);
    if (options.family === 6) filtered = addresses.filter((item) => item.family === 6);
    if (!filtered.length) filtered = addresses;
    return options.all ? filtered : filtered[0];
  }

  async close() {
    await Promise.all([...this.dispatchers.values()].map((agent) => agent.close?.().catch?.(() => {})));
    this.dispatchers.clear();
    this.cache.clear();
    this.inFlight.clear();
  }
}

module.exports = {
  DohResolver,
  bounded,
  normalizeHost,
  isInternalHostname,
  isPublicUnicast,
  parseDohEndpoint,
  readDohUrl,
  normalizeDohConfig,
  identifyDohUrl,
  resolveProviders,
  dohBootstrapLookup,
  createPinnedLookup,
  createDohBackedFetch,
  chromiumSecureDnsSpec,
  chromiumLaunchOptions,
  installChromiumSecureDnsPolicy,
  CHROMIUM_POLICY_DIRECTORIES,
  DEFAULT_PRIMARY_URL,
  DEFAULT_SECONDARY_URL,
  PROVIDERS
};
