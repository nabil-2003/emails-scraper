'use strict';

const net = require('node:net');
const dns = require('node:dns');
const ipaddr = require('ipaddr.js');
const { Agent } = require('undici');

class SsrfError extends Error {
  constructor(message, reason, detail = null, temporary = false) {
    super(message);
    this.name = 'SsrfError';
    this.reason = reason;
    this.detail = detail;
    this.temporary = temporary;
  }
}

function stripBrackets(hostname) {
  return String(hostname || '').replace(/^\[/, '').replace(/\]$/, '').toLowerCase();
}

function isLiteralIp(hostname) {
  return net.isIP(stripBrackets(hostname)) !== 0;
}

function isPublicAddress(address) {
  let parsed;
  try {
    parsed = ipaddr.parse(stripBrackets(address));
  } catch {
    return false;
  }
  if (parsed.kind() === 'ipv6' && parsed.isIPv4MappedAddress()) {
    parsed = parsed.toIPv4Address();
  }
  try {
    return parsed.range() === 'unicast';
  } catch {
    return false;
  }
}

function isTemporaryDnsError(error) {
  const code = error?.code || '';
  return ['ETIMEOUT', 'ESERVFAIL', 'EAI_AGAIN', 'ECONNREFUSED', 'ECANCELLED', 'EREFUSED', 'EBUSY'].includes(code);
}

class SsrfGuard {
  constructor({ resolve = dns.promises.lookup, allowPrivateNetwork = false } = {}) {
    this.resolve = resolve;
    this.allowPrivateNetwork = Boolean(allowPrivateNetwork);
  }

  isBlockedHostname(hostname) {
    const host = stripBrackets(hostname);
    if (!host) return true;
    if (host === 'localhost' || host.endsWith('.localhost') || host.endsWith('.local') ||
        host.endsWith('.internal') || host.endsWith('.localdomain') || host.endsWith('.home.arpa')) {
      return true;
    }
    if (!host.includes('.') && net.isIP(host) === 0) return true;
    return false;
  }

  checkAddress(address) {
    if (this.allowPrivateNetwork) return true;
    return isPublicAddress(address);
  }

  async lookupSafe(hostname, options = {}) {
    const host = stripBrackets(hostname);
    if (isLiteralIp(host)) {
      if (!this.checkAddress(host)) {
        throw new SsrfError(`Blocked address ${host}`, 'blocked_address', host);
      }
      const family = net.isIP(host);
      return [{ address: host, family }];
    }
    if (this.isBlockedHostname(host)) {
      throw new SsrfError(`Blocked hostname ${host}`, 'blocked_hostname', host);
    }
    let resolved;
    try {
      resolved = await this.resolve(host, { all: true, verbatim: true });
    } catch (error) {
      throw new SsrfError(
        `Could not resolve ${host}: ${error.code || error.message}`,
        'dns_resolution_failed',
        error.code || error.message,
        isTemporaryDnsError(error)
      );
    }
    const list = (Array.isArray(resolved) ? resolved : [resolved]).map((item) => {
      if (typeof item === 'string') return { address: item, family: net.isIP(item) };
      return { address: item.address, family: item.family || net.isIP(item.address) };
    }).filter((item) => item.address);
    if (!list.length) {
      throw new SsrfError(`No addresses resolved for ${host}`, 'dns_resolution_failed', host);
    }
    for (const item of list) {
      if (!this.checkAddress(item.address)) {
        throw new SsrfError(`Blocked resolved address ${item.address} for ${host}`, 'blocked_address', item.address);
      }
    }
    let filtered = list;
    if (options.family === 4) filtered = list.filter((item) => item.family === 4);
    if (options.family === 6) filtered = list.filter((item) => item.family === 6);
    if (!filtered.length) filtered = list;
    return filtered;
  }

  async validateUrl(rawUrl) {
    let url;
    try {
      url = rawUrl instanceof URL ? new URL(rawUrl.toString()) : new URL(String(rawUrl));
    } catch {
      return { ok: false, reason: 'invalid_url', temporary: false };
    }
    if (!['http:', 'https:'].includes(url.protocol)) {
      return { ok: false, reason: 'unsupported_protocol', temporary: false, detail: url.protocol };
    }
    if (url.username || url.password) {
      return { ok: false, reason: 'credentials_not_allowed', temporary: false };
    }
    try {
      const addresses = await this.lookupSafe(url.hostname, {});
      return { ok: true, url, addresses };
    } catch (error) {
      if (error instanceof SsrfError) {
        return {
          ok: false,
          reason: error.reason,
          detail: error.detail,
          temporary: error.temporary
        };
      }
      return { ok: false, reason: 'ssrf_validation_error', detail: error.message, temporary: false };
    }
  }
}

function createGuardedLookup(guard) {
  return function lookup(hostname, options, callback) {
    if (typeof options === 'function') {
      callback = options;
      options = {};
    }
    guard.lookupSafe(hostname, options || {}).then((addresses) => {
      if (options && options.all) {
        callback(null, addresses.map((item) => ({ address: item.address, family: item.family })));
        return;
      }
      callback(null, addresses[0].address, addresses[0].family);
    }).catch((error) => callback(error));
  };
}

function createSafeDispatcher(guard, { connectTimeoutMs = 10000 } = {}) {
  const agent = new Agent({
    connect: {
      timeout: connectTimeoutMs,
      lookup: createGuardedLookup(guard)
    }
  });
  return agent;
}

module.exports = {
  SsrfError,
  SsrfGuard,
  createSafeDispatcher,
  createGuardedLookup,
  isPublicAddress,
  isLiteralIp,
  stripBrackets
};
