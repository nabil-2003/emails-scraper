# DoH-first external DNS

External name resolution uses DNS over HTTPS before any conventional resolver. Cloudflare is primary and Google is secondary. Conventional external DNS is off unless the service flag below is `true`. Docker service names, `localhost`, and other internal names still use the process system resolver (`getaddrinfo` / Docker embedded DNS). No service calls `dns.setServers()`, so PostgreSQL and other internal clients keep using container DNS.

DoH endpoints are reached by pinned resolver addresses with TLS server name set to the provider hostname. GeoNames and target website addresses are never hardcoded. A custom DoH URL that is not a known Cloudflare or Google endpoint cannot be bootstrapped and is not resolved through conventional DNS.

## Resolution order

1. Fresh TTL cache, including negative cache. Concurrent identical queries share one in-flight request.
2. Internal names (`localhost`, single-label Docker service names, `.internal`, `.local`, `.localhost`, `.docker.internal`, `host.docker.internal`): system resolver only.
3. External names: Cloudflare DoH JSON, then Google DoH JSON on timeout, connection failure, `ESERVFAIL`, or `EREFUSED`.
4. `NXDOMAIN` (`ENOTFOUND`) and `NODATA` (`ENODATA`) are definitive. They are not retried on the other provider or on conventional DNS.
5. Conventional external DNS, only when the fallback flag is `true`.

A and AAAA answers are cached with the answer TTL, capped by the configured cache TTL. MX records use the same path. `Status` 3 is `ENOTFOUND`, an empty `NOERROR` answer is `ENODATA`, `Status` 2 is `ESERVFAIL`, and `Status` 5 is `EREFUSED`.

## HTTP and SSRF

M01 GeoNames requests use Undici. The request URL keeps the configured hostname, TLS verification stays on, and the connect lookup returns the DoH answer. Retries, rate limits, and quota handling are unchanged. Tests can still inject `fetch`.

M07 crawling keeps connection-time `lookupSafe` validation. A public answer that later rebinds to a private address is rejected, and a cached public answer is pinned until its TTL instead of following the rebinding response. Browser routes still validate before `route.continue()`. Chromium then resolves through its own secure DNS, so browser navigations are not IP-pinned. That remaining window is documented below.

## Chromium

M04 and M07 launch full Chromium (`channel: 'chromium'`) with `--headless` when headless is enabled. Playwright's default `headless: true` selects `chrome-headless-shell`, which does not apply secure DNS. The launch also sets:

- `--dns-over-https-mode=secure`
- `--dns-over-https-templates=https://chrome.cloudflare-dns.com/dns-query https://dns.google/dns-query`
- `--host-resolver-rules` mapping only those DoH hostnames to `1.1.1.1`, `1.0.0.1`, `8.8.8.8`, and `8.8.4.4`

When the process can create them, the same secure mode is written to Chromium, Chrome, and Chrome for Testing managed policy directories, with `BuiltInDnsClientEnabled` true. `secure` mode does not fall back to plaintext DNS.

A custom `*_CHROMIUM_EXECUTABLE_PATH` that points at `chrome-headless-shell` is not an effective secure-DNS configuration.

## Configuration

| Variable | Default | Service |
| --- | --- | --- |
| `GEONAMES_DOH_ENABLED` | `true` | M01 |
| `GEONAMES_DOH_URL` | `https://cloudflare-dns.com/dns-query` | M01 |
| `GEONAMES_DOH_SECONDARY_URL` | `https://dns.google/dns-query` | M01 |
| `GEONAMES_CONVENTIONAL_DNS_FALLBACK` | `false` | M01 |
| `GEONAMES_DOH_TIMEOUT_MS` | `4000` | M01 |
| `GEONAMES_DNS_TIMEOUT_MS` | `5000` | M01 |
| `GEONAMES_DNS_CACHE_TTL_SECONDS` | `3600` | M01 |
| `GEONAMES_DNS_NEGATIVE_TTL_SECONDS` | `300` | M01 |
| `MAPS_DOH_ENABLED` | `true` | M04 |
| `MAPS_DOH_URL` | `https://cloudflare-dns.com/dns-query` | M04 |
| `MAPS_DOH_SECONDARY_URL` | `https://dns.google/dns-query` | M04 |
| `MAPS_CONVENTIONAL_DNS_FALLBACK` | `false` | M04 |
| `EXTRACTOR_DOH_ENABLED` | `true` | M07 |
| `EXTRACTOR_DOH_URL` | `https://cloudflare-dns.com/dns-query` | M07 |
| `EXTRACTOR_DOH_SECONDARY_URL` | `https://dns.google/dns-query` | M07 |
| `EXTRACTOR_CONVENTIONAL_DNS_FALLBACK` | `false` | M07 |
| `EXTRACTOR_DOH_TIMEOUT_MS` | `4000` | M07 |

Set a secondary URL to `off` to disable that provider. `https://1.1.1.1/dns-query` and `https://8.8.8.8/dns-query` remain accepted and are bootstrapped as Cloudflare and Google. They are not used as GeoNames or website addresses.

## Limitations

- DoH transport bootstrap is IPv4 only. AAAA answers are still queried through that connection.
- Unknown custom DoH hostnames are not resolved with conventional DNS, even when target-name fallback is enabled.
- Chromium secure DNS does not pin the address already checked by the Node SSRF guard. HTTP and GeoNames connections do.
- Policy files are skipped when the policy directory is not writable. Command-line switches still apply on full Chromium.
- No database migration is required.

## Manual validation

These commands were not run by the implementation change:

```sh
node --check email-extractor/src/doh-resolver.js src/geonames.js src/config.js maps-worker/src/browser.js maps-worker/src/config.js email-extractor/src/browser.js email-extractor/src/security.js
node --test email-extractor/test/doh.test.js tests/geonames-doh.test.js maps-worker/test/chromium-dns.test.js
node --test
```

Optional live checks, after the owner chooses to contact the network:

```sh
node -e 'const { DohResolver } = require("./email-extractor/src/doh-resolver"); const r = new DohResolver({ config: { dohEnabled: true, conventionalDnsFallback: false, dnsTimeoutMs: 5000, dohTimeoutMs: 4000, dnsCacheTtlSeconds: 60, dnsNegativeTtlSeconds: 30 } }); r.resolve4("secure.geonames.org").then((addresses) => { console.log(addresses); return r.lookup("localhost", { all: true }); }).then((local) => { console.log(local); return r.close(); }).catch((error) => { console.error(error); process.exit(1); });'
```

```sh
node -e 'const { chromium } = require("playwright"); const { chromiumLaunchOptions, installChromiumSecureDnsPolicy } = require("./email-extractor/src/doh-resolver"); const config = { headless: true, browserHeadless: true, dohEnabled: true }; installChromiumSecureDnsPolicy(config); const { options, spec } = chromiumLaunchOptions(config, ["--disable-dev-shm-usage"]); console.log(spec); (async () => { const browser = await chromium.launch(options); const page = await browser.newPage(); await page.goto("chrome://policy"); console.log(await page.locator("body").innerText()); await browser.close(); })().catch((error) => { console.error(error); process.exit(1); });'
```
