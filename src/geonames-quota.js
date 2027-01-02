'use strict';

const { createHash } = require('node:crypto');

class GeoNamesQuotaManager {
  constructor(pool, config, logger = null) {
    this.pool = pool;
    this.hourlyLimit = config.geonamesHourlyCreditLimit;
    this.dailyLimit = config.geonamesDailyCreditLimit;
    this.cleanupBatchSize = config.geonamesQuotaCleanupBatchSize;
    this.logger = logger;
    this.lastDenialLogAt = new Map();
  }

  async admit(username) {
    const accountKey = accountKeyFor(username);
    const admission = await withTransaction(this.pool, async (client) => {
      await client.query(
        'SELECT pg_advisory_xact_lock(hashtextextended($1, 0))',
        [accountKey]
      );
      const { rows: cleanupClockRows } = await client.query(
        'SELECT clock_timestamp() AS current_time'
      );
      await removeExpiredReservations(
        client,
        cleanupClockRows[0].current_time,
        this.cleanupBatchSize
      );
      const { rows: clockRows } = await client.query(
        'SELECT clock_timestamp() AS current_time'
      );
      const currentTime = clockRows[0].current_time;

      const usage = await readUsage(client, accountKey, currentTime);
      const { rows: cooldownRows } = await client.query(
        `SELECT retry_at, quota_reason, quota_period, provider_code
         FROM geonames_account_cooldowns
         WHERE account_key = $1 AND retry_at > $2`,
        [accountKey, currentTime]
      );
      const cooldown = cooldownRows[0] || null;
      const hourlyDenied = usage.hourly.consumed >= this.hourlyLimit;
      const dailyDenied = usage.daily.consumed >= this.dailyLimit;
      if (hourlyDenied || dailyDenied || cooldown) {
        const hourlyEligibleAt = hourlyDenied
          ? await nextEligibleAt(
            client,
            accountKey,
            currentTime,
            'hourly',
            usage.hourly.consumed - this.hourlyLimit
          )
          : null;
        const dailyEligibleAt = dailyDenied
          ? await nextEligibleAt(
            client,
            accountKey,
            currentTime,
            'daily',
            usage.daily.consumed - this.dailyLimit
          )
          : null;
        const constraints = [
          hourlyEligibleAt && { retryAt: hourlyEligibleAt, window: 'hourly' },
          dailyEligibleAt && { retryAt: dailyEligibleAt, window: 'daily' },
          cooldown && {
            retryAt: cooldown.retry_at,
            window: cooldown.quota_period,
            reason: cooldown.quota_reason,
            providerCode: cooldown.provider_code
          }
        ].filter(Boolean);
        const retryAt = new Date(Math.max(
          ...constraints.map((constraint) => constraint.retryAt.getTime())
        ));
        const limiting = constraints.filter(
          (constraint) => constraint.retryAt.getTime() === retryAt.getTime()
        );
        const limitingWindow = limiting.length > 1
          ? 'both'
          : limiting[0].window;
        const eligible = constraints.map((constraint) => constraint.retryAt);
        if (!eligible.length) {
          throw new Error('GeoNames quota is exhausted but no eligible retry time was found');
        }
        return {
          allowed: false,
          limitingWindow,
          retryAt: retryAt.toISOString(),
          serverTime: currentTime.toISOString(),
          reason: cooldown?.quota_reason || 'PROVIDER_QUOTA_WAIT',
          quotaPeriod: cooldown?.quota_period || limitingWindow,
          providerCode: cooldown?.provider_code || null,
          hourly: withRemaining(usage.hourly.consumed, this.hourlyLimit),
          daily: withRemaining(usage.daily.consumed, this.dailyLimit)
        };
      }

      const { rows: reservationRows } = await client.query(
        `INSERT INTO geonames_credit_reservations (account_key, reserved_at)
         VALUES ($1, $2)
         RETURNING reservation_id`,
        [accountKey, currentTime]
      );
      return {
        allowed: true,
        reservationId: Number(reservationRows[0].reservation_id),
        serverTime: currentTime.toISOString(),
        hourly: withRemaining(usage.hourly.consumed + 1, this.hourlyLimit),
        daily: withRemaining(usage.daily.consumed + 1, this.dailyLimit)
      };
    });

    if (!admission.allowed) this.logDenied(accountKey, admission);
    return admission;
  }

  async recordProviderCooldown(username, {
    reason,
    period,
    providerCode = null,
    retryAfter = null
  }) {
    const accountKey = accountKeyFor(username);
    const result = await withTransaction(this.pool, async (client) => {
      await client.query(
        'SELECT pg_advisory_xact_lock(hashtextextended($1, 0))',
        [accountKey]
      );
      const { rows: clockRows } = await client.query(
        'SELECT clock_timestamp() AS current_time'
      );
      const currentTime = clockRows[0].current_time;
      const fallbackAt = new Date(
        currentTime.getTime() + cooldownDuration(period)
      );
      const providerAt = parseRetryAfter(retryAfter, currentTime);
      const requestedAt = providerAt && providerAt > fallbackAt
        ? providerAt
        : fallbackAt;
      const { rows } = await client.query(
        `INSERT INTO geonames_account_cooldowns
          (account_key, retry_at, quota_reason, quota_period, provider_code, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6)
         ON CONFLICT (account_key) DO UPDATE SET
           retry_at = GREATEST(
             geonames_account_cooldowns.retry_at,
             EXCLUDED.retry_at
           ),
           quota_reason = CASE
             WHEN EXCLUDED.retry_at >= geonames_account_cooldowns.retry_at
               THEN EXCLUDED.quota_reason
             ELSE geonames_account_cooldowns.quota_reason
           END,
           quota_period = CASE
             WHEN EXCLUDED.retry_at >= geonames_account_cooldowns.retry_at
               THEN EXCLUDED.quota_period
             ELSE geonames_account_cooldowns.quota_period
           END,
           provider_code = CASE
             WHEN EXCLUDED.retry_at >= geonames_account_cooldowns.retry_at
               THEN EXCLUDED.provider_code
             ELSE geonames_account_cooldowns.provider_code
           END,
           updated_at = EXCLUDED.updated_at
         RETURNING retry_at`,
        [accountKey, requestedAt, reason, period, providerCode, currentTime]
      );
      return rows[0].retry_at;
    });
    return result.toISOString();
  }

  async release(reservationId) {
    if (!Number.isSafeInteger(reservationId) || reservationId <= 0) {
      throw new TypeError('GeoNames reservation id must be a positive integer');
    }
    await this.pool.query(
      'DELETE FROM geonames_credit_reservations WHERE reservation_id = $1',
      [reservationId]
    );
  }

  async getStatus(username) {
    const accountKey = accountKeyFor(username);
    const { rows } = await this.pool.query(
      `WITH quota_clock AS (
         SELECT clock_timestamp() AS current_time
       ), usage AS (
         SELECT
           COUNT(*) FILTER (
             WHERE reservations.reserved_at > quota_clock.current_time - INTERVAL '60 minutes'
           )::integer AS hourly_consumed,
           COUNT(*) FILTER (
             WHERE reservations.reserved_at > quota_clock.current_time - INTERVAL '24 hours'
           )::integer AS daily_consumed
         FROM geonames_credit_reservations AS reservations
         CROSS JOIN quota_clock
         WHERE reservations.account_key = $1
           AND reservations.reserved_at > quota_clock.current_time - INTERVAL '24 hours'
       )
       SELECT quota_clock.current_time, usage.hourly_consumed, usage.daily_consumed
       FROM quota_clock CROSS JOIN usage`,
      [accountKey]
    );
    const row = rows[0];
    const cooldown = await this.pool.query(
      `SELECT retry_at, quota_reason, quota_period, provider_code
       FROM geonames_account_cooldowns
       WHERE account_key = $1 AND retry_at > clock_timestamp()`,
      [accountKey]
    );
    return {
      serverTime: row.current_time.toISOString(),
      hourly: withRemaining(Number(row.hourly_consumed), this.hourlyLimit),
      daily: withRemaining(Number(row.daily_consumed), this.dailyLimit),
      providerCooldown: cooldown.rows[0] ? {
        retryAt: cooldown.rows[0].retry_at.toISOString(),
        reason: cooldown.rows[0].quota_reason,
        period: cooldown.rows[0].quota_period,
        providerCode: cooldown.rows[0].provider_code
      } : null
    };
  }

  logDenied(accountKey, admission) {
    if (!this.logger?.warn) return;
    const now = Date.now();
    const lastLoggedAt = this.lastDenialLogAt.get(accountKey) || 0;
    if (now - lastLoggedAt < 60_000) return;
    this.lastDenialLogAt.set(accountKey, now);
    this.logger.warn({
      event: 'geonames.quota_admission_denied',
      limitingWindow: admission.limitingWindow,
      hourlyConsumed: admission.hourly.consumed,
      hourlyRemaining: admission.hourly.remaining,
      dailyConsumed: admission.daily.consumed,
      dailyRemaining: admission.daily.remaining,
      nextEligibleAt: admission.retryAt
    }, 'GeoNames account quota admission denied');
  }
}

function accountKeyFor(username) {
  if (typeof username !== 'string' || !username) {
    throw new TypeError('GeoNames username is required for quota admission');
  }
  return createHash('sha256').update(username).digest('hex');
}

function cooldownDuration(period) {
  if (period === 'daily') return 24 * 60 * 60 * 1000;
  if (period === 'weekly') return 7 * 24 * 60 * 60 * 1000;
  return 60 * 60 * 1000;
}

function parseRetryAfter(value, currentTime) {
  if (typeof value !== 'string' || !value.trim()) return null;
  const trimmed = value.trim();
  const seconds = /^\d+$/.test(trimmed) ? Number(trimmed) : null;
  const date = seconds === null
    ? new Date(trimmed)
    : new Date(currentTime.getTime() + seconds * 1000);
  if (!Number.isFinite(date.getTime()) || date <= currentTime) return null;
  return date;
}

async function readUsage(client, accountKey, currentTime) {
  const { rows } = await client.query(
    `SELECT
       COUNT(*) FILTER (
         WHERE reserved_at > $2::timestamptz - INTERVAL '60 minutes'
       )::integer AS hourly_consumed,
       COUNT(*) FILTER (
         WHERE reserved_at > $2::timestamptz - INTERVAL '24 hours'
       )::integer AS daily_consumed
     FROM geonames_credit_reservations
     WHERE account_key = $1
       AND reserved_at > $2::timestamptz - INTERVAL '24 hours'`,
    [accountKey, currentTime]
  );
  return {
    hourly: { consumed: Number(rows[0].hourly_consumed) },
    daily: { consumed: Number(rows[0].daily_consumed) }
  };
}

async function nextEligibleAt(client, accountKey, currentTime, window, offset) {
  const interval = window === 'hourly' ? '60 minutes' : '24 hours';
  const { rows } = await client.query(
    `SELECT reserved_at + INTERVAL '${interval}' AS eligible_at
     FROM geonames_credit_reservations
     WHERE account_key = $1
       AND reserved_at > $2::timestamptz - INTERVAL '${interval}'
     ORDER BY reserved_at, reservation_id
     OFFSET $3
     LIMIT 1`,
    [accountKey, currentTime, offset]
  );
  if (!rows[0]) {
    throw new Error(`Could not calculate the next eligible GeoNames ${window} credit time`);
  }
  return rows[0].eligible_at;
}

async function removeExpiredReservations(client, currentTime, batchSize) {
  await client.query(
    `WITH expired AS (
       SELECT reservation_id
       FROM geonames_credit_reservations
       WHERE reserved_at <= $1::timestamptz - INTERVAL '24 hours'
       ORDER BY reserved_at, reservation_id
       LIMIT $2
       FOR UPDATE SKIP LOCKED
     )
     DELETE FROM geonames_credit_reservations AS reservations
     USING expired
     WHERE reservations.reservation_id = expired.reservation_id`,
    [currentTime, batchSize]
  );
}

function withRemaining(consumed, limit) {
  return { limit, consumed, remaining: Math.max(0, limit - consumed) };
}

async function withTransaction(pool, run) {
  const client = await pool.connect();
  let transactionStarted = false;
  try {
    await client.query('BEGIN');
    transactionStarted = true;
    const result = await run(client);
    await client.query('COMMIT');
    transactionStarted = false;
    return result;
  } catch (error) {
    if (transactionStarted) {
      try {
        await client.query('ROLLBACK');
      } catch (rollbackError) {
        throw new AggregateError(
          [error, rollbackError],
          'GeoNames quota admission failed and its transaction could not be rolled back'
        );
      }
    }
    throw error;
  } finally {
    client.release();
  }
}

module.exports = {
  GeoNamesQuotaManager,
  accountKeyFor,
  cooldownDuration,
  parseRetryAfter
};
