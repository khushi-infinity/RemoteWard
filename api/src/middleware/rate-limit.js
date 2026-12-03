/**
 * Redis-backed fixed-window rate limiter.
 *
 * The window is anchored at the first request of the window and the counter key
 * carries a TTL, so there is no unbounded key growth. One Lua script keeps
 * INCR + EXPIRE atomic across API replicas.
 *
 * Availability choice: if Redis is unreachable the limiter fails open. Rate
 * limiting is a protective measure, not an authorization boundary, so accepting
 * traffic is preferable to taking the ingestion path down with Redis.
 */
const FIXED_WINDOW_SCRIPT = `
local current = redis.call('INCR', KEYS[1])
local ttl = redis.call('TTL', KEYS[1])
if ttl < 0 then
  redis.call('EXPIRE', KEYS[1], ARGV[1])
  ttl = tonumber(ARGV[1])
end
return { current, ttl }
`;

export function createRedisCounter(redis) {
  return {
    async hit(key, windowSeconds) {
      const [count, ttl] = await redis.eval(FIXED_WINDOW_SCRIPT, 1, key, String(windowSeconds));
      return { count: Number(count), ttlSeconds: Number(ttl) };
    },
  };
}

export function createRateLimiter({
  counter,
  max,
  windowSeconds,
  keyPrefix = 'ratelimit',
  logger,
  clientKey = (req) => req.ip ?? 'unknown',
}) {
  return async function rateLimit(req, res, next) {
    const identity = clientKey(req);
    const bucketKey = `${keyPrefix}:${identity}`;

    let outcome;
    try {
      outcome = await counter.hit(bucketKey, windowSeconds);
    } catch (error) {
      logger.warn('rate_limiter_unavailable', { requestId: req.id, error });
      return next();
    }

    const { count, ttlSeconds } = outcome;
    const remaining = Math.max(0, max - count);
    res.set('RateLimit-Limit', String(max));
    res.set('RateLimit-Remaining', String(remaining));
    res.set('RateLimit-Reset', String(Math.max(0, ttlSeconds)));

    if (count > max) {
      const retryAfter = Math.max(1, ttlSeconds);
      res.set('Retry-After', String(retryAfter));
      logger.warn('rate_limit_exceeded', { requestId: req.id, identity, count });
      return res.status(429).json({
        error: {
          code: 'RATE_LIMITED',
          message: `Rate limit of ${max} requests per ${windowSeconds}s exceeded.`,
          retryAfterSeconds: retryAfter,
          requestId: req.id,
        },
      });
    }

    return next();
  };
}
