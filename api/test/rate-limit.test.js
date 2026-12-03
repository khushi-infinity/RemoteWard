import test from 'node:test';
import assert from 'node:assert/strict';
import { createRateLimiter } from '../src/middleware/rate-limit.js';

const logger = { debug() {}, info() {}, warn() {}, error() {} };

function createResponse() {
  const headers = {};
  let statusCode = 200;
  let payload;
  return {
    headers,
    get statusCode() {
      return statusCode;
    },
    get payload() {
      return payload;
    },
    set(name, value) {
      headers[name.toLowerCase()] = String(value);
      return this;
    },
    status(code) {
      statusCode = code;
      return this;
    },
    json(body) {
      payload = body;
      return this;
    },
  };
}

const request = { ip: '203.0.113.7', id: 'req-1', method: 'POST', originalUrl: '/api/v1/files' };

test('allows requests up to the limit and rejects the next one with 429', async () => {
  let count = 0;
  const counter = {
    async hit() {
      count += 1;
      return { count, ttlSeconds: 42 };
    },
  };
  const limiter = createRateLimiter({ counter, max: 2, windowSeconds: 60, logger });

  const outcomes = [];
  for (let index = 0; index < 3; index += 1) {
    const response = createResponse();
    let allowed = false;
    await limiter(request, response, () => {
      allowed = true;
    });
    outcomes.push({ allowed, response });
  }

  assert.equal(outcomes[0].allowed, true);
  assert.equal(outcomes[1].allowed, true);
  assert.equal(outcomes[2].allowed, false);
  assert.equal(outcomes[2].response.statusCode, 429);
  assert.equal(outcomes[2].response.headers['retry-after'], '42');
  assert.equal(outcomes[2].response.payload.error.code, 'RATE_LIMITED');
  assert.equal(outcomes[0].response.headers['ratelimit-limit'], '2');
  assert.equal(outcomes[0].response.headers['ratelimit-remaining'], '1');
  assert.equal(outcomes[2].response.headers['ratelimit-remaining'], '0');
});

test('fails open when Redis is unavailable', async () => {
  const counter = {
    async hit() {
      throw new Error('redis down');
    },
  };
  const limiter = createRateLimiter({ counter, max: 1, windowSeconds: 60, logger });
  const response = createResponse();
  let allowed = false;

  await limiter(request, response, () => {
    allowed = true;
  });

  assert.equal(allowed, true);
  assert.equal(response.statusCode, 200);
});
