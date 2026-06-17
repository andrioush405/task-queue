import { test } from 'node:test';
import assert from 'node:assert/strict';

import { computeBackoff } from '../src/backoff.js';

test('without jitter the delay doubles each attempt', () => {
  const base = { baseDelayMs: 100, maxDelayMs: 10_000, jitter: false };
  assert.equal(computeBackoff({ attempt: 1, ...base }), 100);
  assert.equal(computeBackoff({ attempt: 2, ...base }), 200);
  assert.equal(computeBackoff({ attempt: 3, ...base }), 400);
});

test('the delay is capped at maxDelayMs', () => {
  const delay = computeBackoff({ attempt: 10, baseDelayMs: 100, maxDelayMs: 1_000, jitter: false });
  assert.equal(delay, 1_000);
});

test('full jitter scales the exponential window by the random draw', () => {
  const base = { attempt: 3, baseDelayMs: 100, maxDelayMs: 10_000, jitter: true };
  // attempt 3 exponential window is 400ms
  assert.equal(computeBackoff({ ...base, random: () => 1 }), 400);
  assert.equal(computeBackoff({ ...base, random: () => 0 }), 0);
  assert.equal(computeBackoff({ ...base, random: () => 0.5 }), 200);
});
