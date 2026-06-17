import { test } from 'node:test';
import assert from 'node:assert/strict';

import { TaskQueue, QueueFullError, ShutdownError } from '../src/queue.js';

const delay = (ms: number) => new Promise((r) => setTimeout(r, ms));

// A promise the test can resolve on demand, to hold a job in a known state.
function gate() {
  let open!: () => void;
  const promise = new Promise<void>((resolve) => {
    open = resolve;
  });
  return { promise, open };
}

test('runs a job and resolves with its result', async () => {
  const q = new TaskQueue<number, number>(async (n) => n * 2);

  const events: number[] = [];
  q.on('completed', (_job, result) => events.push(result));

  const result = await q.add(21);
  assert.equal(result, 42);
  assert.deepEqual(events, [42]);
  assert.equal(q.metrics().completed, 1);
});

test('retries a failing job then succeeds', async () => {
  let calls = 0;
  const q = new TaskQueue<string, string>(
    async () => {
      calls += 1;
      if (calls < 2) throw new Error('flaky');
      return 'ok';
    },
    { baseDelayMs: 1, jitter: false },
  );

  const result = await q.add('go');
  assert.equal(result, 'ok');
  assert.equal(calls, 2);
});

test('dead-letters after exhausting attempts', async () => {
  const q = new TaskQueue<string, string>(
    async () => {
      throw new Error('always down');
    },
    { maxAttempts: 3, baseDelayMs: 1, jitter: false },
  );

  let deadFired = 0;
  q.on('dead', () => (deadFired += 1));

  await assert.rejects(q.add('go'), /always down/);
  assert.equal(deadFired, 1);
  assert.equal(q.metrics().dead, 1);
  assert.equal(q.metrics().failed, 3); // three attempts, all failed
});

test('never runs more than the concurrency limit at once', async () => {
  let running = 0;
  let peak = 0;

  const q = new TaskQueue<number, void>(
    async () => {
      running += 1;
      peak = Math.max(peak, running);
      await delay(10);
      running -= 1;
    },
    { concurrency: 2 },
  );

  await Promise.all([0, 1, 2, 3, 4].map((n) => q.add(n)));
  assert.equal(peak, 2);
});

test('rejects new work when pending is at capacity', async () => {
  const g = gate();
  const q = new TaskQueue<number, void>(async () => g.promise, {
    concurrency: 1,
    capacity: 1,
  });

  q.add(1).catch(() => {}); // becomes active, pending is now empty
  q.add(2).catch(() => {}); // sits in pending (length 1 == capacity)

  await assert.rejects(q.add(3), QueueFullError); // pending is full

  g.open();
  await delay(20);
});

test('shutdown waits for an in-flight job to finish', async () => {
  const g = gate();
  let finished = false;

  const q = new TaskQueue<number, void>(async () => {
    await g.promise;
    finished = true;
  });

  q.add(1).catch(() => {});
  await delay(5); // let it become active

  const shutdownDone = q.shutdown();
  assert.equal(finished, false); // shutdown should still be waiting

  g.open();
  await shutdownDone;
  assert.equal(finished, true);
});

test('shutdown rejects new adds', async () => {
  const q = new TaskQueue<number, void>(async () => {});
  await q.shutdown();
  await assert.rejects(q.add(1), ShutdownError);
});
