# task-queue

A typed async task queue for Node. You hand it a job and a worker function; it runs jobs with bounded concurrency, retries the failures with exponential backoff, dead-letters the ones that never recover, and shuts down without dropping work in progress. Written in TypeScript with no runtime dependencies.

I built this because the same pattern keeps coming up: a pile of jobs to run against something slow and occasionally flaky (a scoring service, an external API), and you want a few running at once, sane retries, and a clean stop. Reaching for a Redis-backed queue is overkill when the work fits in one process.

## Using it

```ts
import { TaskQueue } from './src/queue.js';

const queue = new TaskQueue<string, number>(
  async (url, ctx) => {
    const res = await fetch(url, { signal: ctx.signal });
    if (!res.ok) throw new Error(`status ${res.status}`);
    return res.status;
  },
  { concurrency: 4, maxAttempts: 3, baseDelayMs: 200 },
);

queue.on('retry', (job, err, ms) => console.log(`retrying in ${ms}ms: ${err.message}`));
queue.on('dead', (job, err) => console.log(`gave up: ${err.message}`));

const status = await queue.add('https://example.com');
await queue.shutdown();
```

`add` returns a promise that resolves when the job finally succeeds and rejects if it dead-letters. There's a runnable demo that pushes flaky eval jobs through the queue:

```bash
npm install
npm run demo
```

## What it does

**Bounded concurrency.** A worker pool runs at most N jobs at once. The rest wait their turn.

**Retries with backoff.** A failed job is retried up to `maxAttempts`, with the delay doubling each time and capped at `maxDelayMs`. The delay uses full jitter, so when a batch of jobs fails together they don't all retry on the same beat and hammer whatever just recovered. A waiting retry releases its worker slot, so a slow-failing job can't starve the pool.

**Dead-letter.** Once a job runs out of attempts it's dead-lettered: a `dead` event fires and the `add` promise rejects. Nothing silently disappears.

**Backpressure.** Set `capacity` and `add` rejects with `QueueFullError` once too many jobs are waiting, so a producer can't pile work up without bound.

**Graceful shutdown.** `shutdown()` stops accepting new jobs and waits for the in-flight ones to finish. Pass a `timeoutMs` and any stragglers get their `AbortSignal` aborted while the rest are rejected, so a deploy doesn't hang forever on a stuck job.

**Typed events.** `completed`, `failed`, `retry`, `dead`, and `drained` all carry typed arguments through a small wrapper over Node's `EventEmitter`.

## Tests

```bash
npm test
```

Ten tests on Node's built-in runner. The backoff function is pure, so its math (doubling, the cap, the jitter window) is tested directly with an injected random source. The queue tests use controllable promise gates rather than real timing to assert the behavior deterministically: the concurrency ceiling holds, a flaky job retries then succeeds, an always-failing one dead-letters after the right number of attempts, a full queue rejects, and shutdown waits for the active job before resolving.

## One design note

The queue takes a `Scheduler` (`now` plus a cancelable `schedule`) and defaults to one backed by `setTimeout`. That seam is why retry and timeout logic is testable without waiting on the clock, and it's the same hook you'd use to plug in a different timer in another runtime. Everything time-related goes through it.

## Notes

This is a single-process queue: jobs live in memory, so a crash loses what's queued. That's the right trade when the work is short-lived and restartable. If you need jobs to survive a restart or span machines, the worker function and event surface map cleanly onto a durable backend (BullMQ, SQS); this keeps the same shape without the infrastructure.
