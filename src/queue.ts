import { randomUUID } from 'node:crypto';

import { computeBackoff } from './backoff.js';
import { TypedEmitter } from './emitter.js';
import { realScheduler } from './scheduler.js';
import type { Handler, JobRecord, Metrics, QueueEvents, QueueOptions, Scheduler } from './types.js';

export class QueueFullError extends Error {
  constructor() {
    super('queue is at capacity');
    this.name = 'QueueFullError';
  }
}

export class ShutdownError extends Error {
  constructor() {
    super('queue is shutting down');
    this.name = 'ShutdownError';
  }
}

// Internal record carries the promise handles so add()'s promise can settle
// on the terminal state, which may be several retries later.
interface Internal<T, R> extends JobRecord<T> {
  resolve: (result: R) => void;
  reject: (error: Error) => void;
  controller: AbortController;
}

export class TaskQueue<T, R = void> extends TypedEmitter<QueueEvents<T, R>> {
  private readonly handler: Handler<T, R>;
  private readonly concurrency: number;
  private readonly maxAttempts: number;
  private readonly baseDelayMs: number;
  private readonly maxDelayMs: number;
  private readonly capacity: number;
  private readonly jitter: boolean;
  private readonly scheduler: Scheduler;

  private pending: Internal<T, R>[] = [];
  private readonly active = new Set<Internal<T, R>>();
  private readonly waiting = new Map<Internal<T, R>, () => void>(); // job -> cancel its retry timer
  private shuttingDown = false;

  private readonly counters = { completed: 0, failed: 0, dead: 0 };

  constructor(handler: Handler<T, R>, options: QueueOptions = {}) {
    super();
    this.handler = handler;
    this.concurrency = options.concurrency ?? 4;
    this.maxAttempts = options.maxAttempts ?? 3;
    this.baseDelayMs = options.baseDelayMs ?? 200;
    this.maxDelayMs = options.maxDelayMs ?? 10_000;
    this.capacity = options.capacity ?? Number.POSITIVE_INFINITY;
    this.jitter = options.jitter ?? true;
    this.scheduler = options.scheduler ?? realScheduler;
  }

  // Enqueue a job. The promise resolves when the job finally succeeds and
  // rejects if it dead-letters or the queue is shutting down.
  add(payload: T): Promise<R> {
    if (this.shuttingDown) return Promise.reject(new ShutdownError());
    if (this.pending.length >= this.capacity) return Promise.reject(new QueueFullError());

    return new Promise<R>((resolve, reject) => {
      const job: Internal<T, R> = {
        id: randomUUID(),
        payload,
        attempt: 0,
        state: 'pending',
        enqueuedAt: this.scheduler.now(),
        resolve,
        reject,
        controller: new AbortController(),
      };
      this.pending.push(job);
      this.pump();
    });
  }

  size(): { pending: number; active: number } {
    return { pending: this.pending.length, active: this.active.size };
  }

  metrics(): Metrics {
    return {
      pending: this.pending.length,
      active: this.active.size,
      completed: this.counters.completed,
      failed: this.counters.failed,
      dead: this.counters.dead,
    };
  }

  // Start jobs until the worker pool is full, then report idle if there's nothing left.
  private pump(): void {
    while (this.active.size < this.concurrency && this.pending.length > 0) {
      const job = this.pending.shift()!;
      void this.run(job);
    }

    if (this.active.size === 0 && this.pending.length === 0 && this.waiting.size === 0) {
      this.emit('drained');
    }
  }

  private async run(job: Internal<T, R>): Promise<void> {
    job.attempt += 1;
    job.state = 'active';
    this.active.add(job);

    try {
      const result = await this.handler(job.payload, {
        id: job.id,
        attempt: job.attempt,
        signal: job.controller.signal,
      });

      job.state = 'completed';
      this.counters.completed += 1;
      this.active.delete(job);
      this.emit('completed', job, result);
      job.resolve(result);
    } catch (caught) {
      const error = caught instanceof Error ? caught : new Error(String(caught));
      this.counters.failed += 1;
      this.active.delete(job);
      job.state = 'failed';
      this.emit('failed', job, error);

      if (job.attempt < this.maxAttempts && !this.shuttingDown) {
        this.scheduleRetry(job, error);
      } else {
        this.deadLetter(job, error);
      }
    } finally {
      this.pump();
    }
  }

  // Release the worker slot, wait out the backoff, then re-queue. Retries don't
  // hold a worker while they wait, so a slow-failing job can't starve the pool.
  private scheduleRetry(job: Internal<T, R>, error: Error): void {
    const delay = computeBackoff({
      attempt: job.attempt,
      baseDelayMs: this.baseDelayMs,
      maxDelayMs: this.maxDelayMs,
      jitter: this.jitter,
    });

    job.state = 'waiting';
    this.emit('retry', job, error, delay);

    const cancel = this.scheduler.schedule(delay, () => {
      this.waiting.delete(job);
      if (this.shuttingDown) {
        this.deadLetter(job, error);
        this.pump();
        return;
      }
      job.state = 'pending';
      this.pending.push(job);
      this.pump();
    });

    this.waiting.set(job, cancel);
  }

  private deadLetter(job: Internal<T, R>, error: Error): void {
    job.state = 'dead';
    this.counters.dead += 1;
    this.emit('dead', job, error);
    job.reject(error);
  }

  // Stop accepting work and wait for in-flight jobs to finish. With a timeout,
  // straggling jobs get their abort signal and anything still queued is rejected.
  async shutdown(opts: { timeoutMs?: number } = {}): Promise<void> {
    this.shuttingDown = true;

    // Jobs waiting on a backoff timer won't get their retry now; dead-letter them.
    for (const [job, cancel] of this.waiting) {
      cancel();
      this.deadLetter(job, new ShutdownError());
    }
    this.waiting.clear();

    const drained = new Promise<void>((resolve) => {
      if (this.active.size === 0 && this.pending.length === 0) {
        resolve();
        return;
      }
      this.once('drained', resolve);
    });

    if (opts.timeoutMs == null) {
      await drained;
      return;
    }

    let cancelTimeout: (() => void) | undefined;
    const timedOut = new Promise<void>((resolve) => {
      cancelTimeout = this.scheduler.schedule(opts.timeoutMs!, () => {
        for (const job of this.active) job.controller.abort();
        const leftover = this.pending;
        this.pending = [];
        for (const job of leftover) this.deadLetter(job, new ShutdownError());
        resolve();
      });
    });

    await Promise.race([drained, timedOut]);
    cancelTimeout?.();
  }
}
