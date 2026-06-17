export type JobState = 'pending' | 'active' | 'waiting' | 'completed' | 'failed' | 'dead';

export interface JobContext {
  readonly id: string;
  readonly attempt: number; // 1-based, the attempt currently running
  readonly signal: AbortSignal; // aborts if shutdown times out while this job is in flight
}

export type Handler<T, R> = (payload: T, ctx: JobContext) => Promise<R>;

export interface JobRecord<T> {
  readonly id: string;
  readonly payload: T;
  attempt: number; // attempts started so far
  state: JobState;
  enqueuedAt: number;
}

// Injectable so tests can drive time instead of waiting on real timers.
export interface Scheduler {
  now(): number;
  schedule(ms: number, fn: () => void): () => void; // returns a cancel function
}

export interface QueueOptions {
  concurrency?: number; // max jobs running at once (default 4)
  maxAttempts?: number; // total tries before a job is dead-lettered (default 3)
  baseDelayMs?: number; // first retry delay (default 200)
  maxDelayMs?: number; // ceiling for backoff (default 10_000)
  capacity?: number; // max pending jobs before add() rejects (default Infinity)
  jitter?: boolean; // full jitter on retry delays (default true)
  scheduler?: Scheduler;
}

export interface Metrics {
  pending: number;
  active: number;
  completed: number;
  failed: number; // total failed attempts, including ones that were retried
  dead: number; // jobs that exhausted their attempts
}

export interface QueueEvents<T, R> {
  completed: (job: JobRecord<T>, result: R) => void;
  failed: (job: JobRecord<T>, error: Error) => void; // one attempt failed
  retry: (job: JobRecord<T>, error: Error, delayMs: number) => void;
  dead: (job: JobRecord<T>, error: Error) => void; // attempts exhausted
  drained: () => void; // queue went idle
}
