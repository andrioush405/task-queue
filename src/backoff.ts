export interface BackoffParams {
  attempt: number; // 1-based attempt that just failed
  baseDelayMs: number;
  maxDelayMs: number;
  jitter: boolean;
  random?: () => number; // injectable for deterministic tests
}

// Exponential backoff capped at maxDelayMs, with optional full jitter.
// Full jitter spreads retries across the whole window, which avoids a thundering
// herd when many jobs fail at the same moment and all retry on the same beat.
export function computeBackoff({
  attempt,
  baseDelayMs,
  maxDelayMs,
  jitter,
  random = Math.random,
}: BackoffParams): number {
  const exponential = Math.min(maxDelayMs, baseDelayMs * 2 ** (attempt - 1));
  if (!jitter) return exponential;
  return Math.round(random() * exponential);
}
