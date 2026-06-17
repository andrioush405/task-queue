import type { Scheduler } from './types.js';

export const realScheduler: Scheduler = {
  now: () => Date.now(),
  schedule(ms, fn) {
    const handle = setTimeout(fn, ms);
    return () => clearTimeout(handle);
  },
};
