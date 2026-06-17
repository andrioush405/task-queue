import { EventEmitter } from 'node:events';

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Listener = (...args: any[]) => void;

// A thin typed layer over EventEmitter so listeners get real argument types
// instead of any[]. emit stays protected: only the queue raises its own events.
export class TypedEmitter<E extends Record<keyof E, Listener>> {
  private readonly emitter = new EventEmitter();

  on<K extends keyof E>(name: K, fn: E[K]): this {
    this.emitter.on(name as string, fn as Listener);
    return this;
  }

  once<K extends keyof E>(name: K, fn: E[K]): this {
    this.emitter.once(name as string, fn as Listener);
    return this;
  }

  off<K extends keyof E>(name: K, fn: E[K]): this {
    this.emitter.off(name as string, fn as Listener);
    return this;
  }

  protected emit<K extends keyof E>(name: K, ...args: Parameters<E[K]>): void {
    this.emitter.emit(name as string, ...args);
  }
}
