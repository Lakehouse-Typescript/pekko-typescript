import { performance } from "node:perf_hooks";
import { duration } from "../errors.js";

export interface Cancellable {
  cancel(): boolean;
  readonly isCancelled: boolean;
}
export interface Scheduler {
  now(): number;
  scheduleOnce(delayMs: number, task: () => void): Cancellable;
}

export class RealScheduler implements Scheduler {
  now(): number {
    return performance.now();
  }
  scheduleOnce(delayMs: number, task: () => void): Cancellable {
    let cancelled = false,
      fired = false;
    const handle = setTimeout(() => {
      fired = true;
      task();
    }, duration(delayMs));
    return {
      cancel() {
        if (fired || cancelled) return false;
        clearTimeout(handle);
        return (cancelled = true);
      },
      get isCancelled() {
        return cancelled;
      },
    };
  }
}

export interface TimerScheduler<T> {
  startSingleTimer(key: unknown, message: T, delayMs: number): void;
  startTimerAtFixedRate(
    key: unknown,
    message: T,
    intervalMs: number,
    initialDelayMs?: number,
  ): void;
  startTimerWithFixedDelay(
    key: unknown,
    message: T,
    delayMs: number,
    initialDelayMs?: number,
  ): void;
  isTimerActive(key: unknown): boolean;
  cancel(key: unknown): void;
  cancelAll(): void;
}

export class Timers<T> implements TimerScheduler<T> {
  private readonly active = new Map<unknown, Cancellable>();
  constructor(
    private clock: Scheduler,
    private deliver: (msg: T, valid: () => boolean) => void,
  ) {}
  isTimerActive(key: unknown) {
    return this.active.has(key);
  }
  cancel(key: unknown) {
    this.active.get(key)?.cancel();
    this.active.delete(key);
  }
  cancelAll() {
    for (const timer of this.active.values()) timer.cancel();
    this.active.clear();
  }
  startSingleTimer(key: unknown, message: T, delayMs: number) {
    this.start(key, message, delayMs);
  }
  startTimerAtFixedRate(
    key: unknown,
    message: T,
    intervalMs: number,
    initialDelayMs = intervalMs,
  ) {
    this.start(
      key,
      message,
      initialDelayMs,
      duration(intervalMs, "intervalMs", 1),
      true,
    );
  }
  startTimerWithFixedDelay(
    key: unknown,
    message: T,
    delayMs: number,
    initialDelayMs = delayMs,
  ) {
    this.start(key, message, initialDelayMs, duration(delayMs, "delayMs", 1));
  }
  private start(
    key: unknown,
    message: T,
    delayMs: number,
    period?: number,
    fixedRate = false,
  ) {
    duration(delayMs);
    this.cancel(key);
    let due = this.clock.now() + delayMs;
    let handle: Cancellable;
    // The timer identity is checked again at dequeue, even after its callback has fired.
    const fire = () => {
      if (this.active.get(key) !== handle) return;
      if (period !== undefined) {
        due = (fixedRate ? due : this.clock.now()) + period;
        handle = this.clock.scheduleOnce(
          Math.max(0, Math.ceil(due - this.clock.now())),
          fire,
        );
        this.active.set(key, handle);
      }
      this.deliver(message, () => {
        if (this.active.get(key) !== handle) return false;
        if (period === undefined) this.active.delete(key);
        return true;
      });
    };
    handle = this.clock.scheduleOnce(delayMs, fire);
    this.active.set(key, handle);
  }
}
