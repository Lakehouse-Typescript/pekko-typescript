import { deepStrictEqual } from "node:assert/strict";
import {
  ActorSystem,
  Behaviors,
  whenTerminated,
  type ActorRef,
  type Behavior,
  type Cancellable,
  type Scheduler,
  type SpawnOptions,
} from "./actor/index.js";
import { Queue } from "./actor/queue.js";
import { duration, integer, PekkoError } from "./errors.js";

type Job = { at: number; run: () => void };
export class ManualTime implements Scheduler {
  private time = 0;
  private jobs = new Set<Job>();
  now() {
    return this.time;
  }
  get pending() {
    return this.jobs.size;
  }
  scheduleOnce(delayMs: number, run: () => void): Cancellable {
    const job = { at: this.time + duration(delayMs), run };
    this.jobs.add(job);
    let cancelled = false;
    return {
      cancel: () => this.jobs.delete(job) && (cancelled = true),
      get isCancelled() {
        return cancelled;
      },
    };
  }
  advance(ms: number) {
    const until = this.time + integer(ms, "ms", 0);
    for (let n = 0; n < 1_000_000; n++) {
      let next: Job | undefined;
      for (const job of this.jobs)
        if (job.at <= until && (!next || job.at < next.at)) next = job;
      if (!next) {
        this.time = until;
        return;
      }
      this.time = next.at;
      this.jobs.delete(next);
      next.run();
    }
    throw new PekkoError(
      "INVALID_ARGUMENT",
      "Manual timer execution limit reached",
    );
  }
}

type Waiter<T> = {
  deliver: (value: T) => void;
  reject: (cause: unknown) => void;
};
export class TestProbe<T> {
  readonly ref: ActorRef<T>;
  private messages = new Queue<T>();
  private waiters = new Set<Waiter<T>>();
  private closed = false;
  constructor(system: ActorSystem<never>, name?: string) {
    const behavior = Behaviors.receiveMessage<T>((msg) => {
      const first = this.waiters.values().next().value;
      if (first) first.deliver(msg);
      else this.messages.push(msg);
    });
    this.ref = name
      ? system.spawn(behavior, name)
      : system.spawnAnonymous(behavior);
    void whenTerminated(this.ref).then(() => {
      this.closed = true;
      for (const waiter of this.waiters)
        waiter.reject(new PekkoError("CLOSED", "Probe stopped"));
    });
  }
  get size() {
    return this.messages.size;
  }
  receiveMessage(timeoutMs = 3000): Promise<T> {
    duration(timeoutMs);
    if (this.messages.size) return Promise.resolve(this.messages.take());
    if (this.closed)
      return Promise.reject(new PekkoError("CLOSED", "Probe stopped"));
    return new Promise((resolve, reject) => {
      const cleanup = () => {
        clearTimeout(timer);
        this.waiters.delete(waiter);
      };
      const waiter: Waiter<T> = {
        deliver: (value) => {
          cleanup();
          resolve(value);
        },
        reject: (cause) => {
          cleanup();
          reject(cause);
        },
      };
      const timer = setTimeout(
        () =>
          waiter.reject(
            new PekkoError(
              "PROBE_TIMEOUT",
              "Probe timed out after " + timeoutMs + " ms",
            ),
          ),
        timeoutMs,
      );
      this.waiters.add(waiter);
    });
  }
  async expectMessage(expected: T, timeoutMs = 3000) {
    const value = await this.receiveMessage(timeoutMs);
    deepStrictEqual(value, expected);
    return value;
  }
  async expectNoMessage(withinMs = 50) {
    try {
      await this.receiveMessage(withinMs);
    } catch (error) {
      if (error instanceof PekkoError && error.code === "PROBE_TIMEOUT") return;
      throw error;
    }
    throw new Error("Probe received an unexpected message");
  }
  async receiveMessages(count: number, timeoutMs = 3000): Promise<T[]> {
    integer(count, "count", 0);
    const deadline = Date.now() + duration(timeoutMs);
    const values: T[] = [];
    while (values.length < count)
      values.push(
        await this.receiveMessage(Math.max(0, deadline - Date.now())),
      );
    return values;
  }
}

export class ActorTestKit {
  readonly system: ActorSystem<never>;
  readonly time = new ManualTime();
  constructor(name = "test") {
    this.system = new ActorSystem(name, { scheduler: this.time });
  }
  spawn<T>(behavior: Behavior<T>, name?: string, options?: SpawnOptions) {
    return name
      ? this.system.spawn(behavior, name, options)
      : this.system.spawnAnonymous(behavior, options);
  }
  createTestProbe<T>(name?: string) {
    return new TestProbe<T>(this.system, name);
  }
  async advance(ms: number) {
    await this.system.whenIdle();
    this.time.advance(ms);
    await this.system.whenIdle();
  }
  shutdown() {
    return this.system.terminate();
  }
  async [Symbol.asyncDispose]() {
    await this.shutdown();
  }
}
