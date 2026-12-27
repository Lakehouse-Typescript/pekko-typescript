import { check, duration, integer, PekkoError } from "../errors.js";
import {
  Behaviors,
  type ActorContext,
  type Behavior,
  type MaybePromise,
  type Receiver,
  type Signal,
  type Strategy,
} from "./behavior.js";
import {
  ask,
  lifecycle,
  refOf,
  type ActorRef,
  type AskTimeout,
  type RecipientRef,
  type Result,
} from "./ref.js";
import {
  RealScheduler,
  Timers,
  type Cancellable,
  type Scheduler,
} from "./scheduler.js";
import { EventStream, type RuntimeEvent } from "./events.js";
import { Receptionist } from "./receptionist.js";
import { Queue } from "./queue.js";

export interface SpawnOptions {
  mailboxCapacity?: number;
  overflow?: "drop-new" | "drop-oldest" | "reject";
  throughput?: number;
}
export interface SystemOptions extends SpawnOptions {
  scheduler?: Scheduler;
}
export interface ActorRuntime {
  readonly name: string;
  readonly scheduler: Scheduler;
  readonly events: EventStream<RuntimeEvent>;
  readonly receptionist: Receptionist;
  readonly whenTerminated: Promise<void>;
  spawn<U>(
    behavior: Behavior<U>,
    name: string,
    options?: SpawnOptions,
  ): ActorRef<U>;
  spawnAnonymous<U>(behavior: Behavior<U>, options?: SpawnOptions): ActorRef<U>;
  stop(ref: ActorRef<never>): Promise<void>;
  gracefulStop(ref: ActorRef<never>): Promise<void>;
  whenIdle(): Promise<void>;
  terminate(): Promise<void>;
  addShutdownTask(task: () => MaybePromise<void>): () => void;
  inspect(): readonly ActorInfo[];
}
export interface ActorInfo {
  path: string;
  uid: string;
  mailboxSize: number;
  children: number;
  state: "starting" | "running" | "restarting" | "stopping" | "stopped";
  processed: number;
  dropped: number;
  failures: number;
  restarts: number;
}
interface LocalCell {
  spawnAnonymous<U>(behavior: Behavior<U>, options?: SpawnOptions): ActorRef<U>;
  runtime: Runtime;
  ref: ActorRef<never>;
  done: Promise<void>;
  parent: LocalCell | undefined;
  children: Map<string, LocalCell>;
  watchers: Map<LocalCell, (failure: Result<void>) => void>;
  outcome: Result<void> | undefined;
  stop(): void;
  drainAndStop(): void;
  inspect(): ActorInfo;
}
const cells = new WeakMap<ActorRef<never>, LocalCell>();
function settings(
  options: SpawnOptions,
  defaults?: Required<SpawnOptions>,
): Required<SpawnOptions> {
  const mailboxCapacity = integer(
    options.mailboxCapacity ??
      defaults?.mailboxCapacity ??
      Number.MAX_SAFE_INTEGER,
    "mailboxCapacity",
  );
  const throughput = integer(
    options.throughput ?? defaults?.throughput ?? 64,
    "throughput",
  );
  const overflow = options.overflow ?? defaults?.overflow ?? "drop-new";
  check(
    ["drop-new", "drop-oldest", "reject"].includes(overflow),
    "Invalid mailbox overflow strategy",
  );
  return { mailboxCapacity, throughput, overflow };
}
function local(system: ActorRuntime, ref: ActorRef<never>): LocalCell {
  const cell = cells.get(ref);
  check(
    cell && cell.runtime.system === system,
    "Expected a local actor from this system",
  );
  return cell;
}
class Runtime {
  active = 0;
  private readonly waiting = new Set<() => void>();
  private nextId = 0;
  private dispatches = 0;
  dispatch(run: () => void, yieldTurn: boolean) {
    // A ring of actors can perpetually wake different empty mailboxes without
    // exhausting any single actor's throughput budget.
    if (!yieldTurn && ++this.dispatches <= 256) queueMicrotask(run);
    else
      setImmediate(() => {
        this.dispatches = 0;
        run();
      });
  }
  constructor(
    readonly system: ActorRuntime,
    readonly defaults: Required<SpawnOptions>,
  ) {}
  anonymous() {
    return "$" + (++this.nextId).toString(36);
  }
  idle() {
    if (this.active === 0) return Promise.resolve();
    return new Promise<void>((resolve) => this.waiting.add(resolve));
  }
  release() {
    if (--this.active === 0) {
      for (const resolve of this.waiting) resolve();
      this.waiting.clear();
    }
  }
}

export class ActorSystem<T = never> implements ActorRuntime, ActorRef<T> {
  readonly events = new EventStream<RuntimeEvent>();
  readonly receptionist = new Receptionist();
  readonly scheduler: Scheduler;
  readonly whenTerminated: Promise<void>;
  readonly guardian: ActorRef<T>;
  private readonly root: Cell<T>;
  private readonly tasks = new Set<() => MaybePromise<void>>();
  private closing: Promise<void> | undefined;
  private readonly runtime: Runtime;
  constructor(
    readonly name: string,
    options: SystemOptions = {},
    behavior: Behavior<T> = Behaviors.empty<T>(),
  ) {
    check(/^[a-zA-Z0-9][\w-]*$/.test(name), "Invalid system name");
    this.scheduler = options.scheduler ?? new RealScheduler();
    this.runtime = new Runtime(this, settings(options));
    this.root = new Cell(
      this.runtime,
      undefined,
      "user",
      behavior,
      this.runtime.defaults,
    );
    this.guardian = this.root.ref;
    cells.set(this, this.root);
    lifecycle.set(this, lifecycle.get(this.guardian)!);
    this.whenTerminated = this.root.done.then(() => this.shutdown());
  }
  static create<T>(
    behavior: Behavior<T>,
    name: string,
    options: SystemOptions = {},
  ) {
    return new ActorSystem<T>(name, options, behavior);
  }
  get path() {
    return this.guardian.path;
  }
  get uid() {
    return this.guardian.uid;
  }
  readonly tell = (message: T) => this.guardian.tell(message);
  spawn<U>(behavior: Behavior<U>, name: string, options?: SpawnOptions) {
    if (this.closing) throw new PekkoError("CLOSED", "System is shutting down");
    return this.root.spawn(behavior, name, options);
  }
  spawnAnonymous<U>(
    behavior: Behavior<U>,
    options?: SpawnOptions,
  ): ActorRef<U> {
    if (this.closing) throw new PekkoError("CLOSED", "System is shutting down");
    return this.root.spawnAnonymous(behavior, options);
  }
  stop(ref: ActorRef<never>) {
    const cell = local(this, ref);
    cell.stop();
    return cell.done;
  }
  gracefulStop(ref: ActorRef<never>) {
    const cell = local(this, ref);
    cell.drainAndStop();
    return cell.done;
  }
  whenIdle() {
    return this.runtime.idle();
  }
  inspect(): ActorInfo[] {
    const result: ActorInfo[] = [];
    const todo: LocalCell[] = [this.root];
    for (const cell of todo) {
      result.push(cell.inspect());
      for (const child of cell.children.values()) todo.push(child);
    }
    return result;
  }
  addShutdownTask(task: () => MaybePromise<void>) {
    if (this.closing) throw new PekkoError("CLOSED", "System is shutting down");
    this.tasks.add(task);
    return () => {
      this.tasks.delete(task);
    };
  }
  private shutdown(): Promise<void> {
    return (this.closing ??= Promise.resolve().then(async () => {
      for (const task of [...this.tasks].reverse()) {
        try {
          await task();
        } catch (cause) {
          this.events.publish({
            type: "Failure",
            ref: this.guardian,
            cause,
            decision: "cleanup",
          });
        }
      }
      this.tasks.clear();
      this.root.stop();
      await this.root.done;
    }));
  }
  terminate() {
    void this.shutdown();
    return this.whenTerminated;
  }
  async [Symbol.asyncDispose]() {
    await this.terminate();
  }
}

// Registered regions may still need a final incarnation to drain work that
// was accepted before shutdown. The guardian closes after these hooks finish.
export function spawnRegionEntity<T>(
  system: ActorRuntime,
  behavior: Behavior<T>,
  options?: SpawnOptions,
) {
  const parent =
    system instanceof ActorSystem ? local(system, system.guardian) : system;
  return parent.spawnAnonymous(behavior, options);
}

type Delivery<T> = { value: unknown; adapt?: () => T; valid?: () => boolean };
type Notification = { signal: Signal; valid: () => boolean };
type Supervisor<T> = {
  behavior: Behavior<T>;
  strategy: Strategy;
  matches: (error: unknown) => boolean;
  attempts: number;
  since: number;
  resetAt: number;
};
const timeoutKey = Symbol("receive timeout");
const aborts = new WeakMap<AbortSignal, Promise<void>>();
function untilAborted(signal: AbortSignal) {
  if (signal.aborted) return Promise.resolve();
  let done = aborts.get(signal);
  if (!done) {
    done = new Promise<void>((resolve) =>
      signal.addEventListener("abort", () => resolve(), { once: true }),
    );
    aborts.set(signal, done);
  }
  return done;
}

class Cell<T> implements LocalCell {
  readonly children = new Map<string, LocalCell>();
  readonly watchers = new Map<LocalCell, (failure: Result<void>) => void>();
  private readonly watching = new Map<LocalCell, { message: T | undefined }>();
  private readonly mailbox = new Queue<Delivery<T>>();
  private readonly replay = new Queue<Delivery<T>>();
  private readonly signals = new Queue<Notification>();
  private readonly timers: Timers<T>;
  private readonly context: ActorContext<T>;
  readonly ref: ActorRef<T>;
  readonly done: Promise<void>;
  private complete!: () => void;
  outcome: Result<void> | undefined;
  private failure: Result<void> = { ok: true, value: undefined };
  private receiver: Receiver<T> | undefined;
  private supervisors: Supervisor<T>[] = [];
  private controller = new AbortController();
  private receiveTimeout: { ms: number; message: T } | undefined;
  private initial: Behavior<T>;
  private backoff: Cancellable | undefined;
  private state: ActorInfo["state"] = "starting";
  private busy = false;
  private draining = false;
  private afterStop: (() => MaybePromise<void>) | undefined;
  private processed = 0;
  private dropped = 0;
  private failures = 0;
  private restarts = 0;

  constructor(
    readonly runtime: Runtime,
    readonly parent: LocalCell | undefined,
    private name: string,
    behavior: Behavior<T>,
    private options: Required<SpawnOptions>,
  ) {
    check(
      behavior && behavior.kind !== "same" && behavior.kind !== "unhandled",
      "Invalid initial behavior",
    );
    this.initial = behavior;
    const { system } = runtime;
    const path = (parent?.ref.path ?? "pekko://" + system.name) + "/" + name;
    this.done = new Promise<void>((resolve) => {
      this.complete = resolve;
    });
    this.ref = refOf<T>(path, (value) => this.enqueue({ value }, true));
    cells.set(this.ref, this);
    lifecycle.set(this.ref, {
      scheduler: system.scheduler,
      done: this.done,
      stopped: () => !!this.outcome,
    });
    parent?.children.set(name, this);
    this.timers = new Timers(system.scheduler, (value, valid) =>
      this.enqueue({ value, valid }),
    );
    this.context = this.createContext();
    this.schedule();
  }
  inspect(): ActorInfo {
    return {
      path: this.ref.path,
      uid: this.ref.uid,
      mailboxSize: this.mailbox.size + this.replay.size,
      children: this.children.size,
      state: this.state,
      processed: this.processed,
      dropped: this.dropped,
      failures: this.failures,
      restarts: this.restarts,
    };
  }
  private get stopping() {
    return this.state === "stopping" || this.state === "stopped";
  }
  private createContext(): ActorContext<T> {
    const cell = this;
    const { system } = this.runtime;
    const pipe = <U>(
      source: PromiseLike<U>,
      adapt: (result: Result<U>) => T,
    ) => {
      const signal = this.controller.signal;
      const send = (result: Result<U>) => {
        if (!signal.aborted)
          this.enqueue({
            value: result,
            adapt: () => adapt(result),
            valid: () => !signal.aborted,
          });
      };
      void Promise.resolve(source).then(
        (value) => send({ ok: true, value }),
        (error) => send({ ok: false, error }),
      );
    };
    return {
      self: this.ref,
      system,
      timers: this.timers,
      get signal() {
        return cell.controller.signal;
      },
      get children() {
        return [...cell.children.values()].map((c) => c.ref);
      },
      child: (name) => this.children.get(name)?.ref,
      spawn: this.spawn.bind(this),
      spawnAnonymous: this.spawnAnonymous.bind(this),
      stop: (ref) => {
        const target = local(system, ref);
        check(
          target.parent === this,
          "Only a direct child can be stopped by its parent",
        );
        target.stop();
      },
      watch: (ref) => this.watch(local(system, ref)),
      watchWith: (ref, message) => {
        check(message != null, "A watch message must be defined");
        this.watch(local(system, ref), message);
      },
      unwatch: (ref) => this.unwatch(local(system, ref)),
      setReceiveTimeout: (ms, message) => {
        this.receiveTimeout = { ms: duration(ms, "timeoutMs", 1), message };
        this.resetTimeout();
      },
      cancelReceiveTimeout: () => {
        this.receiveTimeout = undefined;
        this.timers.cancel(timeoutKey);
      },
      scheduleOnce: <U>(delay: number, target: RecipientRef<U>, message: U) =>
        system.scheduler.scheduleOnce(delay, () => {
          try {
            target.tell(message);
          } catch (cause) {
            this.report(cause, "delivery");
          }
        }),
      messageAdapter: <U>(adapt: (value: U) => T) => {
        const signal = this.controller.signal;
        const adapter = refOf<U>(
          this.ref.path + "/" + this.runtime.anonymous(),
          (value) =>
            this.enqueue(
              {
                value,
                adapt: () => adapt(value),
                valid: () => !signal.aborted,
              },
              true,
            ),
        );
        lifecycle.set(adapter, {
          scheduler: system.scheduler,
          done: untilAborted(signal),
          stopped: () => signal.aborted,
        });
        return adapter;
      },
      pipeToSelf: pipe,
      ask: <U, R>(
        target: RecipientRef<U>,
        create: (replyTo: ActorRef<R>) => U,
        adapt: (result: Result<R>) => T,
        timeout: AskTimeout,
      ) => {
        const opts =
          typeof timeout === "number" ? { timeoutMs: timeout } : timeout;
        const signal = this.controller.signal;
        pipe(
          ask<U, R>(target, create, {
            scheduler: system.scheduler,
            ...opts,
            signal: opts.signal
              ? AbortSignal.any([signal, opts.signal])
              : signal,
          }),
          adapt,
        );
      },
    };
  }
  private resetTimeout() {
    if (this.receiveTimeout && !this.stopping) {
      this.timers.startSingleTimer(
        timeoutKey,
        this.receiveTimeout.message,
        this.receiveTimeout.ms,
      );
    }
  }
  spawn<U>(behavior: Behavior<U>, name: string, options?: SpawnOptions) {
    check(
      typeof name === "string" &&
        /^[a-zA-Z0-9_~!&'()*+,=:@.-][a-zA-Z0-9_~!&'()*+,=:@.$-]*$/.test(name) &&
        name !== "." &&
        name !== "..",
      "Invalid actor name",
    );
    return this.addChild(behavior, name, options);
  }
  spawnAnonymous<U>(
    behavior: Behavior<U>,
    options?: SpawnOptions,
  ): ActorRef<U> {
    return this.addChild(behavior, this.runtime.anonymous(), options);
  }
  private addChild<U>(
    behavior: Behavior<U>,
    name: string,
    options: SpawnOptions = {},
  ) {
    if (this.stopping)
      throw new PekkoError("ACTOR_STOPPED", "Parent is stopping");
    if (this.children.has(name))
      throw new PekkoError("NAME_TAKEN", "Actor name in use: " + name);
    return new Cell(
      this.runtime,
      this,
      name,
      behavior,
      settings(options, this.runtime.defaults),
    ).ref;
  }
  private watch(target: LocalCell, message?: T) {
    if (target === this) return;
    const existing = this.watching.get(target);
    if (existing) {
      check(
        existing.message === message,
        "Unwatch before changing a watch notification",
      );
      return;
    }
    const token = { message };
    this.watching.set(target, token);
    const notify = (result: Result<void>) => {
      const valid = () => {
        if (this.watching.get(target) !== token) return false;
        this.watching.delete(target);
        return true;
      };
      if (message !== undefined) this.enqueue({ value: message, valid });
      else {
        const signal: Signal =
          !result.ok && target.parent === this
            ? { type: "ChildFailed", ref: target.ref, cause: result.error }
            : { type: "Terminated", ref: target.ref };
        this.signals.push({ signal, valid });
        this.schedule();
      }
    };
    if (target.outcome) notify(target.outcome);
    else target.watchers.set(this, notify);
  }
  private unwatch(target: LocalCell) {
    this.watching.delete(target);
    target.watchers.delete(this);
  }
  stop() {
    if (this.stopping) return;
    this.state = "stopping";
    this.backoff?.cancel();
    this.backoff = undefined;
    this.controller.abort();
    this.timers.cancelAll();
    this.schedule();
  }
  drainAndStop() {
    this.draining = true;
    if (
      this.backoff &&
      !this.mailbox.size &&
      !this.replay.size &&
      !this.signals.size
    )
      this.stop();
    else this.schedule();
  }
  private drop(message: unknown, reason: "overflow" | "stopped") {
    this.dropped++;
    this.runtime.system.events.publish({
      type: "DeadLetter",
      ref: this.ref,
      message,
      reason,
    });
  }
  private discard(item: Delivery<T>, reason: "overflow" | "stopped") {
    // Release timer and watch tokens even when capacity is exhausted.
    if (!item.valid || item.valid()) this.drop(item.value, reason);
  }
  private enqueue(item: Delivery<T>, fromCaller = false) {
    if (this.stopping || this.draining) {
      this.discard(item, "stopped");
      return;
    }
    if (this.mailbox.size >= this.options.mailboxCapacity) {
      if (this.options.overflow === "drop-oldest")
        this.discard(this.mailbox.take(), "overflow");
      else {
        this.discard(item, "overflow");
        if (fromCaller && this.options.overflow === "reject")
          throw new PekkoError(
            "MAILBOX_FULL",
            "Mailbox full at " + this.ref.path,
          );
        return;
      }
    }
    this.mailbox.push(item);
    this.schedule();
  }
  private schedule(yieldTurn = false) {
    if (this.busy || this.backoff || this.outcome) return;
    this.runtime.active++;
    this.busy = true;
    const run = () => {
      void this.run();
    };
    this.runtime.dispatch(run, yieldTurn);
  }
  private async run() {
    try {
      for (
        let budget = this.options.throughput;
        budget > 0 && !this.stopping && !this.backoff;
        budget--
      ) {
        try {
          if (!this.receiver) {
            await this.install(this.initial);
            if (!this.stopping) {
              this.state = "running";
              this.runtime.system.events.publish({
                type: this.restarts ? "Restarted" : "Started",
                ref: this.ref,
              });
            }
          } else if (this.signals.size) {
            const { signal, valid } = this.signals.take();
            if (!valid()) continue;
            const next = await this.receiver.signal?.(this.context, signal);
            if (!this.receiver.signal || next?.kind === "unhandled") {
              if (signal.type === "Terminated" || signal.type === "ChildFailed")
                throw new PekkoError(
                  "DEATH_PACT",
                  "Unhandled termination of " + signal.ref.path,
                );
            } else if (next) await this.install(next);
          } else if (this.replay.size || this.mailbox.size) {
            const item = (this.replay.size ? this.replay : this.mailbox).take();
            if (item.valid && !item.valid()) continue;
            const message = item.adapt ? item.adapt() : (item.value as T);
            check(message != null, "An adapted message must be defined");
            this.processed++;
            this.timers.cancel(timeoutKey);
            const next = await this.receiver.receive(this.context, message);
            if (next?.kind === "unhandled")
              this.runtime.system.events.publish({
                type: "UnhandledMessage",
                ref: this.ref,
                message,
              });
            else if (next) await this.install(next);
            this.resetTimeout();
          } else break;
        } catch (cause) {
          await this.fail(cause);
        }
      }
      if (
        this.draining &&
        !this.mailbox.size &&
        !this.replay.size &&
        !this.signals.size
      )
        this.stop();
    } catch (cause) {
      this.failure = { ok: false, error: cause };
      this.stop();
      this.report(cause, "stop");
    } finally {
      if (this.stopping) await this.finish();
      this.busy = false;
      if (
        !this.outcome &&
        (!this.receiver ||
          this.signals.size ||
          this.mailbox.size ||
          this.replay.size ||
          this.draining)
      )
        this.schedule(true);
      this.runtime.release();
    }
  }
  private async install(behavior: Behavior<T>) {
    for (let depth = 0; depth < 1024; depth++) {
      switch (behavior.kind) {
        case "setup":
          behavior = await behavior.init(this.context);
          break;
        case "supervised":
          this.supervisors.push({
            ...behavior,
            attempts: 0,
            since: 0,
            resetAt: Infinity,
          });
          behavior = behavior.behavior;
          break;
        case "unstash":
          this.replay.prepend(behavior.messages.map((value) => ({ value })));
          behavior = behavior.behavior;
          break;
        case "receive":
          this.receiver = behavior;
          return;
        case "stopped":
          this.afterStop = behavior.after;
          this.stop();
          return;
        case "same":
        case "unhandled":
          check(this.receiver, "An initial behavior must handle messages");
          return;
        default:
          throw new PekkoError(
            "INVALID_ARGUMENT",
            "Invalid behavior transition",
          );
      }
    }
    throw new PekkoError(
      "INVALID_ARGUMENT",
      "Behavior setup recursion exceeded",
    );
  }
  private report(
    cause: unknown,
    decision: "resume" | "restart" | "stop" | "cleanup" | "delivery",
  ) {
    this.runtime.system.events.publish({
      type: "Failure",
      ref: this.ref,
      cause,
      decision,
    });
  }
  private async cleanup(signal: Signal) {
    try {
      await this.receiver?.signal?.(this.context, signal);
    } catch (cause) {
      this.report(cause, "cleanup");
    }
  }
  private async stopChildren() {
    const pending: Promise<void>[] = [];
    for (const child of this.children.values()) {
      this.unwatch(child);
      child.stop();
      pending.push(child.done);
    }
    await Promise.all(pending);
  }
  private async fail(cause: unknown) {
    this.failures++;
    const index = this.supervisors.findLastIndex((s) => s.matches(cause));
    const layer = this.supervisors[index],
      strategy = layer?.strategy;
    if (!this.stopping && strategy?.kind === "resume" && this.receiver) {
      this.report(cause, "resume");
      this.resetTimeout();
      return;
    }
    if (!this.stopping && layer && strategy?.kind === "restart") {
      const clock = this.runtime.system.scheduler;
      const now = clock.now();
      if (
        !layer.attempts ||
        now >= layer.resetAt ||
        now - layer.since >= strategy.withinMs
      ) {
        layer.since = now;
        layer.attempts = 0;
      }
      const unsafeSetupLoop =
        !this.receiver &&
        !strategy.minMs &&
        !Number.isFinite(strategy.maxRestarts);
      if (!unsafeSetupLoop && layer.attempts < strategy.maxRestarts) {
        this.report(cause, "restart");
        this.restarts++;
        const delay = Math.min(
          2147483647,
          Math.ceil(
            Math.min(
              strategy.maxMs,
              strategy.minMs * 2 ** Math.min(40, layer.attempts),
            ) *
              (1 + Math.random() * strategy.randomFactor),
          ),
        );
        layer.attempts++;
        this.supervisors.length = index + 1;
        this.initial = layer.behavior;
        this.controller.abort();
        await this.cleanup({ type: "PreRestart", cause });
        this.receiver = undefined;
        this.timers.cancelAll();
        this.receiveTimeout = undefined;
        if (strategy.stopChildren) await this.stopChildren();
        if (this.stopping) return;
        this.controller = new AbortController();
        this.state = "restarting";
        if (delay)
          this.backoff = clock.scheduleOnce(delay, () => {
            this.backoff = undefined;
            layer.resetAt = clock.now() + strategy.resetBackoffAfterMs;
            this.schedule();
          });
        return;
      }
    }
    this.report(cause, "stop");
    this.failure = { ok: false, error: cause };
    this.stop();
  }
  private async finish() {
    await this.stopChildren();
    await this.cleanup({ type: "PostStop" });
    try {
      await this.afterStop?.();
    } catch (cause) {
      this.report(cause, "cleanup");
    }
    this.timers.cancelAll();
    for (const target of this.watching.keys()) this.unwatch(target);
    for (const queue of [this.replay, this.mailbox])
      while (queue.size) this.discard(queue.take(), "stopped");
    this.parent?.children.delete(this.name);
    this.state = "stopped";
    this.outcome = this.failure;
    for (const notify of this.watchers.values()) notify(this.failure);
    this.watchers.clear();
    this.runtime.system.events.publish({ type: "Stopped", ref: this.ref });
    this.complete();
  }
}
