import { check, duration, integer, PekkoError } from "../errors.js";
import type { ActorRef, AskTimeout, RecipientRef, Result } from "./ref.js";
import type { Cancellable, TimerScheduler } from "./scheduler.js";
import type { ActorRuntime, SpawnOptions } from "./system.js";

export type MaybePromise<T> = T | PromiseLike<T>;
export type Signal =
  | { readonly type: "PostStop" }
  | { readonly type: "PreRestart"; readonly cause: unknown }
  | { readonly type: "Terminated"; readonly ref: ActorRef<never> }
  | {
      readonly type: "ChildFailed";
      readonly ref: ActorRef<never>;
      readonly cause: unknown;
    };

export interface ActorContext<T> {
  readonly self: ActorRef<T>;
  readonly system: ActorRuntime;
  readonly timers: TimerScheduler<T>;
  readonly signal: AbortSignal;
  readonly children: readonly ActorRef<never>[];
  child(name: string): ActorRef<never> | undefined;
  spawn<U>(
    behavior: Behavior<U>,
    name: string,
    options?: SpawnOptions,
  ): ActorRef<U>;
  spawnAnonymous<U>(behavior: Behavior<U>, options?: SpawnOptions): ActorRef<U>;
  stop(child: ActorRef<never>): void;
  watch(ref: ActorRef<never>): void;
  watchWith(ref: ActorRef<never>, message: T): void;
  unwatch(ref: ActorRef<never>): void;
  setReceiveTimeout(timeoutMs: number, message: T): void;
  cancelReceiveTimeout(): void;
  scheduleOnce<U>(
    delayMs: number,
    target: RecipientRef<U>,
    message: U,
  ): Cancellable;
  messageAdapter<U>(adapt: (value: U) => T): ActorRef<U>;
  pipeToSelf<U>(source: PromiseLike<U>, adapt: (result: Result<U>) => T): void;
  ask<U, R>(
    target: RecipientRef<U>,
    create: (replyTo: ActorRef<R>) => U,
    adapt: (result: Result<R>) => T,
    timeout: AskTimeout,
  ): void;
}

export type Transition<T> = MaybePromise<Behavior<T> | void>;
export type Handler<T> = (
  context: ActorContext<T>,
  message: T,
) => Transition<T>;
export type SignalHandler<T> = (
  context: ActorContext<T>,
  signal: Signal,
) => Transition<T>;
export type Receiver<T> = {
  readonly kind: "receive";
  readonly receive: Handler<T>;
  readonly signal: SignalHandler<T> | undefined;
};
export type Behavior<T> =
  | Receiver<T>
  | {
      readonly kind: "setup";
      readonly init: (context: ActorContext<T>) => MaybePromise<Behavior<T>>;
    }
  | {
      readonly kind: "supervised";
      readonly behavior: Behavior<T>;
      readonly strategy: Strategy;
      readonly matches: (cause: unknown) => boolean;
    }
  | {
      readonly kind: "unstash";
      readonly behavior: Behavior<T>;
      readonly messages: readonly T[];
    }
  | {
      readonly kind: "stopped";
      readonly after: (() => MaybePromise<void>) | undefined;
    }
  | { readonly kind: "same" | "unhandled" };

export interface RestartOptions {
  maxRestarts?: number;
  withinMs?: number;
  stopChildren?: boolean;
}
export interface BackoffOptions extends RestartOptions {
  resetBackoffAfterMs?: number;
}
export type Strategy =
  | { readonly kind: "stop" | "resume" }
  | {
      readonly kind: "restart";
      readonly maxRestarts: number;
      readonly withinMs: number;
      readonly stopChildren: boolean;
      readonly minMs: number;
      readonly maxMs: number;
      readonly randomFactor: number;
      readonly resetBackoffAfterMs: number;
    };

function restart(
  options: BackoffOptions,
  minMs = 0,
  maxMs = 0,
  randomFactor = 0,
): Strategy {
  if (options.maxRestarts !== undefined)
    integer(options.maxRestarts, "maxRestarts", 0);
  if (options.withinMs !== undefined) duration(options.withinMs, "withinMs", 1);
  check(
    randomFactor >= 0 && randomFactor <= 1,
    "randomFactor must be between 0 and 1",
  );
  return {
    kind: "restart",
    maxRestarts: options.maxRestarts ?? Infinity,
    withinMs: options.withinMs ?? Infinity,
    stopChildren: options.stopChildren ?? true,
    minMs,
    maxMs,
    randomFactor,
    resetBackoffAfterMs:
      options.resetBackoffAfterMs === undefined
        ? (minMs + maxMs) / 2
        : duration(options.resetBackoffAfterMs, "resetBackoffAfterMs", 1),
  };
}

export const SupervisorStrategy = {
  stop(): Strategy {
    return { kind: "stop" };
  },
  resume(): Strategy {
    return { kind: "resume" };
  },
  restart(options: RestartOptions = {}): Strategy {
    return restart(options);
  },
  restartWithBackoff(
    minMs: number,
    maxMs: number,
    randomFactor = 0,
    options: BackoffOptions = {},
  ): Strategy {
    duration(minMs, "minMs", 1);
    duration(maxMs, "maxMs", minMs);
    return restart(options, minMs, maxMs, randomFactor);
  },
};

export class StashBuffer<T> implements Iterable<T> {
  private items: T[] = [];
  constructor(readonly capacity: number) {
    integer(capacity, "capacity");
  }
  get size() {
    return this.items.length;
  }
  get isEmpty() {
    return this.size === 0;
  }
  get isFull() {
    return this.size === this.capacity;
  }
  get head() {
    return this.items[0];
  }
  [Symbol.iterator]() {
    return this.items.values();
  }
  stash(message: T): this {
    if (this.isFull)
      throw new PekkoError(
        "STASH_OVERFLOW",
        "Stash capacity " + this.capacity + " reached",
      );
    check(message != null, "Stashed messages must be defined");
    this.items.push(message);
    return this;
  }
  clear() {
    this.items = [];
  }
  unstashAll(behavior: Behavior<T>): Behavior<T> {
    return this.unstash(behavior, this.size);
  }
  unstash(
    behavior: Behavior<T>,
    count: number,
    wrap?: (m: T) => T,
  ): Behavior<T> {
    integer(count, "count", 0);
    const messages = this.items.splice(0, count);
    return {
      kind: "unstash",
      behavior,
      messages: wrap ? messages.map(wrap) : messages,
    };
  }
}

const same = { kind: "same" } as const;
const unhandled = { kind: "unhandled" } as const;
export const Behaviors = {
  receive<T>(receive: Handler<T>, signal?: SignalHandler<T>): Behavior<T> {
    return { kind: "receive", receive, signal };
  },
  receiveMessage<T>(receive: (message: T) => Transition<T>): Behavior<T> {
    return Behaviors.receive<T>((_, message) => receive(message));
  },
  receiveSignal<T>(signal: SignalHandler<T>): Behavior<T> {
    return Behaviors.receive<T>(() => unhandled, signal);
  },
  setup<T>(
    init: (context: ActorContext<T>) => MaybePromise<Behavior<T>>,
  ): Behavior<T> {
    return { kind: "setup", init };
  },
  withTimers<T>(
    factory: (timers: TimerScheduler<T>) => Behavior<T>,
  ): Behavior<T> {
    return Behaviors.setup<T>((ctx) => factory(ctx.timers));
  },
  withStash<T>(
    capacity: number,
    factory: (stash: StashBuffer<T>) => Behavior<T>,
  ): Behavior<T> {
    return Behaviors.setup<T>(() => factory(new StashBuffer<T>(capacity)));
  },
  supervise<T>(
    behavior: Behavior<T>,
    strategy: Strategy,
    matches: (cause: unknown) => boolean = () => true,
  ): Behavior<T> {
    return { kind: "supervised", behavior, strategy, matches };
  },
  same<T>(): Behavior<T> {
    return same;
  },
  unhandled<T>(): Behavior<T> {
    return unhandled;
  },
  stopped<T>(after?: () => MaybePromise<void>): Behavior<T> {
    return { kind: "stopped", after };
  },
  empty<T>(): Behavior<T> {
    return Behaviors.receive<T>(() => unhandled);
  },
  ignore<T>(): Behavior<T> {
    return Behaviors.receive<T>(() => same);
  },
};
