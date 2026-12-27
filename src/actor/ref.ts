import { randomUUID } from "node:crypto";
import { check, duration, PekkoError } from "../errors.js";
import {
  RealScheduler,
  type Scheduler,
  type Cancellable,
} from "./scheduler.js";

export interface RecipientRef<in T> {
  readonly tell: (message: T) => void;
}
export interface ActorRef<in T> extends RecipientRef<T> {
  readonly path: string;
  readonly uid: string;
}

export type Result<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly error: unknown };
export type StatusReply<T> = Result<T>;
export const StatusReply = {
  success<T>(value: T): StatusReply<T> {
    return { ok: true, value };
  },
  error(error: unknown): StatusReply<never> {
    return { ok: false, error };
  },
};

export type AskOptions = {
  timeoutMs: number;
  signal?: AbortSignal;
  scheduler?: Scheduler;
};
export type AskTimeout = number | AskOptions;
export const lifecycle = new WeakMap<
  ActorRef<never>,
  {
    scheduler: Scheduler;
    done: Promise<void>;
    stopped: () => boolean;
  }
>();

export function refOf<T>(
  path: string,
  send: (message: T) => void,
  uid: string = randomUUID(),
): ActorRef<T> {
  return Object.freeze({
    path,
    uid,
    tell(message: T) {
      check(message != null, "An actor message must be defined");
      send(message);
    },
  });
}

export function whenTerminated(ref: ActorRef<never>): Promise<void> {
  const life = lifecycle.get(ref);
  check(life, "Termination requires a local actor reference");
  return life.done;
}

export function isTerminated(ref: ActorRef<never>): boolean {
  return lifecycle.get(ref)?.stopped() ?? false;
}

export function ask<T, R>(
  target: RecipientRef<T>,
  create: (replyTo: ActorRef<R>) => T,
  timeout: AskTimeout,
): Promise<R> {
  return new Promise<R>((resolve, reject) => {
    const { timeoutMs, signal, scheduler } =
      typeof timeout === "number" ? { timeoutMs: timeout } : timeout;
    duration(timeoutMs, "timeoutMs", 1);
    signal?.throwIfAborted();
    const actor = target as ActorRef<T>;
    const life = lifecycle.get(actor);
    if (life?.stopped())
      throw new PekkoError("ACTOR_STOPPED", "Actor stopped at " + actor.path);
    const clock = scheduler ?? life?.scheduler ?? new RealScheduler();
    let timer: Cancellable | undefined,
      settled = false;
    let finish!: () => void;
    const done = new Promise<void>((resolveDone) => {
      finish = resolveDone;
    });
    function complete(result: Result<R>) {
      if (settled) return;
      settled = true;
      timer?.cancel();
      signal?.removeEventListener("abort", abort);
      finish();
      if (result.ok) resolve(result.value);
      else reject(result.error);
    }
    function abort() {
      complete({ ok: false, error: signal?.reason });
    }
    const reply = refOf<R>("pekko://temp/" + randomUUID(), (value) =>
      complete({ ok: true, value }),
    );
    lifecycle.set(reply, { scheduler: clock, done, stopped: () => settled });
    signal?.addEventListener("abort", abort, { once: true });
    timer = clock.scheduleOnce(timeoutMs, () =>
      complete({
        ok: false,
        error: new PekkoError(
          "ASK_TIMEOUT",
          "Ask to " +
            (actor.path ?? "recipient") +
            " timed out after " +
            timeoutMs +
            " ms",
        ),
      }),
    );
    try {
      const request = create(reply);
      if (!settled) target.tell(request);
    } catch (error) {
      complete({ ok: false, error });
    }
  });
}
export async function askWithStatus<T, R>(
  target: RecipientRef<T>,
  create: (reply: ActorRef<StatusReply<R>>) => T,
  timeout: AskTimeout,
): Promise<R> {
  const reply = await ask<T, StatusReply<R>>(target, create, timeout);
  if (!reply.ok) throw reply.error;
  return reply.value;
}
