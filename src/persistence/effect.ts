import type { ActorRef, MaybePromise } from "../actor/index.js";

type Callback<S> = (state: S) => MaybePromise<void>;
type Action = "apply" | "stash" | "unhandled";
export class Effect<E, S> {
  constructor(
    readonly events: readonly E[] = [],
    readonly action: Action = "apply",
    readonly callbacks: readonly Callback<S>[] = [],
    readonly stop = false,
    readonly unstash = false,
  ) {}
  thenRun(effect: Callback<S>): Effect<E, S> {
    return new Effect(
      this.events,
      this.action,
      [...this.callbacks, effect],
      this.stop,
      this.unstash,
    );
  }
  thenReply<R>(to: ActorRef<R>, reply: (state: S) => R): Effect<E, S> {
    return this.thenRun((state) => to.tell(reply(state)));
  }
  thenStop(): Effect<E, S> {
    return new Effect(
      this.events,
      this.action,
      this.callbacks,
      true,
      this.unstash,
    );
  }
  thenUnstashAll(): Effect<E, S> {
    return new Effect(
      this.events,
      this.action,
      this.callbacks,
      this.stop,
      true,
    );
  }
  static persist<E, S>(event: E) {
    return new Effect<E, S>([event]);
  }
  static persistAll<E, S>(events: readonly E[]) {
    return new Effect<E, S>(events);
  }
  static none<E, S>() {
    return new Effect<E, S>();
  }
  static stop<E, S>() {
    return Effect.none<E, S>().thenStop();
  }
  static stash<E, S>() {
    return new Effect<E, S>([], "stash");
  }
  static unhandled<E, S>() {
    return new Effect<E, S>([], "unhandled");
  }
  static reply<E, S, R>(to: ActorRef<R>, reply: R) {
    return Effect.none<E, S>().thenReply(to, () => reply);
  }
}

export class Effects<E, S> {
  persist(event: E) {
    return Effect.persist<E, S>(event);
  }
  persistAll(events: readonly E[]) {
    return Effect.persistAll<E, S>(events);
  }
  none() {
    return Effect.none<E, S>();
  }
  stop() {
    return Effect.stop<E, S>();
  }
  stash() {
    return Effect.stash<E, S>();
  }
  unhandled() {
    return Effect.unhandled<E, S>();
  }
  unstashAll() {
    return this.none().thenUnstashAll();
  }
  reply<R>(to: ActorRef<R>, message: R) {
    return Effect.reply<E, S, R>(to, message);
  }
}

export type Change<S> = { kind: "write"; state: S } | { kind: "delete" };
export class DurableEffects<S> {
  persist(state: S) {
    return Effect.persist<Change<S>, S>({ kind: "write", state });
  }
  delete() {
    return Effect.persist<Change<S>, S>({ kind: "delete" });
  }
  none() {
    return Effect.none<Change<S>, S>();
  }
  stop() {
    return Effect.stop<Change<S>, S>();
  }
  stash() {
    return Effect.stash<Change<S>, S>();
  }
  unhandled() {
    return Effect.unhandled<Change<S>, S>();
  }
  reply<R>(to: ActorRef<R>, message: R) {
    return Effect.reply<Change<S>, S, R>(to, message);
  }
}
