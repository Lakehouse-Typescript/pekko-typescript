import {
  Behaviors,
  StashBuffer,
  type ActorContext,
  type Behavior,
  type MaybePromise,
  type Signal,
} from "../actor/index.js";
import { check, integer, nonempty, PekkoError } from "../errors.js";
import { Effects, DurableEffects, type Change, type Effect } from "./effect.js";
import type {
  Journal,
  DurableStateStore,
  Entry,
  Retention,
} from "./journal.js";

export const PersistenceId = {
  of(typeName: string, entityId: string) {
    nonempty(typeName, "typeName");
    nonempty(entityId, "entityId");
    check(
      !typeName.includes("|") && !entityId.includes("|"),
      "Choose a type name and entity ID without the | separator",
    );
    return typeName + "|" + entityId;
  },
};

export type PersistenceSignal =
  | Signal
  | { type: "RecoveryCompleted" | "SnapshotCompleted"; sequenceNr: number }
  | {
      type: "RecoveryFailed" | "SnapshotFailed" | "PersistFailed";
      sequenceNr: number;
      cause: unknown;
    };
interface Common<C, S> {
  persistenceId: string;
  emptyState: () => S;
  stashCapacity?: number;
  onSignal?: (
    state: S,
    signal: PersistenceSignal,
    ctx: ActorContext<C>,
  ) => MaybePromise<void>;
}
export interface EventSourcedOptions<C, E, S> extends Common<C, S> {
  journal: Journal<E, S>;
  commandHandler: (
    state: S,
    command: C,
    effects: Effects<E, S>,
    context: ActorContext<C>,
    sequenceNr: number,
  ) => MaybePromise<Effect<E, S>>;
  eventHandler: (state: S, event: E, sequenceNr: number) => S;
  tagsFor?: (event: E, state: S) => readonly string[];
  snapshotEvery?: number;
  snapshotWhen?: (state: S, event: E, sequenceNr: number) => boolean;
  keepSnapshots?: number;
  deleteEventsOnSnapshot?: boolean;
}
export interface DurableStateOptions<C, S> extends Common<C, S> {
  store: DurableStateStore<S>;
  commandHandler: (
    state: S,
    command: C,
    effects: DurableEffects<S>,
    context: ActorContext<C>,
    revision: number,
  ) => MaybePromise<Effect<Change<S>, S>>;
}
interface Version<S> {
  state: S;
  sequenceNr: number;
}
type Saved<S> = Version<S> & { snapshot?: () => MaybePromise<void> };
interface Driver<C, E, S> {
  recover: (empty: S) => Promise<Version<S>>;
  decide: (
    current: Version<S>,
    command: C,
    ctx: ActorContext<C>,
  ) => MaybePromise<Effect<E, S>>;
  persist: (current: Version<S>, events: readonly E[]) => Promise<Saved<S>>;
}
function persistent<C, E, S>(
  options: Common<C, S>,
  driver: Driver<C, E, S>,
): Behavior<C> {
  const id = nonempty(options.persistenceId, "persistenceId");
  return Behaviors.setup<C>(async (ctx) => {
    const stash = new StashBuffer<C>(options.stashCapacity ?? 4096);
    let current: Version<S> = { state: options.emptyState(), sequenceNr: 0 };
    const notify = (signal: PersistenceSignal) =>
      options.onSignal?.(current.state, signal, ctx);
    try {
      current = await driver.recover(current.state);
    } catch (cause) {
      await notify({ type: "RecoveryFailed", sequenceNr: 0, cause });
      throw new PekkoError("RECOVERY_FAILED", "Recovery failed for " + id, {
        cause,
      });
    }
    await notify({ type: "RecoveryCompleted", sequenceNr: current.sequenceNr });
    let failed = false;
    return Behaviors.receive<C>(
      async (_, command) => {
        // After an ambiguous write, only a fresh recovery can establish the next revision.
        if (failed) return Behaviors.stopped();
        const effect = await driver.decide(current, command, ctx);
        if (effect.action === "stash") {
          stash.stash(command);
          return Behaviors.same();
        }
        if (effect.action === "unhandled") return Behaviors.unhandled();
        if (effect.events.length) {
          let saved: Saved<S>;
          try {
            saved = await driver.persist(current, effect.events);
          } catch (cause) {
            failed = true;
            await notify({
              type: "PersistFailed",
              sequenceNr: current.sequenceNr,
              cause,
            });
            throw new PekkoError(
              "PERSIST_FAILED",
              "Persistence failed for " + id,
              { cause },
            );
          }
          current = { state: saved.state, sequenceNr: saved.sequenceNr };
          if (saved.snapshot) {
            let signal: PersistenceSignal;
            try {
              await saved.snapshot();
              signal = {
                type: "SnapshotCompleted",
                sequenceNr: current.sequenceNr,
              };
            } catch (cause) {
              signal = {
                type: "SnapshotFailed",
                sequenceNr: current.sequenceNr,
                cause,
              };
            }
            await notify(signal);
          }
        }
        for (const callback of effect.callbacks) await callback(current.state);
        if (effect.stop) return Behaviors.stopped();
        return effect.unstash
          ? stash.unstashAll(Behaviors.same<C>())
          : Behaviors.same();
      },
      async (_, signal) => {
        if (!options.onSignal) return Behaviors.unhandled();
        await notify(signal);
        return Behaviors.same();
      },
    );
  });
}

export function EventSourcedBehavior<C, E, S>(
  options: EventSourcedOptions<C, E, S>,
): Behavior<C> {
  const { journal, persistenceId: id, snapshotEvery: every } = options;
  if (every !== undefined) integer(every, "snapshotEvery");
  const keep = integer(options.keepSnapshots ?? 2, "keepSnapshots");
  const effects = new Effects<E, S>();
  return persistent<C, E, S>(options, {
    async recover(empty) {
      const recovery = await journal.recover(id);
      let sequenceNr = recovery.snapshot?.sequenceNr ?? 0;
      let state = recovery.snapshot ? recovery.snapshot.state : empty;
      for (const row of recovery.events) {
        check(
          row.persistenceId === id && row.sequenceNr === sequenceNr + 1,
          "Journal replay contains a gap or foreign event",
        );
        state = options.eventHandler(state, row.event, ++sequenceNr);
      }
      check(sequenceNr === recovery.sequenceNr, "Incomplete journal replay");
      return { state, sequenceNr };
    },
    decide: ({ state, sequenceNr }, command, ctx) =>
      options.commandHandler(state, command, effects, ctx, sequenceNr),
    async persist(current, events) {
      let { state, sequenceNr } = current;
      const batch: Entry<E>[] = [];
      let rule: "predicate" | "count" | undefined;
      for (const event of events) {
        state = options.eventHandler(state, event, ++sequenceNr);
        batch.push({ event, tags: options.tagsFor?.(event, state) ?? [] });
        if (!rule) {
          if (every && sequenceNr % every === 0) rule = "count";
          else if (options.snapshotWhen?.(state, event, sequenceNr))
            rule = "predicate";
        }
      }
      await journal.append(id, current.sequenceNr, batch);
      if (!rule) return { state, sequenceNr };
      const retention: Retention =
        rule === "count" && every
          ? {
              deleteThrough: Math.max(0, sequenceNr - every * keep),
              deleteEvents: options.deleteEventsOnSnapshot ?? false,
            }
          : {};
      return {
        state,
        sequenceNr,
        snapshot: () =>
          journal.saveSnapshot(id, { state, sequenceNr }, retention),
      };
    },
  });
}

export function DurableStateBehavior<C, S>(
  options: DurableStateOptions<C, S>,
): Behavior<C> {
  const { store, persistenceId: id } = options;
  const effects = new DurableEffects<S>();
  return persistent<C, Change<S>, S>(options, {
    async recover(empty) {
      const { revision, state } = await store.getState(id);
      return {
        state: state === undefined ? empty : state,
        sequenceNr: revision,
      };
    },
    decide: ({ state, sequenceNr }, command, ctx) =>
      options.commandHandler(state, command, effects, ctx, sequenceNr),
    async persist({ sequenceNr }, changes) {
      check(changes.length === 1, "Expected a single durable state change");
      const change = changes[0]!;
      const state = change.kind === "write" ? change.state : undefined;
      if (change.kind === "write")
        check(state !== undefined, "Use delete() to clear durable state");
      await store.updateState(id, sequenceNr, state);
      return {
        state: state === undefined ? options.emptyState() : state,
        sequenceNr: sequenceNr + 1,
      };
    },
  });
}
