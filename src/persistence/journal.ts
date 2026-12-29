import { serialize, deserialize } from "node:v8";
import { check, integer, nonempty, PekkoError } from "../errors.js";
import type { MaybePromise } from "../actor/index.js";

export interface Entry<E> {
  readonly event: E;
  readonly tags?: readonly string[];
}
export interface EventEnvelope<E> extends Entry<E> {
  readonly persistenceId: string;
  readonly sequenceNr: number;
  readonly offset: number;
  readonly timestamp: number;
  readonly tags: readonly string[];
}
export type Snapshot<S> = { readonly sequenceNr: number; readonly state: S };
export interface Recovery<E, S> {
  readonly snapshot: Snapshot<S> | undefined;
  readonly events: readonly EventEnvelope<E>[];
  readonly sequenceNr: number;
}
export interface Retention {
  /** Highest sequence number eligible for pruning after a successful save. */
  deleteThrough?: number;
  deleteEvents?: boolean;
}
export interface Journal<E, S> {
  recover(id: string): MaybePromise<Recovery<E, S>>;
  append(
    id: string,
    expected: number,
    batch: readonly Entry<E>[],
  ): MaybePromise<void>;
  saveSnapshot(
    id: string,
    snapshot: Snapshot<S>,
    retention?: Retention,
  ): MaybePromise<void>;
}
export type StateRecord<S> = {
  readonly revision: number;
  readonly state: S | undefined;
};
export interface DurableStateStore<S> {
  getState(id: string): MaybePromise<StateRecord<S>>;
  updateState(
    id: string,
    expectedRevision: number,
    state: S | undefined,
  ): MaybePromise<void>;
}
export interface ReadJournal<E> {
  currentPersistenceIds(): MaybePromise<string[]>;
  eventsByPersistenceId(
    id: string,
    fromSequenceNr?: number,
    toSequenceNr?: number,
  ): MaybePromise<EventEnvelope<E>[]>;
  eventsByTag(
    tag: string,
    afterOffset?: number,
    limit?: number,
  ): MaybePromise<EventEnvelope<E>[]>;
  loadOffset(name: string): MaybePromise<number>;
  saveOffset(name: string, expected: number, next: number): MaybePromise<void>;
}
export function compare(id: string, expected: number, actual: number) {
  nonempty(id, "id");
  integer(expected, "expected", 0);
  if (expected !== actual)
    throw new PekkoError(
      "CONFLICT",
      "Concurrent write for " +
        id +
        " (expected " +
        expected +
        ", found " +
        actual +
        ")",
    );
}
export function encode(value: unknown): Buffer {
  try {
    return serialize(value);
  } catch (cause) {
    throw new PekkoError("SERIALIZATION", "Value cannot be serialized", {
      cause,
    });
  }
}
export function decode<T>(data: Uint8Array): T {
  return deserialize(data) as T;
}
export function clone<T>(value: T): T {
  return decode<T>(encode(value));
}
export function normalize<E>(batch: readonly Entry<E>[]) {
  check(batch.length > 0, "An append requires at least one event");
  return batch.map(({ event, tags }) => {
    check(event != null, "An event must be defined");
    return {
      event,
      tags: [...new Set((tags ?? []).map((tag) => nonempty(tag, "tag")))],
    };
  });
}
export function pruning(sequenceNr: number, retention: Retention) {
  integer(sequenceNr, "sequenceNr");
  return integer(
    retention.deleteThrough ?? 0,
    "deleteThrough",
    0,
    sequenceNr - 1,
  );
}
export function range(from: number, to: number) {
  integer(from, "fromSequenceNr", 0);
  integer(to, "toSequenceNr", 0);
}
export function query(tag: string, after: number, limit: number) {
  nonempty(tag, "tag");
  integer(after, "afterOffset", 0);
  integer(limit, "limit");
}

export class MemoryJournal<E = unknown, S = unknown>
  implements Journal<E, S>, ReadJournal<E>, DurableStateStore<S>
{
  private readonly rows = new Map<string, EventEnvelope<E>[]>();
  private readonly snapshots = new Map<string, Snapshot<S>[]>();
  private readonly states = new Map<string, StateRecord<S>>();
  private readonly checkpoints = new Map<string, number>();
  private offset = 0;
  private last(id: string) {
    return (
      this.rows.get(nonempty(id, "persistenceId"))?.at(-1)?.sequenceNr ?? 0
    );
  }
  recover(id: string): Recovery<E, S> {
    const snapshot = this.snapshots.get(id)?.at(-1);
    return {
      snapshot: clone(snapshot),
      sequenceNr: this.last(id),
      events: this.eventsByPersistenceId(id, (snapshot?.sequenceNr ?? 0) + 1),
    };
  }
  append(id: string, expected: number, batch: readonly Entry<E>[]) {
    compare(id, expected, this.last(id));
    const values = clone(normalize(batch));
    const rows = this.rows.get(id) ?? [];
    const timestamp = Date.now();
    for (const entry of values) {
      rows.push({
        ...entry,
        persistenceId: id,
        timestamp,
        sequenceNr: ++expected,
        offset: ++this.offset,
      });
    }
    this.rows.set(id, rows);
  }
  saveSnapshot(id: string, snapshot: Snapshot<S>, retention: Retention = {}) {
    compare(id, snapshot.sequenceNr, this.last(id));
    const end = pruning(snapshot.sequenceNr, retention);
    const snapshots = this.snapshots.get(id) ?? [];
    const copy = clone(snapshot);
    if (snapshots.at(-1)?.sequenceNr === copy.sequenceNr) snapshots.pop();
    snapshots.push(copy);
    this.snapshots.set(
      id,
      snapshots.filter(
        (s) => s.sequenceNr > (retention.deleteEvents ? end - 1 : end),
      ),
    );
    if (retention.deleteEvents && end)
      this.rows.set(
        id,
        this.rows.get(id)!.filter((e) => e.sequenceNr > end),
      );
  }
  currentPersistenceIds() {
    return [...this.rows.keys()].sort();
  }
  eventsByPersistenceId(id: string, from = 1, to = Number.MAX_SAFE_INTEGER) {
    nonempty(id, "persistenceId");
    range(from, to);
    const rows = this.rows.get(id);
    if (!rows?.length) return [];
    // Retention removes a prefix, leaving consecutive sequence numbers.
    const first = rows[0]!.sequenceNr;
    if (to < first || from > to) return [];
    return clone(rows.slice(Math.max(0, from - first), to - first + 1));
  }
  eventsByTag(tag: string, after = 0, limit = Number.MAX_SAFE_INTEGER) {
    query(tag, after, limit);
    const matches: EventEnvelope<E>[] = [];
    const byOffset = (a: EventEnvelope<E>, b: EventEnvelope<E>) =>
      a.offset - b.offset;
    let cutoff = Infinity;
    for (const rows of this.rows.values()) {
      // Each persistence ID is already in global offset order.
      let lo = 0,
        hi = rows.length;
      while (lo < hi) {
        const mid = lo + Math.floor((hi - lo) / 2);
        if (rows[mid]!.offset <= after) lo = mid + 1;
        else hi = mid;
      }
      for (let i = lo, found = 0; i < rows.length && found < limit; i++) {
        const e = rows[i]!;
        if (e.offset >= cutoff) break;
        if (e.tags.includes(tag)) {
          matches.push(e);
          found++;
        }
      }
      if (matches.length >= 2 * limit) {
        matches.sort(byOffset);
        matches.length = limit;
        cutoff = matches[limit - 1]!.offset;
      }
    }
    return clone(matches.sort(byOffset).slice(0, limit));
  }
  getState(id: string): StateRecord<S> {
    return clone(
      this.states.get(nonempty(id, "persistenceId")) ?? {
        state: undefined,
        revision: 0,
      },
    );
  }
  updateState(id: string, expected: number, state: S | undefined) {
    compare(id, expected, this.states.get(id)?.revision ?? 0);
    this.states.set(id, { revision: expected + 1, state: clone(state) });
  }
  loadOffset(name: string) {
    return this.checkpoints.get(nonempty(name, "name")) ?? 0;
  }
  saveOffset(name: string, expected: number, next: number) {
    compare(name, expected, this.loadOffset(name));
    integer(next, "next", expected);
    this.checkpoints.set(name, next);
  }
}

async function projectionPage<E>(
  journal: ReadJournal<E>,
  name: string,
  tag: string,
  limit: number,
) {
  const offset = await journal.loadOffset(nonempty(name, "name"));
  query(tag, offset, limit);
  const events = await journal.eventsByTag(tag, offset, limit);
  // Check the entire page before handing external effects to a consumer.
  check(
    Array.isArray(events) && events.length <= limit,
    "Tag projection requires a bounded event page",
  );
  let lastOffset = offset;
  for (const event of events) {
    check(
      Number.isSafeInteger(event?.offset) && event.offset > lastOffset,
      "Tag projection requires increasing offsets",
    );
    check(
      Array.isArray(event.tags) && event.tags.includes(tag),
      "Tag projection received a foreign event",
    );
    lastOffset = event.offset;
  }
  return { offset, events, lastOffset };
}

export async function projectByTag<E>(
  journal: ReadJournal<E>,
  name: string,
  tag: string,
  handler: (event: EventEnvelope<E>) => MaybePromise<void>,
  limit = 100,
) {
  const { offset: start, events } = await projectionPage(
    journal,
    name,
    tag,
    limit,
  );
  let offset = start;
  for (const envelope of events) {
    const next = envelope.offset;
    await handler(envelope);
    await journal.saveOffset(name, offset, next);
    offset = next;
  }
  return { processed: events.length, offset };
}

/** Deliver one nonempty page and checkpoint it once the sink acknowledges it. */
export async function projectBatchByTag<E>(
  journal: ReadJournal<E>,
  name: string,
  tag: string,
  handler: (events: readonly EventEnvelope<E>[]) => MaybePromise<void>,
  limit = 100,
) {
  const { offset, events, lastOffset } = await projectionPage(
    journal,
    name,
    tag,
    limit,
  );
  const processed = events.length;
  if (processed) {
    await handler(events);
    await journal.saveOffset(name, offset, lastOffset);
  }
  return { processed, offset: lastOffset };
}
