import { createRequire } from "node:module";
import type { DatabaseSync, SQLOutputValue, StatementSync } from "node:sqlite";
import { integer, nonempty, PekkoError } from "../errors.js";
import {
  compare,
  decode,
  encode,
  normalize,
  pruning,
  query,
  range,
  type DurableStateStore,
  type Entry,
  type EventEnvelope,
  type Journal,
  type ReadJournal,
  type Recovery,
  type Retention,
  type Snapshot,
  type StateRecord,
} from "./journal.js";

type Row = Record<string, SQLOutputValue>;
function envelope<E>(row: Row): EventEnvelope<E> {
  return {
    offset: Number(row.offset),
    persistenceId: String(row.id),
    timestamp: Number(row.ts),
    sequenceNr: Number(row.seq),
    tags: JSON.parse(String(row.tags)) as string[],
    event: decode<E>(row.payload as Uint8Array),
  };
}
const schema = `
  PRAGMA busy_timeout=5000;
  PRAGMA foreign_keys=ON;
  PRAGMA journal_mode=WAL;
  PRAGMA synchronous=FULL;
  CREATE TABLE IF NOT EXISTS pekko_events(
    offset INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL, seq INTEGER NOT NULL, ts INTEGER NOT NULL,
    payload BLOB NOT NULL, tags TEXT NOT NULL, UNIQUE(id,seq)
  );
  CREATE TABLE IF NOT EXISTS pekko_tags(
    tag TEXT NOT NULL, event_offset INTEGER NOT NULL REFERENCES pekko_events(offset) ON DELETE CASCADE,
    PRIMARY KEY(tag,event_offset)
  );
  CREATE INDEX IF NOT EXISTS pekko_event_tags ON pekko_tags(event_offset);
  CREATE TABLE IF NOT EXISTS pekko_snapshots(id TEXT NOT NULL, seq INTEGER NOT NULL, payload BLOB NOT NULL, PRIMARY KEY(id,seq));
  CREATE TABLE IF NOT EXISTS pekko_states(id TEXT PRIMARY KEY, rev INTEGER NOT NULL, payload BLOB);
  CREATE TABLE IF NOT EXISTS pekko_offsets(name TEXT PRIMARY KEY, offset INTEGER NOT NULL);
`;

export class SqliteJournal<E = unknown, S = unknown>
  implements Journal<E, S>, ReadJournal<E>, DurableStateStore<S>
{
  private readonly db: DatabaseSync;
  private readonly statements = new Map<string, StatementSync>();
  private closed = false;
  constructor(filename: string) {
    nonempty(filename, "filename");
    const { DatabaseSync } = createRequire(import.meta.url)(
      "node:sqlite",
    ) as typeof import("node:sqlite");
    this.db = new DatabaseSync(filename);
    try {
      this.db.exec(schema);
    } catch (cause) {
      this.close();
      throw cause;
    }
  }
  private stmt(sql: string) {
    if (this.closed) throw new PekkoError("CLOSED", "Journal is closed");
    let statement = this.statements.get(sql);
    if (!statement) {
      statement = this.db.prepare(sql);
      this.statements.set(sql, statement);
    }
    return statement;
  }
  private transaction<T>(body: () => T, write = true): T {
    if (this.closed) throw new PekkoError("CLOSED", "Journal is closed");
    this.db.exec(write ? "BEGIN IMMEDIATE" : "BEGIN");
    try {
      const value = body();
      this.db.exec("COMMIT");
      return value;
    } catch (cause) {
      try {
        this.db.exec("ROLLBACK");
      } catch {
        /* SQLite may have rolled back the transaction. */
      }
      throw cause;
    }
  }
  private last(id: string) {
    return Number(
      this.stmt("SELECT MAX(seq) AS n FROM pekko_events WHERE id=?").get(
        nonempty(id, "persistenceId"),
      )?.n ?? 0,
    );
  }
  append(id: string, expected: number, batch: readonly Entry<E>[]) {
    const rows = normalize(batch).map((e) => ({
      payload: encode(e.event),
      tags: e.tags,
    }));
    this.transaction(() => {
      compare(id, expected, this.last(id));
      const insert = this.stmt(
        "INSERT INTO pekko_events(id,seq,ts,payload,tags) VALUES(?,?,?,?,?)",
      );
      const tag = this.stmt(
        "INSERT INTO pekko_tags(tag,event_offset) VALUES(?,?)",
      );
      const now = Date.now();
      for (const row of rows) {
        const result = insert.run(
          id,
          ++expected,
          now,
          row.payload,
          JSON.stringify(row.tags),
        );
        for (const label of row.tags) tag.run(label, result.lastInsertRowid);
      }
    });
  }
  recover(id: string): Recovery<E, S> {
    return this.transaction(() => {
      const sequenceNr = this.last(id);
      const row = this.stmt(
        "SELECT seq,payload FROM pekko_snapshots WHERE id=? ORDER BY seq DESC LIMIT 1",
      ).get(id);
      const snapshot = row
        ? {
            sequenceNr: Number(row.seq),
            state: decode<S>(row.payload as Uint8Array),
          }
        : undefined;
      const events = this.eventsByPersistenceId(
        id,
        (snapshot?.sequenceNr ?? 0) + 1,
      );
      return { sequenceNr, snapshot, events };
    }, false);
  }
  saveSnapshot(id: string, snapshot: Snapshot<S>, retention: Retention = {}) {
    const end = pruning(snapshot.sequenceNr, retention);
    const payload = encode(snapshot.state);
    this.transaction(() => {
      compare(id, snapshot.sequenceNr, this.last(id));
      this.stmt(
        "INSERT OR REPLACE INTO pekko_snapshots(id,seq,payload) VALUES(?,?,?)",
      ).run(id, snapshot.sequenceNr, payload);
      if (end > 0) {
        this.stmt("DELETE FROM pekko_snapshots WHERE id=? AND seq<=?").run(
          id,
          retention.deleteEvents ? end - 1 : end,
        );
        if (retention.deleteEvents)
          this.stmt("DELETE FROM pekko_events WHERE id=? AND seq<=?").run(
            id,
            end,
          );
      }
    });
  }
  currentPersistenceIds() {
    return this.stmt("SELECT DISTINCT id FROM pekko_events ORDER BY id")
      .all()
      .map((row) => String(row.id));
  }
  eventsByPersistenceId(id: string, from = 1, to = Number.MAX_SAFE_INTEGER) {
    nonempty(id, "persistenceId");
    range(from, to);
    return this.stmt(
      "SELECT * FROM pekko_events WHERE id=? AND seq BETWEEN ? AND ? ORDER BY seq",
    )
      .all(id, from, to)
      .map(envelope<E>);
  }
  eventsByTag(tag: string, after = 0, limit = Number.MAX_SAFE_INTEGER) {
    query(tag, after, limit);
    return this.stmt(
      "SELECT e.* FROM pekko_tags t JOIN pekko_events e ON e.offset=t.event_offset WHERE tag=? AND event_offset>? ORDER BY event_offset LIMIT ?",
    )
      .all(tag, after, limit)
      .map(envelope<E>);
  }
  getState(id: string): StateRecord<S> {
    const row = this.stmt(
      "SELECT rev,payload FROM pekko_states WHERE id=?",
    ).get(nonempty(id, "persistenceId"));
    return {
      revision: Number(row?.rev ?? 0),
      state:
        row?.payload == null ? undefined : decode<S>(row.payload as Uint8Array),
    };
  }
  updateState(id: string, expected: number, state: S | undefined) {
    const payload = state === undefined ? null : encode(state);
    this.transaction(() => {
      const rev = Number(
        this.stmt("SELECT rev FROM pekko_states WHERE id=?").get(id)?.rev ?? 0,
      );
      compare(id, expected, rev);
      this.stmt(
        "INSERT OR REPLACE INTO pekko_states(id,rev,payload) VALUES(?,?,?)",
      ).run(id, expected + 1, payload);
    });
  }
  loadOffset(name: string) {
    return Number(
      this.stmt("SELECT offset FROM pekko_offsets WHERE name=?").get(
        nonempty(name, "name"),
      )?.offset ?? 0,
    );
  }
  saveOffset(name: string, expected: number, next: number) {
    this.transaction(() => {
      compare(name, expected, this.loadOffset(name));
      integer(next, "next", expected);
      this.stmt(
        "INSERT OR REPLACE INTO pekko_offsets(name,offset) VALUES(?,?)",
      ).run(name, next);
    });
  }
  close() {
    if (!this.closed) {
      this.closed = true;
      this.statements.clear();
      this.db.close();
    }
  }
  [Symbol.dispose]() {
    this.close();
  }
}
