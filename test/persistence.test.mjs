import { test } from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  ActorSystem,
  Behaviors,
  SupervisorStrategy,
  ask,
  whenTerminated,
} from "pekko-typescript";
import {
  MemoryJournal,
  SqliteJournal,
  projectBatchByTag,
  projectByTag,
  EventSourcedBehavior,
  DurableStateBehavior,
  PersistenceId,
} from "pekko-typescript/persistence";

function file(t) {
  const dir = mkdtempSync(join(tmpdir(), "pekko-test-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  return join(dir, "state.sqlite");
}
function setup(t, sqlite) {
  const journal = sqlite ? new SqliteJournal(file(t)) : new MemoryJournal();
  const system = new ActorSystem("test");
  t.after(async () => {
    await system.terminate();
    journal.close?.();
  });
  return { journal, system };
}
function wallet(journal, extra = {}) {
  return EventSourcedBehavior({
    persistenceId: "wallet",
    journal,
    emptyState: () => 0,
    eventHandler: (state, event) => state + event,
    commandHandler: (state, { batch, to }, effect) => {
      if (!batch) return effect.reply(to, state);
      return effect.persistAll(batch).thenReply(to, (s) => s);
    },
    tagsFor: () => ["credit", "credit"],
    ...extra,
  });
}
const send = (ref, ...batch) =>
  ask(ref, (to) => ({ batch: batch.length ? batch : undefined, to }), 1500);

for (const sqlite of [false, true]) {
  const kind = sqlite ? "SQLite" : "memory";
  test(
    kind + " snapshots the end of a batch and recovers only the tail",
    async (t) => {
      const { journal, system } = setup(t, sqlite),
        checked = [],
        signals = [],
        replay = [];
      const a = system.spawn(
        wallet(journal, {
          snapshotWhen: (s, e, n) => {
            checked.push([s, e, n]);
            return s === 5;
          },
          onSignal: (s, event) => {
            signals.push([event.type, s]);
          },
        }),
        "a",
      );
      assert.equal(await send(a, 2, 3, 4), 9);
      assert.deepEqual(checked, [
        [2, 2, 1],
        [5, 3, 2],
      ]);
      assert.deepEqual(journal.recover("wallet").snapshot, {
        state: 9,
        sequenceNr: 3,
      });
      assert.equal(await send(a, -2), 7);
      await system.stop(a);
      assert.deepEqual(signals, [
        ["RecoveryCompleted", 0],
        ["SnapshotCompleted", 9],
        ["PostStop", 7],
      ]);
      const b = system.spawn(
        wallet(journal, {
          eventHandler: (s, e) => {
            replay.push(e);
            return s + e;
          },
        }),
        "a",
      );
      assert.equal(await send(b), 7);
      assert.deepEqual(replay, [-2]);
      assert.deepEqual(
        journal.eventsByPersistenceId("wallet", 2, 3).map((e) => e.event),
        [3, 4],
      );
    },
  );
  test(
    kind +
      " batches are atomic, snapshots and events are isolated and stale writes fail",
    (t) => {
      const { journal } = setup(t, sqlite);
      const input = { n: 3n, at: new Date(100) };
      journal.append("a", 0, [{ event: input, tags: ["t"] }]);
      input.n = 5;
      assert.throws(() => journal.append("a", 0, [{ event: "old" }]), {
        code: "CONFLICT",
      });
      assert.throws(
        () => journal.append("a", 1, [{ event: 2 }, { event: () => 0 }]),
        { code: "SERIALIZATION" },
      );
      const first = journal.recover("a");
      assert.equal(first.sequenceNr, 1);
      assert.equal(first.events[0].event.n, 3n);
      first.events[0].event.n = 11;
      assert.equal(journal.eventsByTag("t")[0].event.n, 3n);
      journal.saveSnapshot("a", { sequenceNr: 1, state: input });
      input.n = 10;
      assert.equal(journal.recover("a").snapshot.state.n, 5);
      journal.append("a", 1, [{ event: 10 }]);
      assert.throws(
        () => journal.saveSnapshot("a", { sequenceNr: 1, state: 0 }),
        { code: "CONFLICT" },
      );
    },
  );
  test(
    kind + " rejects missing entries and tags without advancing the journal",
    (t) => {
      const { journal } = setup(t, sqlite);
      const entry = { event: 1, tags: ["paid"] };
      journal.append("a", 0, [entry]);
      const batch = [entry, entry, entry];
      delete batch[1];
      const tags = ["paid", "other"];
      delete tags[1];
      for (const invalid of [
        batch,
        [entry, undefined],
        [entry, null],
        [entry, { event: 2, tags }],
        [entry, { event: 2, tags: "paid" }],
      ]) {
        assert.throws(() => journal.append("a", 1, invalid), {
          code: "INVALID_ARGUMENT",
        });
      }
      assert.equal(journal.recover("a").sequenceNr, 1);
      journal.append("b", 0, [entry]);
      assert.deepEqual(
        journal
          .eventsByTag("paid")
          .map((row) => [row.persistenceId, row.offset]),
        [
          ["a", 1],
          ["b", 2],
        ],
      );
    },
  );
  test(kind + " pages shared tags across repeated pruning and reuse", (t) => {
    const { journal } = setup(t, sqlite);
    const entry = (event, ...tags) => ({ event, tags });
    journal.append("a", 0, [entry(1, "x", "y", "x")]);
    journal.append("b", 0, [entry(2, "x")]);
    journal.append("a", 1, [entry(3, "x", "y"), entry(4, "x"), entry(5)]);
    journal.append("b", 1, [entry(6, "x"), entry(7, "x")]);
    const page = (tag, after, limit) =>
      journal.eventsByTag(tag, after, limit).map((row) => row.offset);
    const prune = (deleteThrough) =>
      journal.saveSnapshot(
        "a",
        { sequenceNr: 4, state: 5 },
        { deleteEvents: true, deleteThrough },
      );
    prune(2);
    assert.deepEqual(page("x", 0, 2), [2, 4]);
    assert.deepEqual(page("x", 2, 2), [4, 6]);
    assert.deepEqual(page("x", 3, 2), [4, 6]);
    assert.deepEqual(page("y"), []);
    prune(3);
    prune(3);
    journal.append("a", 4, [entry(8, "x", "y")]);
    assert.deepEqual(page("x"), [2, 6, 7, 8]);
    assert.deepEqual(page("x", 4, 2), [6, 7]);
    assert.deepEqual(page("y"), [8]);
    assert.deepEqual(page("y", 8), []);
    assert.deepEqual(page("x", 8), []);
  });
  test(
    kind +
      " tag projections preserve global order and resume after last successful handler",
    async (t) => {
      const { journal } = setup(t, sqlite),
        rows = [];
      const entry = (n) => ({ event: n, tags: ["x", "x"] });
      journal.append("b", 0, [entry(1), { event: 20 }]);
      journal.append("a", 0, [entry(2), entry(3)]);
      assert.deepEqual(journal.currentPersistenceIds(), ["a", "b"]);
      await assert.rejects(
        projectByTag(journal, "total", "x", (e) => {
          if (e.event === 2) throw Error("consumer stopped");
          rows.push(e.event);
        }),
        /consumer stopped/,
      );
      assert.equal(journal.loadOffset("total"), 1);
      const result = await projectByTag(journal, "total", "x", (e) => {
        rows.push(e.event);
      });
      assert.deepEqual(rows, [1, 2, 3]);
      assert.deepEqual(result, { processed: 2, offset: 4 });
      assert.throws(() => journal.saveOffset("total", 1, 4), {
        code: "CONFLICT",
      });
    },
  );
  test(
    kind +
      " delivers ordered tag pages and checkpoints only acknowledged batches",
    async (t) => {
      const { journal } = setup(t, sqlite);
      const payment = (id) => ({
        event: { id, cents: 10300n },
        tags: ["settled", "settled"],
      });
      journal.append("loan|1", 0, [payment(9007199254740993n), { event: 7 }]);
      journal.append("loan|2", 0, [payment(9007199254740994n)]);
      journal.append("loan|1", 2, [payment(9007199254740995n)]);
      const saves = [];
      const save = journal.saveOffset.bind(journal);
      journal.saveOffset = async (...args) => {
        saves.push(args);
        save(...args);
      };
      const project = (handler) =>
        projectBatchByTag(journal, "export", "settled", handler, 2);
      const rows = new Map();
      const write = (batch) => {
        for (const entry of batch) rows.set(entry.event.id, entry.event.cents);
      };
      await assert.rejects(
        project(async (batch) => {
          assert.deepEqual(
            batch.map((e) => e.offset),
            [1, 3],
          );
          write(batch);
          throw Error("commit acknowledgement lost");
        }),
        /acknowledgement lost/,
      );
      assert.deepEqual(saves, []);
      const blocked = Promise.withResolvers();
      const entered = Promise.withResolvers();
      const pending = project(async (batch) => {
        write(batch);
        entered.resolve();
        await blocked.promise;
      });
      await entered.promise;
      assert.equal(journal.loadOffset("export"), 0);
      blocked.resolve();
      assert.deepEqual(await pending, { processed: 2, offset: 3 });
      assert.deepEqual(await project(write), { processed: 1, offset: 4 });
      assert.deepEqual(await project(assert.fail), { processed: 0, offset: 4 });
      assert.deepEqual(saves, [
        ["export", 0, 3],
        ["export", 3, 4],
      ]);
      assert.equal(rows.size, 3);
      assert.equal(
        [...rows.values()].reduce((a, b) => a + b),
        30900n,
      );
    },
  );
  test(
    kind +
      " retention prunes committed history and continues at the last sequence",
    async (t) => {
      const { journal, system } = setup(t, sqlite);
      const a = system.spawn(
        wallet(journal, {
          snapshotEvery: 2,
          keepSnapshots: 1,
          deleteEventsOnSnapshot: true,
        }),
        "account",
      );
      for (let i = 0; i < 6; i++) await send(a, 1);
      await system.stop(a);
      assert.deepEqual(
        journal.eventsByTag("credit").map((e) => e.sequenceNr),
        [5, 6],
      );
      const b = system.spawn(wallet(journal), "account");
      assert.equal(await send(b, 2), 8);
      assert.equal(journal.recover("wallet").sequenceNr, 7);
    },
  );
  test(
    kind + " durable state revisions survive deletion and recreation",
    async (t) => {
      const { journal, system } = setup(t, sqlite);
      const behavior = DurableStateBehavior({
        persistenceId: PersistenceId.of("customer", "1"),
        store: journal,
        emptyState: () => 0,
        commandHandler: (s, { batch, to }, fx) =>
          (batch
            ? batch[0] === 0
              ? fx.delete()
              : fx.persist(s + batch[0])
            : fx.none()
          ).thenReply(to, (n) => n),
      });
      const a = system.spawn(behavior, "a");
      assert.equal(await send(a, 3), 3);
      await system.stop(a);
      const b = system.spawn(behavior, "b");
      assert.equal(await send(b), 3);
      assert.equal(await send(b, 0), 0);
      assert.deepEqual(journal.getState("customer|1"), {
        revision: 2,
        state: undefined,
      });
      assert.throws(() => journal.updateState("customer|1", 0, 1), {
        code: "CONFLICT",
      });
      assert.equal(await send(b, 4), 4);
      assert.equal(journal.getState("customer|1").revision, 3);
    },
  );
}
test("a stale batch cannot replace a checkpoint after SQLite restart", async (t) => {
  const path = file(t);
  const first = new SqliteJournal(path);
  const second = new SqliteJournal(path);
  t.after(() => {
    first.close();
    second.close();
  });
  first.append(
    "a",
    0,
    [1, 2, 3].map((event) => ({ event, tags: ["x"] })),
  );
  await assert.rejects(
    projectBatchByTag(
      first,
      "export",
      "x",
      async () => {
        await projectBatchByTag(second, "export", "x", () => {});
      },
      2,
    ),
    { code: "CONFLICT" },
  );
  first.close();
  second.close();
  const reopened = new SqliteJournal(path);
  t.after(() => reopened.close());
  assert.deepEqual(
    await projectBatchByTag(reopened, "export", "x", assert.fail),
    { processed: 0, offset: 3 },
  );
});
test("tag projections validate custom journal pages before delivering effects", async () => {
  const row = (offset) => ({ offset, tags: ["x"] });
  for (const project of [projectByTag, projectBatchByTag]) {
    for (const events of [
      [null],
      [{ offset: 3 }],
      [{ offset: 3, tags: "xx" }],
      [row(2)],
      [row(3), row(3)],
      [row(4), row(3)],
      [row(3.5)],
      [row(Number.MAX_SAFE_INTEGER + 1)],
      [row(3), { offset: 4, tags: ["other"] }],
      [row(3), row(4), row(5)],
    ]) {
      const remote = {
        loadOffset: async () => 2,
        eventsByTag: async () => events,
        saveOffset: assert.fail,
      };
      await assert.rejects(project(remote, "name", "x", assert.fail, 2), {
        code: "INVALID_ARGUMENT",
      });
    }
  }
});
test("the stored offset reflects the journal page even after a JavaScript sink edits its input", async () => {
  const journal = new MemoryJournal();
  journal.append("a", 0, [{ event: 1, tags: ["x"] }]);
  assert.deepEqual(
    await projectBatchByTag(journal, "batch", "x", (page) => {
      page[0].offset = 99;
      page.length = 0;
    }),
    { processed: 1, offset: 1 },
  );
  await projectByTag(journal, "single", "x", (row) => {
    row.offset = 99;
  });
  for (const name of ["batch", "single"])
    assert.equal(journal.loadOffset(name), 1);
});

test("independent SQLite connections reject concurrent writers before side effects", async (t) => {
  const path = file(t),
    a = new SqliteJournal(path),
    b = new SqliteJournal(path);
  const system = new ActorSystem("test"),
    errors = [];
  t.after(async () => {
    await system.terminate();
    a.close();
    b.close();
  });
  system.events.subscribe((e) => {
    if (e.type === "Failure") errors.push(e.cause);
  });
  const one = system.spawn(wallet(a), "one"),
    two = system.spawn(wallet(b), "two");
  await system.whenIdle();
  assert.equal(await send(one, 8), 8);
  let replied = false;
  two.tell({
    batch: [2],
    to: {
      tell() {
        replied = true;
      },
    },
  });
  await whenTerminated(two);
  assert.equal(replied, false);
  assert.equal(errors[0].cause.code, "CONFLICT");
  assert.equal(b.recover("wallet").sequenceNr, 1);
});
test("process killed after reply recovers last SQLite snapshot and journal tail", async (t) => {
  const path = file(t);
  const result = spawnSync(
    process.execPath,
    [fileURLToPath(new URL("fixtures/crash.mjs", import.meta.url)), path],
    { timeout: 5000 },
  );
  assert.ifError(result.error);
  assert.equal(result.signal, "SIGKILL", String(result.stderr));
  const journal = new SqliteJournal(path),
    system = new ActorSystem("restarted");
  t.after(async () => {
    await system.terminate();
    journal.close();
  });
  assert.deepEqual(journal.recover("wallet").snapshot, {
    sequenceNr: 2,
    state: 5,
  });
  assert.equal(await send(system.spawn(wallet(journal), "a"), 2), 11);
});
test("delayed append serializes commands, and snapshot failure still permits committed replies", async (t) => {
  const { journal, system } = setup(t, false),
    events = [];
  const release = Promise.withResolvers(),
    entered = Promise.withResolvers();
  const original = journal.append.bind(journal);
  journal.append = async (...args) => {
    entered.resolve();
    await release.promise;
    original(...args);
  };
  journal.saveSnapshot = () => {
    throw Error("storage unavailable");
  };
  const a = system.spawn(
    wallet(journal, {
      snapshotEvery: 1,
      onSignal: (_, event) => {
        events.push(event.type);
      },
    }),
    "a",
  );
  const first = send(a, 2),
    second = send(a);
  await entered.promise;
  assert.equal(journal.recover("wallet").sequenceNr, 0);
  release.resolve();
  assert.deepEqual(await Promise.all([first, second]), [2, 2]);
  assert.deepEqual(events, ["RecoveryCompleted", "SnapshotFailed"]);
});
test("a bad event in a batch aborts validation, supervised restart recovers before queued read", async (t) => {
  const { journal, system } = setup(t, false);
  const actor = system.spawn(
    Behaviors.supervise(
      wallet(journal, {
        eventHandler: (s, e) => {
          if (e < 0) throw Error("bad");
          return s + e;
        },
      }),
      SupervisorStrategy.restart(),
    ),
    "a",
  );
  assert.equal(await send(actor, 1), 1);
  actor.tell({
    batch: [3, -1],
    to: {
      tell() {
        throw Error("unexpected reply");
      },
    },
  });
  assert.equal(await send(actor), 1);
  assert.equal(journal.recover("wallet").sequenceNr, 1);
});

test("replay rejects gaps, foreign rows and truncated tails before running commands", async (t) => {
  const { system } = setup(t, false);
  const row = { persistenceId: "wallet", sequenceNr: 1, event: 2 };
  for (const events of [
    [],
    [{ ...row, sequenceNr: 2 }],
    [{ ...row, persistenceId: "other" }],
  ]) {
    const failures = [],
      signals = [];
    const off = system.events.subscribe((e) => {
      if (e.type === "Failure") failures.push(e.cause);
    });
    let ran = false;
    const a = system.spawnAnonymous(
      wallet(
        { recover: () => ({ sequenceNr: 1, events }) },
        {
          commandHandler: (_, __, fx) => {
            ran = true;
            return fx.none();
          },
          onSignal: (_, event) => {
            signals.push(event.type);
          },
        },
      ),
    );
    a.tell("get");
    await whenTerminated(a);
    off();
    assert.equal(ran, false);
    assert.equal(failures[0].code, "RECOVERY_FAILED");
    assert.deepEqual(signals, ["RecoveryFailed"]);
  }
});
for (const store of ["event", "durable"])
  test(
    store +
      " effects stash until committed, release in order and stop after replies",
    async (t) => {
      const { journal, system } = setup(t, false);
      const seen = [],
        unhandled = [];
      system.events.subscribe((e) => {
        if (e.type === "UnhandledMessage") unhandled.push(e.message);
      });
      const commandHandler = (state, msg, fx) => {
        if (msg === "unlock")
          return fx
            .persist(1)
            .thenRun((s) => {
              seen.push("open " + s);
            })
            .thenUnstashAll();
        if (msg === "stop") return fx.stop();
        if (msg === "skip") return fx.unhandled();
        if (state === 0) return fx.stash();
        if (msg === "read")
          return fx.reply(
            {
              tell: (n) => {
                seen.push("read " + n);
              },
            },
            state,
          );
        return fx.none().thenRun(() => {
          seen.push(msg);
        });
      };
      const opts = {
        persistenceId: "gate",
        emptyState: () => 0,
        commandHandler,
      };
      const b =
        store === "event"
          ? EventSourcedBehavior({
              ...opts,
              journal,
              eventHandler: (_, e) => e,
            })
          : DurableStateBehavior({ ...opts, store: journal });
      const ref = system.spawn(b, "gate");
      for (const msg of [
        "first",
        "second",
        "unlock",
        "skip",
        "third",
        "read",
        "stop",
        "late",
      ])
        ref.tell(msg);
      await whenTerminated(ref);
      assert.deepEqual(seen, ["open 1", "first", "second", "third", "read 1"]);
      assert.deepEqual(unhandled, ["skip"]);
    },
  );
test("recovery after a commit whose acknowledgement failed observes the committed event once", async (t) => {
  const { journal, system } = setup(t, false),
    seen = [];
  const original = journal.append.bind(journal);
  let fail = true;
  journal.append = (...args) => {
    original(...args);
    if (fail) {
      fail = false;
      throw Error("lost acknowledgement");
    }
  };
  const a = system.spawn(
    Behaviors.supervise(
      wallet(journal, {
        onSignal: (state, s) => {
          seen.push([s.type, state]);
        },
      }),
      SupervisorStrategy.restart(),
    ),
    "a",
  );
  let replied = false;
  a.tell({
    batch: [10],
    to: {
      tell: () => {
        replied = true;
      },
    },
  });
  assert.equal(await send(a), 10);
  assert.equal(replied, false);
  assert.equal(await send(a, 5), 15);
  assert.equal(journal.recover("wallet").sequenceNr, 2);
  assert.deepEqual(seen, [
    ["RecoveryCompleted", 0],
    ["PersistFailed", 0],
    ["PreRestart", 0],
    ["RecoveryCompleted", 10],
  ]);
});
test("a seeded history has identical sequence, tag and recovery results on both journals", (t) => {
  const disk = new SqliteJournal(file(t)),
    memory = new MemoryJournal();
  t.after(() => disk.close());
  let seed = 691;
  const pick = (n) => {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    return seed % n;
  };
  const totals = new Map();
  for (let i = 0; i < 120; i++) {
    const id = "item-" + pick(7),
      previous = totals.get(id) ?? { n: 0, total: 0 };
    const batch = Array.from({ length: 1 + pick(5) }, () => ({
      event: pick(40) - 20,
      tags: ["all", "t" + pick(4)],
    }));
    const n = previous.n + batch.length,
      total = previous.total + batch.reduce((s, row) => s + row.event, 0);
    totals.set(id, { n, total });
    const snapshot = pick(4) === 1;
    for (const store of [disk, memory]) {
      store.append(id, previous.n, batch);
      if (snapshot)
        store.saveSnapshot(
          id,
          { state: total, sequenceNr: n },
          { deleteThrough: Math.max(0, n - 10), deleteEvents: true },
        );
      const restored = store.recover(id);
      assert.equal(restored.sequenceNr, n);
      assert.equal(
        restored.events.reduce(
          (s, e) => s + e.event,
          restored.snapshot?.state ?? 0,
        ),
        total,
      );
    }
  }
  const omitTime = ({ timestamp, ...rest }) => rest;
  for (const tag of ["t0", "t1", "t2", "t3", "all", "missing"])
    for (const [after, limit] of [
      [0, 1],
      [13, 3],
      [280, 8],
      [1000, 9],
      [0, 1000],
    ])
      assert.deepEqual(
        disk.eventsByTag(tag, after, limit).map(omitTime),
        memory.eventsByTag(tag, after, limit).map(omitTime),
      );
  for (const [id, { n }] of totals)
    for (const [from, to] of [
      [0, 1],
      [1, n],
      [n - 3, n - 1],
      [n, n],
      [n + 1, n + 3],
      [n, 1],
    ])
      assert.deepEqual(
        disk.eventsByPersistenceId(id, from, to).map(omitTime),
        memory.eventsByPersistenceId(id, from, to).map(omitTime),
      );
  disk.close();
  assert.throws(() => disk.recover("closed"), { code: "CLOSED" });
});
