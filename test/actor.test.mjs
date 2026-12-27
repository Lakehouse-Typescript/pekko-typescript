import { test } from "node:test";
import assert from "node:assert/strict";
import { setImmediate as tick } from "node:timers/promises";
import {
  ActorSystem,
  Behaviors as B,
  SupervisorStrategy as S,
  ask,
  askWithStatus,
  StatusReply,
  whenTerminated,
  isTerminated,
  ServiceKey,
  Routers,
  StashBuffer,
} from "pekko-typescript";
import { ActorTestKit } from "pekko-typescript/testkit";

function kit(t) {
  const k = new ActorTestKit();
  t.after(() => k.shutdown());
  return k;
}
const code = (code) => (err) => err?.code === code;

test("guardian accepts requests, becomes a new behavior, then shuts down the tree", async () => {
  function counter(n) {
    return B.receiveMessage((m) => {
      if (m === "stop") return B.stopped();
      if (m === "inc") return counter(n + 1);
      m.tell(n);
    });
  }
  const system = ActorSystem.create(counter(0), "counter");
  const child = system.spawn(B.ignore(), "child");
  system.tell("inc");
  assert.equal(await ask(system, (r) => r, 1000), 1);
  system.tell("stop");
  await system.whenTerminated;
  assert(isTerminated(child));
  await assert.rejects(
    ask(system, (r) => r, 5),
    code("ACTOR_STOPPED"),
  );
  await system.terminate();
});

test("FIFO async handlers serialize work, yield, drain, and preserve incarnation identity", async (t) => {
  const { system } = kit(t);
  const seen = [],
    dead = [];
  let entered = false;
  system.events.subscribe((e) => {
    if (e.type === "DeadLetter") dead.push(e.message);
  });
  const a = system.spawn(
    B.receiveMessage(async (n) => {
      if (entered) throw new Error("concurrent entry");
      entered = true;
      await tick();
      seen.push(n);
      entered = false;
    }),
    "a",
    { throughput: 3 },
  );
  assert.throws(() => system.spawn(B.empty(), "a"), code("NAME_TAKEN"));
  for (let n = 0; n < 50; n++) a.tell(n);
  const drain = system.gracefulStop(a);
  a.tell(50);
  await drain;
  const b = system.spawn(B.ignore(), "a");
  assert.notEqual(a.uid, b.uid);
  assert.equal(a.path, b.path);
  a.tell(51);
  assert.deepEqual(
    seen,
    Array.from({ length: 50 }, (_, i) => i),
  );
  assert.deepEqual(dead, [50, 51]);
});

for (const overflow of ["reject", "drop-oldest", "drop-new"])
  test("bounded mailbox " + overflow, async (t) => {
    const k = kit(t),
      seen = [],
      events = [];
    k.system.events.subscribe((e) => events.push(e));
    const a = k.spawn(
      B.receiveMessage((n) => {
        seen.push(n);
      }),
      "worker",
      { overflow, mailboxCapacity: 2 },
    );
    a.tell(1);
    a.tell(2);
    if (overflow === "reject")
      assert.throws(() => a.tell(3), code("MAILBOX_FULL"));
    else a.tell(3);
    await k.advance(0);
    assert.deepEqual(seen, overflow === "drop-oldest" ? [2, 3] : [1, 2]);
    assert.equal(events.filter((e) => e.reason === "overflow").length, 1);
    assert.equal(k.system.inspect().find((i) => i.uid === a.uid).dropped, 1);
  });

test("ask uses first reply, reports status errors, cancellation, construction failure and timeout", async (t) => {
  const k = kit(t);
  const a = k.spawn(
    B.receiveMessage(({ reply, kind }) => {
      if (kind === "reply") {
        reply.tell(2);
        reply.tell(4);
      }
      if (kind === "status") reply.tell(StatusReply.success(3));
      if (kind === "fail") reply.tell(StatusReply.error(new Error("bad")));
    }),
  );
  assert.equal(await ask(a, (reply) => ({ kind: "reply", reply }), 100), 2);
  assert.equal(
    await askWithStatus(a, (reply) => ({ kind: "status", reply }), 100),
    3,
  );
  await assert.rejects(
    askWithStatus(a, (reply) => ({ kind: "fail", reply }), 100),
    /bad/,
  );
  await assert.rejects(
    ask(
      a,
      () => {
        throw Error("builder");
      },
      100,
    ),
    /builder/,
  );
  const ctrl = new AbortController();
  const pending = ask(a, (reply) => ({ reply }), {
    timeoutMs: 10,
    signal: ctrl.signal,
  });
  ctrl.abort();
  await assert.rejects(pending, { name: "AbortError" });
  const timeout = assert.rejects(
    ask(a, (reply) => ({ reply }), 10),
    code("ASK_TIMEOUT"),
  );
  await k.advance(10);
  await timeout;
  assert.equal(k.time.pending, 0);
});

test("restart reruns setup after child cleanup and retains queued work, resume keeps state", async (t) => {
  const k = kit(t),
    seen = [];
  let runs = 0;
  const worker = B.setup((ctx) => {
    const id = ++runs;
    let count = 0;
    seen.push("setup " + id);
    ctx.spawn(
      B.receiveSignal(async (_, s) => {
        await tick();
        seen.push("child " + s.type);
      }),
      "inner",
    );
    return B.receive(
      (_, m) => {
        if (m === "restart") throw Error("oops");
        if (m === "resume") throw new TypeError("oops");
        seen.push(++count);
      },
      (_, s) => {
        seen.push(s.type);
      },
    );
  });
  const a = k.spawn(
    B.supervise(
      B.supervise(worker, S.resume(), (e) => e instanceof TypeError),
      S.restart(),
    ),
  );
  for (const m of [1, "resume", 2, "restart", 3]) a.tell(m);
  await k.system.whenIdle();
  await k.system.stop(a);
  assert.deepEqual(seen, [
    "setup 1",
    1,
    2,
    "PreRestart",
    "child PostStop",
    "setup 2",
    1,
    "child PostStop",
    "PostStop",
  ]);
});

test("backoff, retry ceiling, setup failure, and immediate shutdown during backoff", async (t) => {
  const k = kit(t),
    seen = [];
  const a = k.spawn(
    B.supervise(
      B.setup(() => {
        seen.push(k.time.now());
        if (seen.length < 3) throw Error("offline");
        return B.receiveMessage((n) => {
          seen.push(n);
          throw Error("again");
        });
      }),
      S.restartWithBackoff(5, 20, 0, { maxRestarts: 2 }),
    ),
  );
  a.tell("queued");
  await k.advance(4);
  assert.deepEqual(seen, [0]);
  await k.advance(1);
  assert.deepEqual(seen, [0, 5]);
  await k.advance(10);
  assert.deepEqual(seen, [0, 5, 15, "queued"]);
  assert(isTerminated(a));
  const broken = B.setup(() => {
    throw Error("init");
  });
  await whenTerminated(k.spawn(B.supervise(broken, S.restart())));
  const c = k.spawn(B.supervise(broken, S.restartWithBackoff(10, 100)));
  await k.advance(0);
  assert.equal(k.time.pending, 1);
  await k.system.stop(c);
  assert.equal(k.time.pending, 0);
});

test("watchWith, unwatch, ChildFailed and the default death pact", async (t) => {
  const k = kit(t),
    got = [];
  const parent = k.spawn(
    B.setup((ctx) => {
      const fail = ctx.spawn(
        B.receiveMessage(() => {
          throw Error("broken");
        }),
        "fail",
      );
      const ok = ctx.spawn(B.stopped(), "ok");
      const ignored = ctx.spawn(B.stopped(), "ignored");
      ctx.watch(fail);
      ctx.watchWith(ok, "custom");
      ctx.watch(ignored);
      ctx.unwatch(ignored);
      fail.tell("x");
      return B.receive(
        (_, m) => {
          got.push(m);
        },
        (_, s) => {
          got.push(s.type);
        },
      );
    }),
  );
  await k.advance(0);
  assert.deepEqual(got.sort(), ["ChildFailed", "custom"]);
  await k.system.stop(parent);
  const pact = k.spawn(
    B.setup((ctx) => {
      ctx.watch(parent);
      return B.empty();
    }),
  );
  await whenTerminated(pact);
  assert(isTerminated(pact));
});

test("key replacement suppresses already enqueued ticks, idle timeout resets and repeats", async (t) => {
  const k = kit(t),
    seen = [];
  const a = k.spawn(
    B.setup((ctx) => {
      ctx.timers.startSingleTimer("k", "old", 1);
      ctx.setReceiveTimeout(10, "idle");
      return B.receive((ctx, m) => {
        if (m === "replace") ctx.timers.startSingleTimer("k", "new", 3);
        if (m === "period")
          ctx.timers.startTimerAtFixedRate("p", "periodic", 2);
        if (m === "periodic") ctx.timers.cancel("p");
        seen.push(m);
      });
    }),
  );
  await k.advance(0);
  a.tell("replace");
  k.time.advance(1);
  await k.advance(3);
  assert.deepEqual(seen, ["replace", "new"]);
  a.tell("period");
  await k.advance(8);
  await k.advance(9);
  await k.advance(1);
  await k.advance(10);
  assert.deepEqual(seen, [
    "replace",
    "new",
    "period",
    "periodic",
    "idle",
    "idle",
  ]);
  await k.shutdown();
  assert.equal(k.time.pending, 0);
});

test("stash replay precedes next mailbox message, adapters and asynchronous results run on mailbox", async (t) => {
  const k = kit(t),
    seen = [];
  let adapter;
  const echo = k.spawn(
    B.receiveMessage((reply) => {
      reply.tell(9);
    }),
  );
  const a = k.spawn(
    B.withStash(3, (stash) =>
      B.receive((ctx, msg) => {
        if (msg !== "open") {
          stash.stash(msg);
          return;
        }
        adapter = ctx.messageAdapter((n) => n + 1);
        ctx.pipeToSelf(Promise.reject("no"), (r) => r.error);
        ctx.ask(
          echo,
          (r) => r,
          (r) => r.value,
          100,
        );
        return stash.unstashAll(
          B.receiveMessage((n) => {
            seen.push(n);
          }),
        );
      }),
    ),
  );
  for (const n of [1, 2, "open", 3]) a.tell(n);
  await k.advance(0);
  adapter.tell(6);
  await k.advance(0);
  assert.deepEqual(seen, [1, 2, 3, "no", 9, 7]);
  const stash = new StashBuffer(1);
  assert.throws(() => stash.stash(1).stash(2), code("STASH_OVERFLOW"));
});

test("discovery subscription and group routing follow service lifetime", async (t) => {
  const k = kit(t),
    seen = [],
    { receptionist } = k.system;
  const key = new ServiceKey("test");
  const probe = k.createTestProbe();
  const unsubscribe = receptionist.subscribe(key, probe.ref);
  const make = (id) =>
    k.spawn(
      B.receiveMessage((m) => {
        seen.push(id + m);
      }),
    );
  const a = make("A"),
    b = make("B");
  receptionist.register(key, a);
  receptionist.register(key, b);
  const group = k.spawn(Routers.group(key));
  group.tell("1");
  group.tell("2");
  await k.advance(0);
  await k.system.stop(a);
  group.tell("3");
  await k.advance(0);
  assert.deepEqual(seen, ["A1", "B2", "B3"]);
  assert.deepEqual(
    (await probe.receiveMessages(4)).map((refs) => refs.length),
    [0, 1, 2, 1],
  );
  unsubscribe();
  await k.system.stop(b);
  await probe.expectNoMessage(1);
});

test("pool routes round-robin, watches routees and closes on last stop", async (t) => {
  const k = kit(t),
    seen = [];
  const pool = k.spawn(
    Routers.pool(
      2,
      B.receive((ctx, m) => {
        seen.push([ctx.self.path.split("/").pop(), m]);
        if (m === "end") return B.stopped();
      }),
    ),
  );
  pool.tell(1);
  pool.tell(2);
  await k.advance(0);
  pool.tell("end");
  pool.tell("end");
  await whenTerminated(pool);
  assert.deepEqual(seen, [
    ["worker-0", 1],
    ["worker-1", 2],
    ["worker-0", "end"],
    ["worker-1", "end"],
  ]);
});

test("a ring of busy actors yields to the event loop even with individually empty mailboxes", async (t) => {
  const { system } = kit(t);
  let count = 0;
  const actors = Array.from({ length: 5 }, (_, i) =>
    system.spawnAnonymous(
      B.receiveMessage((n) => {
        count++;
        if (n) actors[(i + 1) % 5].tell(n - 1);
      }),
    ),
  );
  await system.whenIdle();
  const progress = tick().then(() => count);
  actors[0].tell(19999);
  const intermediate = await progress;
  assert(intermediate > 0 && intermediate < 20000);
  await system.whenIdle();
  assert.equal(count, 20000);
});
test("timer dropped by capacity no longer reports as active", async (t) => {
  const k = kit(t);
  let timers;
  const ref = k.spawn(
    B.withTimers((t) => {
      timers = t;
      t.startSingleTimer("k", "tick", 1);
      return B.ignore();
    }),
    "a",
    { mailboxCapacity: 1 },
  );
  await k.advance(0);
  ref.tell("full");
  k.time.advance(1);
  await k.advance(0);
  assert.equal(timers.isTimerActive("k"), false);
});

test("backoff restarts at the minimum after a healthy interval", async (t) => {
  const k = kit(t),
    started = [];
  const worker = k.spawn(
    B.supervise(
      B.setup(() => {
        started.push(k.time.now());
        return B.receiveMessage(() => {
          throw Error("retry");
        });
      }),
      S.restartWithBackoff(4, 16, 0, { maxRestarts: 2 }),
    ),
  );
  worker.tell(1);
  await k.advance(4);
  worker.tell(2);
  await k.advance(8);
  await k.advance(10);
  worker.tell(3);
  await k.advance(4);
  assert.deepEqual(started, [0, 4, 12, 26]);
  assert.equal(isTerminated(worker), false);
});
test("scheduled delivery and discovery respect rejecting bounded mailboxes", async (t) => {
  const k = kit(t),
    events = [];
  k.system.events.subscribe((e) => events.push(e));
  const subscriber = k.spawn(B.ignore(), "slow", {
    mailboxCapacity: 1,
    overflow: "reject",
  });
  const key = new ServiceKey("busy");
  const a = k.spawn(
    B.setup((ctx) => {
      ctx.scheduleOnce(10, subscriber, []);
      return B.ignore();
    }),
  );
  await k.advance(0);
  k.system.receptionist.subscribe(key, subscriber);
  k.system.receptionist.register(key, a);
  k.time.advance(10);
  await k.advance(0);
  assert.equal(events.filter((e) => e.reason === "overflow").length, 2);
  assert.equal(events.filter((e) => e.decision === "delivery").length, 1);
});

test("group routing broadcasts, keeps key affinity and reports unavailable services", async (t) => {
  const k = kit(t),
    key = ServiceKey.create("stock");
  const published = [];
  const unsubscribe = k.system.events.subscribe((e) => published.push(e));
  const group = k.spawn(Routers.group(key, { hashKey: (m) => m.key }));
  group.tell({ key: "missing" });
  await k.advance(0);
  assert.equal(
    published.find((e) => e.type === "DeadLetter").reason,
    "unreachable",
  );
  const seen = new Map(),
    all = new Set();
  for (let id = 0; id < 5; id++) {
    const service = k.spawn(
      B.receiveMessage((m) => {
        if (m === "everyone") {
          all.add(id);
          return;
        }
        let owners = seen.get(m.key);
        if (!owners) seen.set(m.key, (owners = new Set()));
        owners.add(id);
      }),
      "service-" + id,
    );
    k.system.receptionist.register(key, service);
  }
  for (let i = 0; i < 500; i++) group.tell({ key: String(i % 50) });
  k.spawn(Routers.group(key, "broadcast")).tell("everyone");
  await k.advance(0);
  assert.equal(seen.size, 50);
  for (const owners of seen.values()) assert.equal(owners.size, 1);
  assert.equal(
    new Set([...seen.values()].flatMap((owners) => [...owners])).size,
    5,
  );
  assert.equal(all.size, 5);
  unsubscribe();
  assert.equal(k.system.events.size, 0);
});
test("fixed-delay cancellation, child lookup, fixed-rate cancellation and timeout suppression", async (t) => {
  const k = kit(t),
    seen = [];
  k.spawn(
    B.setup((ctx) => {
      const child = ctx.spawn(B.empty(), "nested");
      seen.push(ctx.child("nested") === child, ctx.children.length);
      ctx.stop(child);
      ctx.setReceiveTimeout(3, "unused");
      ctx.cancelReceiveTimeout();
      ctx.timers.startTimerWithFixedDelay("tick", "tick", 2);
      ctx.timers.startTimerAtFixedRate("rate", "rate", 5);
      return B.receiveMessage((m) => {
        seen.push(m);
        if (m === "rate") ctx.timers.cancelAll();
      });
    }),
  );
  await k.advance(5);
  await k.advance(10);
  assert.deepEqual(seen, [true, 1, "tick", "tick", "rate"]);
  assert.equal(k.time.pending, 0);
});
test("bad observers and cleanup handlers leave later shutdown tasks runnable", async (t) => {
  const { system } = kit(t),
    seen = [],
    errors = [];
  system.events.subscribe(() => {
    throw Error("observer");
  });
  system.events.subscribe((e) => {
    if (e.type === "Failure") errors.push(e.cause.message);
  });
  system.addShutdownTask(() => {
    seen.push("first");
  });
  system.addShutdownTask(() => {
    seen.push("last");
    throw Error("hook");
  });
  const worker = system.spawn(
    B.receiveSignal(() => {
      throw Error("cleanup");
    }),
    "worker",
  );
  await system.whenIdle();
  await Promise.all([system.terminate(), system.terminate()]);
  assert(isTerminated(worker));
  assert.deepEqual(seen, ["last", "first"]);
  assert.deepEqual(errors, ["hook", "cleanup"]);
});
test("probes preserve waiter order and close outstanding receives even before setup", async (t) => {
  const k = kit(t);
  const early = k.createTestProbe();
  const waiting = assert.rejects(early.receiveMessage(), { code: "CLOSED" });
  await k.system.stop(early.ref);
  await waiting;
  await assert.rejects(early.receiveMessage(), { code: "CLOSED" });
  const p = k.createTestProbe("probe");
  const a = p.expectMessage(1),
    b = p.expectMessage(2);
  p.ref.tell(1);
  p.ref.tell(2);
  await Promise.all([a, b]);
  assert.equal(p.size, 0);
  p.ref.tell(3);
  await assert.rejects(p.expectNoMessage(100), /unexpected/);
});
test("partial unstash wraps a prefix and leaves the rest available", () => {
  const stash = new StashBuffer(3);
  stash.stash(1).stash(2).stash(3);
  assert.equal(stash.head, 1);
  assert(stash.isFull);
  assert.deepEqual(stash.unstash(B.same(), 2, (m) => m * 2).messages, [2, 4]);
  assert.deepEqual([...stash], [3]);
  stash.clear();
  assert(stash.isEmpty);
});
