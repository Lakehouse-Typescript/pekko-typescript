import { isTerminated } from "pekko-typescript/actor";
import { test } from "node:test";
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { ActorSystem, Behaviors as B, StatusReply } from "pekko-typescript";
import {
  ShardCoordinator,
  ClusterSharding,
  EntityTypeKey,
  shardId,
} from "pekko-typescript/cluster";
import { ActorTestKit } from "pekko-typescript/testkit";

async function until(condition) {
  const deadline = Date.now() + 5000;
  while (!condition()) {
    assert(Date.now() < deadline, "Timed out waiting for cluster condition");
    await delay(5);
  }
}
async function network(t, options = {}) {
  const server = await ShardCoordinator.listen(options);
  const systems = [];
  t.after(async () => {
    await Promise.all(systems.map((s) => s.terminate()));
    await server.close();
  });
  const node = async (nodeId) => {
    const sys = new ActorSystem(nodeId);
    systems.push(sys);
    return ClusterSharding.connect(sys, { nodeId, ...server.address });
  };
  return { server, node, systems };
}
const key = new EntityTypeKey("counter");
const ask = (entity, delta = 0) =>
  entity.ask((replyTo) => ({ delta, replyTo }), 3000);

test("local passivation drains, buffers across asynchronous PostStop and cancels idle timers", async (t) => {
  const k = new ActorTestKit();
  const gate = Promise.withResolvers(),
    started = Promise.withResolvers(),
    seen = [];
  t.after(() => {
    gate.resolve();
    return k.shutdown();
  });
  const cluster = new ClusterSharding(k.system);
  let creation = 0;
  const region = cluster.init(
    key,
    (entity) => {
      const id = ++creation;
      return B.receive(
        (_, msg) => {
          seen.push([id, msg]);
          if (msg === "retire") entity.passivate();
        },
        async (_, sig) => {
          if (sig.type === "PostStop" && id === 1) {
            started.resolve();
            await gate.promise;
          }
        },
      );
    },
    { idleTimeoutMs: 20, bufferCapacity: 2, stopMessage: "stop" },
  );
  const ref = region.entityRefFor("a");
  ref.tell("retire");
  await started.promise;
  ref.tell(1);
  ref.tell(2);
  assert.throws(() => ref.tell(3), { code: "MAILBOX_FULL" });
  assert.equal(creation, 1);
  gate.resolve();
  await k.advance(0);
  assert.deepEqual(seen, [
    [1, "retire"],
    [1, "stop"],
    [2, 1],
    [2, 2],
  ]);
  await k.advance(20);
  assert.deepEqual(region.localEntityIds(), []);
  assert.equal(k.time.pending, 0);
  await cluster.close();
  assert.throws(() => ref.tell(4), { code: "CLOSED" });
});

test("local singleton and shard identities stay distinct across types", async (t) => {
  const system = new ActorSystem("local");
  t.after(() => system.terminate());
  const cluster = new ClusterSharding(system);
  const make = (ctx) =>
    B.receiveMessage((to) => {
      to.tell([ctx.entityId, ctx.shardId, ctx.typeKey.name]);
    });
  const singleton = cluster.singleton(key, make);
  assert.deepEqual(await singleton.ask((to) => to, 1000), [
    "singleton",
    shardId("singleton"),
    "counter",
  ]);
  const region = cluster.init(new EntityTypeKey("ledger"), make);
  assert.deepEqual(await region.entityRefFor("a/b").ask((to) => to, 1000), [
    "a/b",
    shardId("a/b"),
    "ledger",
  ]);
  assert.equal(shardId("polygenelubricants", 101), "-34");
  assert.throws(() => cluster.init(key, make), { code: "NAME_TAKEN" });
  assert.throws(() => cluster.entityRefFor(key, ""), {
    code: "INVALID_ARGUMENT",
  });
});

test("TCP carries nested actor and entity refs, binary values, status replies and fragmented frames", async (t) => {
  const { node, systems } = await network(t);
  const host = await node("host"),
    proxy = await node("proxy");
  const other = new EntityTypeKey("double");
  proxy.init(other, () =>
    B.receiveMessage(({ to, n }) => {
      to.tell(2 * n);
    }),
  );
  host.init(key, () =>
    B.receiveMessage((m) => {
      if (m.target) m.target.tell({ to: m.to, n: m.n });
      else if (m.fail) m.to.tell(StatusReply.error(Error("declined")));
      else m.to.tell(m.value);
    }),
  );
  await Promise.all([host.ready(), proxy.ready()]);
  const ref = proxy.entityRefFor(key, "a");
  const payload = {
    nested: { undefined: undefined, large: 37n, date: new Date(500) },
    buffer: Buffer.alloc(200000, 4),
    data: new Uint8Array([1, 2, 3]),
    map: new Map([[1, new Set([2])]]),
    values: [Infinity, NaN, -0],
  };
  assert.deepEqual(
    await ref.ask((to) => ({ to, value: payload }), 2000),
    payload,
  );
  await assert.rejects(
    ref.askWithStatus((to) => ({ to, fail: true }), 1000),
    /declined/,
  );
  assert.equal(
    await ref.ask(
      (to) => ({ to, target: proxy.entityRefFor(other, "x"), n: 3 }),
      1000,
    ),
    6,
  );
  const got = Promise.withResolvers();
  const probe = systems[1].spawn(
    B.receiveMessage((n) => {
      got.resolve(n);
    }),
    "probe",
  );
  ref.tell({ to: probe, value: "hello" });
  assert.equal(await got.promise, "hello");
  assert.throws(() => ref.tell({ fn: () => 0 }), { code: "SERIALIZATION" });
  const cyclic = {};
  cyclic.self = cyclic;
  assert.throws(() => ref.tell(cyclic), { code: "SERIALIZATION" });
  assert.throws(() => ref.tell("x".repeat(4 * 1024 * 1024)), {
    code: "SERIALIZATION",
  });
  assert.equal(await ref.ask((to) => ({ to, value: "OK" }), 1000), "OK");
});

test("rebalancing spreads active shards and membership rejects duplicate live names", async (t) => {
  const { node, server } = await network(t, { numberOfShards: 61 });
  const a = await node("a");
  const make = (entity) =>
    B.receiveMessage(({ replyTo }) => {
      replyTo.tell(entity.nodeId);
    });
  const region = a.init(key, make);
  await a.ready();
  const refs = Array.from({ length: 100 }, (_, i) =>
    region.entityRefFor(String(i)),
  );
  assert.deepEqual(
    new Set(await Promise.all(refs.map((r) => ask(r)))),
    new Set(["a"]),
  );
  const b = await node("b");
  b.init(key, make);
  await b.ready();
  const owners = await Promise.all(refs.map((r) => ask(r)));
  assert.deepEqual(new Set(owners), new Set(["a", "b"]));
  const slots = server.inspect();
  assert(slots.every((s) => !s.moving && !s.pending));
  for (const [i, owner] of owners.entries())
    assert.equal(
      slots.find((s) => s.shard === shardId(String(i), 61)).owner,
      owner,
    );
  await assert.rejects(node("a"), /already in use/);
  assert.deepEqual(
    server.members.map((m) => m.id),
    ["a", "b"],
  );
});

test("handoff waits for previous owner and preserves buffered FIFO with bounded overflow", async (t) => {
  const { node, server } = await network(t, { bufferCapacity: 3 });
  const a = await node("old"),
    proxy = await node("client");
  let active = 0,
    max = 0;
  const gate = Promise.withResolvers(),
    started = Promise.withResolvers(),
    seen = [];
  const make = (entity) => {
    active++;
    max = Math.max(active, max);
    return B.receive(
      (_, { delta, replyTo }) => {
        seen.push(delta);
        replyTo?.tell(entity.nodeId);
      },
      async (_, signal) => {
        if (signal.type === "PostStop") {
          if (entity.nodeId === "old") {
            started.resolve();
            await gate.promise;
          }
          active--;
        }
      },
    );
  };
  a.init(key, make);
  await a.ready();
  const ref = proxy.entityRefFor(key, "trial");
  assert.equal(await ask(ref), "old");
  const leave = a.close();
  await started.promise;
  try {
    const b = await node("new");
    b.init(key, make);
    await until(() =>
      server.members.find((m) => m.id === "new")?.types.includes(key.name),
    );
    const errors = [];
    proxy.events.subscribe((e) => {
      if (e.type === "Error") errors.push(e.cause);
    });
    for (const n of [1, 2, 3, 4]) ref.tell({ delta: n });
    await until(
      () => server.inspect()[0]?.pending === 3 && errors.length === 1,
    );
    assert.deepEqual(seen, [0]);
    assert.equal(max, 1);
    gate.resolve();
    await leave;
    await b.ready();
    assert.equal(await ask(ref, 5), "new");
    assert.deepEqual(seen, [0, 1, 2, 3, 5]);
    assert.equal(max, 1);
  } finally {
    gate.resolve();
  }
});

test("loss of the coordinator closes the region and drains active local entities", async (t) => {
  const { server, node } = await network(t, { heartbeatMs: 50 });
  const a = await node("member");
  const region = a.init(key, (ctx) =>
    B.receiveMessage(({ replyTo }) => {
      replyTo.tell(ctx.nodeId);
    }),
  );
  const ref = region.entityRefFor("a");
  assert.equal(await ask(ref), "member");
  await server.close();
  await a.whenClosed;
  assert.deepEqual(region.localEntityIds(), []);
  assert.throws(() => ref.tell("late"), { code: "CLOSED" });
});

test("independent workers recover after SIGKILL, then gracefully hand off the same persistence ID", async (t) => {
  const dir = mkdtempSync(join(tmpdir(), "pekko-cluster-"));
  const { server, node } = await network(t);
  const children = new Set();
  t.after(async () => {
    await Promise.all(
      [...children].map(async (child) => {
        if (child.exitCode === null && child.signalCode === null) {
          const done = once(child, "exit");
          child.kill("SIGKILL");
          await done;
        }
      }),
    );
    rmSync(dir, { recursive: true, force: true });
  });
  const launch = async (id) => {
    const child = fork(
      new URL("fixtures/shard-worker.mjs", import.meta.url),
      [id, String(server.address.port), join(dir, "accounts.sqlite")],
      { stdio: ["ignore", "ignore", "inherit", "ipc"] },
    );
    children.add(child);
    const [ready] = await once(child, "message", {
      signal: AbortSignal.timeout(5000),
    });
    assert.equal(ready, "ready");
    return child;
  };
  const client = await node("client");
  const workers = [await launch("one"), await launch("two")];
  const account = client.entityRefFor(
    new EntityTypeKey("account"),
    "customer-71",
  );
  const first = await Promise.all(
    Array.from({ length: 10 }, () => ask(account, 2)),
  );
  assert.deepEqual(
    first.map((r) => r.balance),
    [2, 4, 6, 8, 10, 12, 14, 16, 18, 20],
  );
  assert.equal(new Set(first.map((r) => r.pid)).size, 1);
  const owner = workers.find((c) => c.pid === first[0].pid);
  const exited = once(owner, "exit");
  owner.kill("SIGKILL");
  await exited;
  await until(() => !server.members.some((m) => m.id === first[0].nodeId));
  const next = await ask(account, 3);
  assert.equal(next.balance, 23);
  assert.notEqual(next.pid, first[0].pid);
  const fresh = await launch("third");
  const current = await ask(account);
  const active = [...workers, fresh].find((c) => c.pid === current.pid);
  const left = once(active, "exit");
  active.send("leave");
  assert.deepEqual(await left, [0, null]);
  const final = await ask(account, 4);
  assert.notEqual(final.pid, current.pid);
  assert.equal(final.balance, 27);
});

test("coordinated shutdown drains messages already accepted during passivation", async () => {
  const system = new ActorSystem("ending");
  const cluster = new ClusterSharding(system);
  const gate = Promise.withResolvers(),
    ready = Promise.withResolvers(),
    seen = [];
  const region = cluster.init(key, (entity) =>
    B.receive(
      (_, message) => {
        seen.push(message);
        if (message === 1) entity.passivate();
      },
      async (_, signal) => {
        if (signal.type === "PostStop") {
          ready.resolve();
          await gate.promise;
        }
      },
    ),
  );
  const ref = region.entityRefFor("q");
  ref.tell(1);
  await ready.promise;
  ref.tell(2);
  const ending = system.terminate();
  assert.throws(() => system.spawnAnonymous(B.ignore()), { code: "CLOSED" });
  gate.resolve();
  await ending;
  assert.deepEqual(seen, [1, 2]);
  assert.deepEqual(region.localEntityIds(), []);
});

test("a typed message adapter can receive a remote response and expires with its owner", async (t) => {
  const { node, systems } = await network(t);
  const proxy = await node("adapter"),
    host = await node("worker");
  host.init(key, () =>
    B.receiveMessage((to) => {
      to.tell(21);
    }),
  );
  await host.ready();
  let adapter;
  const result = Promise.withResolvers();
  const actor = systems[0].spawn(
    B.setup((ctx) => {
      adapter = ctx.messageAdapter((n) => ({ number: n * 2 }));
      proxy.entityRefFor(key, "adapter").tell(adapter);
      return B.receiveMessage((m) => {
        result.resolve(m.number);
      });
    }),
    "client",
  );
  assert.equal(await result.promise, 42);
  await systems[0].stop(actor);
  assert.equal(isTerminated(adapter), true);
});
