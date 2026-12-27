import { test } from "node:test";
import assert from "node:assert/strict";
import { setImmediate as tick } from "node:timers/promises";
import { ActorSystem, Behaviors } from "pekko-typescript";
import { Source, Flow, Sink, ActorFlow } from "pekko-typescript/stream";

test("pull-based sources and reusable flows preserve demand and close generators", async () => {
  let pulls = 0,
    closes = 0;
  const source = Source.from(function* () {
    try {
      for (let n = 1; ; n++) {
        pulls++;
        yield n;
      }
    } finally {
      closes++;
    }
  });
  const flow = Flow.create()
    .filter((n) => n % 2 === 0)
    .map((n) => n * n)
    .grouped(2);
  const graph = source.take(7).via(flow);
  assert.equal(pulls, 0);
  assert.deepEqual(await graph.runCollect(), [[4, 16], [36]]);
  assert.deepEqual(await graph.runWith(Sink.head()), [4, 16]);
  assert.deepEqual([pulls, closes], [11, 2]);
  const folded = await Source.range(5, 1, -2)
    .drop(1)
    .concat(Source.single(8))
    .mapConcat((n) => [n, n])
    .scan(0, (a, n) => a + n)
    .runFold([], (a, n) => [...a, n]);
  assert.deepEqual(folded, [0, 3, 6, 7, 8, 16, 24]);
});

for (const [name, wrap] of [
  ["Source.from", (items) => Source.from(items)],
  ["mapConcat", (items) => Source.single(1).mapConcat(() => items)],
]) {
  test(
    name + " closes the iterable as soon as downstream cancels",
    async () => {
      const ctrl = new AbortController();
      const seen = [];
      let pulls = 0,
        closed = false;
      function* items() {
        try {
          for (let i = 0; i < 4; i++) {
            pulls++;
            yield i;
          }
        } finally {
          closed = true;
        }
      }
      const done = wrap(items()).runForeach(
        (item) => {
          seen.push(item);
          ctrl.abort();
        },
        { signal: ctrl.signal },
      );
      await assert.rejects(done, { name: "AbortError" });
      await tick();
      assert.deepEqual(seen, [0]);
      assert.equal(pulls, 1);
      assert.equal(closed, true);
    },
  );

  test(name + " propagates cancellation to an idle nested source", async () => {
    const { source, queue } = Source.queue(1);
    const ctrl = new AbortController();
    const done = wrap(source).runCollect({ signal: ctrl.signal });
    await tick();
    ctrl.abort();
    await assert.rejects(done, { name: "AbortError" });
    assert.equal(await queue.offer(1), "closed");
  });
}

test("mapConcat validates each element of an iterable", async () => {
  for (const item of [null, undefined])
    await assert.rejects(
      Source.single(1)
        .mapConcat(() => [item])
        .runCollect(),
      { code: "INVALID_ARGUMENT" },
    );
});

for (const ordered of [true, false])
  test(
    "bounded parallel work in " + (ordered ? "input" : "completion") + " order",
    async () => {
      const gates = Array.from({ length: 5 }, () => Promise.withResolvers());
      const started = [],
        seen = [];
      const source = Source.range(0, 4);
      const graph = source[ordered ? "mapAsync" : "mapAsyncUnordered"](
        2,
        async (n) => {
          started.push(n);
          await gates[n].promise;
          return n === 3 ? null : n;
        },
      );
      const done = graph.runForeach((n) => {
        seen.push(n);
      });
      await tick();
      assert.deepEqual(started, [0, 1]);
      gates[1].resolve();
      await tick();
      assert.deepEqual(seen, ordered ? [] : [1]);
      assert.deepEqual(started, ordered ? [0, 1] : [0, 1, 2]);
      gates[0].resolve();
      await tick();
      gates[3].resolve();
      await tick();
      gates[2].resolve();
      await tick();
      gates[4].resolve();
      await done;
      assert.deepEqual(seen, ordered ? [0, 1, 2, 4] : [1, 0, 2, 4]);
    },
  );

test("a slow upstream pull cannot block a completed result, and downstream head cancels the queue", async () => {
  const { queue, source } = Source.queue(1);
  const done = source.mapAsync(4, async (n) => n * 2).runWith(Sink.head());
  assert.equal(await queue.offer(5), "enqueued");
  assert.equal(await done, 10);
  assert.equal(await queue.offer(6), "closed");
});

test("backpressure holds producers until demand and complete drains accepted offers", async () => {
  const { source, queue } = Source.queue(1, "backpressure", 2);
  assert.equal(await queue.offer(1), "enqueued");
  const second = queue.offer(2),
    third = queue.offer(3);
  await assert.rejects(queue.offer(4), { code: "MAILBOX_FULL" });
  assert.equal(queue.pendingOffers, 2);
  queue.complete();
  assert.equal(await queue.offer(5), "closed");
  assert.deepEqual(await source.runCollect(), [1, 2, 3]);
  assert.deepEqual(await Promise.all([second, third]), [
    "enqueued",
    "enqueued",
  ]);
  await assert.rejects(source.runCollect(), /single consumer/);
});
test("queue overflow policies, pending failure and cancellation of zero capacity offers", async () => {
  for (const overflow of ["drop-head", "drop-new", "fail"]) {
    const { source, queue } = Source.queue(1, overflow);
    await queue.offer(1);
    if (overflow === "fail") {
      await assert.rejects(queue.offer(2), { code: "MAILBOX_FULL" });
      await assert.rejects(source.runCollect(), { code: "MAILBOX_FULL" });
    } else {
      assert.equal(
        await queue.offer(2),
        overflow === "drop-new" ? "dropped" : "enqueued",
      );
      queue.complete();
      assert.deepEqual(await source.runCollect(), [
        overflow === "drop-new" ? 1 : 2,
      ]);
    }
  }
  const { queue, source } = Source.queue(0, "backpressure", 2);
  const first = queue.offer(1),
    second = queue.offer(2);
  assert.deepEqual(await source.take(1).runCollect(), [1]);
  assert.deepEqual(await Promise.all([first, second]), ["enqueued", "closed"]);
  const failure = Source.queue(0);
  const waiting = failure.queue.offer(3);
  failure.queue.fail(new Error("producer"));
  await assert.rejects(waiting, /producer/);
});
test("async failure cancels earlier blocked work and recover emits a final element", async () => {
  let stopped = false;
  const result = await Source.range(1, 4)
    .mapAsync(2, async (n, signal) => {
      if (n === 2) throw Error("bad");
      await new Promise((resolve) =>
        signal.addEventListener(
          "abort",
          () => {
            stopped = true;
            resolve();
          },
          { once: true },
        ),
      );
      return n;
    })
    .recover((e) => e.message)
    .runCollect();
  assert.deepEqual(result, ["bad"]);
  assert(stopped);
});
test("external cancellation releases an idle pipeline and bounds outstanding actor asks", async (t) => {
  const { queue, source } = Source.queue(1);
  const ctrl = new AbortController();
  const task = source.runWith(Sink.ignore(), { signal: ctrl.signal });
  ctrl.abort();
  await assert.rejects(task, { name: "AbortError" });
  assert.equal(await queue.offer(1), "closed");
  const system = new ActorSystem("flow");
  t.after(() => system.terminate());
  const doubler = system.spawn(
    Behaviors.receiveMessage(({ n, to }) => {
      to.tell(2 * n);
    }),
    "double",
  );
  const flow = ActorFlow.ask(4, doubler, (n, to) => ({ n, to }), 1000);
  assert.deepEqual(
    await Source.range(1, 6).via(flow).runCollect(),
    [2, 4, 6, 8, 10, 12],
  );
  const silent = system.spawn(Behaviors.ignore(), "silent");
  await assert.rejects(
    Source.single(1)
      .via(ActorFlow.ask(1, silent, (n) => n, 10))
      .runCollect(),
    { code: "ASK_TIMEOUT" },
  );
});

test("take zero releases pending producers before the first pull", async () => {
  const { source, queue } = Source.queue(0);
  const offer = queue.offer(1);
  assert.deepEqual(
    await source
      .mapAsync(3, (n) => n)
      .take(0)
      .runCollect(),
    [],
  );
  assert.equal(await offer, "closed");
  assert.equal(queue.pendingOffers, 0);
  const another = Source.queue(0);
  const pending = another.queue.offer(2);
  const iterator = another.source.take(0)[Symbol.asyncIterator]();
  assert.equal((await iterator.next()).done, true);
  assert.equal(await pending, "closed");
});

test("composed flows throttle and stop cleanly after an iterator break", async () => {
  const seen = [];
  const flow = Flow.fromFunction((n) => n + 1).via(
    Flow.create().mapAsyncUnordered(1, async (n) => n * 3),
  );
  const stream = Source.range(0, 4).via(flow).throttle(1, 2);
  for await (const n of stream) {
    seen.push(n);
    if (n === 9) break;
  }
  assert.deepEqual(seen, [3, 6, 9]);
  await assert.rejects(Source.empty().runWith(Sink.head()), {
    code: "UNAVAILABLE",
  });
});
