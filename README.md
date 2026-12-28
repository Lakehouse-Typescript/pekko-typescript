# Pekko TypeScript — Typed actors, event sourcing and streams

Build message-driven Node.js applications with typed actors, cluster sharding and backpressured streams. This independent library follows [Apache Pekko Typed](https://pekko.apache.org/docs/pekko/current/typed/actors.html).

Node.js 22.15+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/pekko-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/pekko-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

From the checkout, run `npm ci` and `npm run build`. Save `counter.mts` below and run `node --experimental-strip-types counter.mts`. The actor replies with `7`.

```ts
import { ActorSystem, Behaviors, ask, type ActorRef, type Behavior } from "pekko-typescript";

type Command =
  | { type: "add"; amount: number }
  | { type: "read"; replyTo: ActorRef<number> };

function counter(value: number): Behavior<Command> {
  return Behaviors.receiveMessage<Command>(message => {
    if (message.type === "add") return counter(value + message.amount);
    message.replyTo.tell(value);
    return Behaviors.same();
  });
}

const system = ActorSystem.create(counter(0), "shop");
try {
  system.tell({ type: "add", amount: 7 });
  const total = await ask<Command, number>(
    system,
    replyTo => ({ type: "read", replyTo }),
    1000,
  );
  console.log(total); // 7
} finally {
  await system.terminate();
}
```

## More examples

[Actor and stream guide](GUIDE.md) · [Persistent account](examples/bank.ts) · [Shard handoff](examples/cluster.mjs)

<details>
<summary>Choose a supervision strategy</summary>

```ts
import { ActorSystem, Behaviors, SupervisorStrategy } from "pekko-typescript";

const system = new ActorSystem("workers");
const worker = system.spawn(
  Behaviors.supervise(
    Behaviors.setup<string>(() => {
      let count = 0;
      return Behaviors.receiveMessage<string>(value => {
        if (value === "fail") throw new Error("retry with fresh state");
        console.log(value, ++count);
      });
    }),
    SupervisorStrategy.restartWithBackoff(10, 500, 0.1, {
      maxRestarts: 5, withinMs: 30_000,
    }),
  ),
  "reader",
);

worker.tell("first");
worker.tell("fail");
worker.tell("second");
await system.gracefulStop(worker);
await system.terminate();
```

</details>

<details>
<summary>Recover an entity</summary>

```ts
import {
  ActorSystem, ClusterSharding, EntityTypeKey, EventSourcedBehavior,
  MemoryJournal, PersistenceId, type ActorRef,
} from "pekko-typescript";

type Add = { units: number; replyTo: ActorRef<number> };
const system = new ActorSystem("warehouse");
const sharding = new ClusterSharding(system);
const key = EntityTypeKey.create<Add>("stock");
const journal = new MemoryJournal<number, number>();

try {
  const region = sharding.init(key, entity =>
    EventSourcedBehavior<Add, number, number>({
      persistenceId: PersistenceId.of(key.name, entity.entityId),
      journal,
      emptyState: () => 0,
      commandHandler: (_, cmd, fx) =>
        fx.persist(cmd.units).thenReply(cmd.replyTo, state => state),
      eventHandler: (state, units) => state + units,
      snapshotEvery: 100,
    }),
  );
  const stock = region.entityRefFor("sku-7");
  const add = (units: number) =>
    stock.ask<number>(replyTo => ({ units, replyTo }), 1000);
  console.log(await add(2)); // 2
  await region.passivateLocal("sku-7");
  console.log(await add(3)); // 5
} finally {
  await system.terminate();
}
```

</details>

<details>
<summary>Process a stream</summary>

```ts
import { Flow, Source } from "pekko-typescript/stream";

const squares = Flow.create<number>()
  .filter(n => n % 2 === 0)
  .mapAsync(4, async n => n * n);

const batches = await Source.range(1, 6).via(squares).grouped(2).runCollect();
console.log(batches); // [[4, 16], [36]]
```

</details>
