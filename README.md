# Pekko TypeScript - Typed actors, event sourcing and streams for Node.js

Build Node.js services around typed actors. Each actor handles messages and manages its own state. You can replay events to recover state, spread actors across a cluster and process streams with backpressure. This independent library follows [Apache Pekko Typed](https://pekko.apache.org/docs/pekko/current/typed/actors.html).

Node.js 22.15+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [Check an actor after a restart](#check-an-actor-after-a-restart) · [Features](https://github.com/Lakehouse-Typescript/pekko-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/pekko-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

Build from the repository root with `npm ci` and `npm run build`. Save this as `counter.mts` there, then run `node --experimental-strip-types counter.mts`.

The counter starts at zero. Send it an `add` message, then use `ask` to read the total. The actor replies with `7`.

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

The worker resets its counter on restart. That’s why it prints `first 1` and then `second 1`.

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

The first request adds two units. After the actor stops, the next request recovers those units from the journal and adds three more. You’ll see `2`, then `5`.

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

From the range 1–6, keep the even numbers, square them and group the results in pairs. The last batch has one item, `36`.

```ts
import { Flow, Source } from "pekko-typescript/stream";

const squares = Flow.create<number>()
  .filter(n => n % 2 === 0)
  .mapAsync(4, async n => n * n);

const batches = await Source.range(1, 6).via(squares).grouped(2).runCollect();
console.log(batches); // [[4, 16], [36]]
```

</details>

## Check an actor after a restart

Try the actor examples in [More examples](#more-examples). Record the state before stopping the actor, then read it again after replay. Compare that boundary with a [stream checkpoint](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/flink-streams.md).

## Run the example locally

From the repository root, install dependencies with `npm ci`. Run `npm run demo` to follow the [bank account](examples/bank.ts) through a restart. Compare the last balance with the recovered balance in cents.

## Install from source

Run these commands from the repository root to test the package in a temporary project. The final command prints `ActorSystem`, confirming that the installed package exports it.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { ActorSystem } from 'pekko-typescript'; console.log(ActorSystem.name)")
```
