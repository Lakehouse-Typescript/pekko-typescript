# Pekko TypeScript — Typed actors and streams

Build message-driven applications with typed actors, event sourcing, cluster sharding and backpressured streams. Each actor handles one message at a time. A supervisor can restart its behavior, and a journal can restore its state on another worker.

Node.js 22.15+ · [Quick start](#quick-start) · [Typed requests](#send-a-typed-request) · [Streams](#process-a-stream) · [Features](FEATURES.md) · [Bank example](examples/bank.ts) · [Cluster example](examples/cluster.mjs) · [Development](#development) · [License](#license)

This independent TypeScript implementation follows the [Apache Pekko Typed](https://pekko.apache.org/docs/pekko/current/typed/actors.html) programming model. The package uses ES modules and has zero runtime npm dependencies. Cluster members speak the package’s own TCP protocol. The JVM is used by the optional reference suite.

## Quick start

From the project directory, run the persistence and cluster examples.

```sh
npm ci
npm run demo
npm run demo:cluster
```

The first demo writes three transactions to a temporary SQLite database, closes the actor system, and recovers **925 cents** in a fresh system. The second demo sends requests through a TCP coordinator, retires the member that owns a basket and adds a second item through the same entity reference.

Run `npm pack` to create a local archive. In a second project, run `npm install /path/to/pekko-typescript-0.1.0.tgz`. TypeScript projects can add `@types/node` as a development dependency.

## Send a typed request

Save this as `counter.mts` and run `node --experimental-strip-types counter.mts`.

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

A behavior describes how to handle the next message. Returning a new behavior changes state. Returning `Behaviors.same()` or finishing a handler with `void` keeps the current behavior. Returning `Behaviors.stopped()` shuts down the actor and its children.

## Choose a supervision strategy

Create per-actor mutable state inside `Behaviors.setup`. This gives every new incarnation fresh state. For a worker that reads from a service, a bounded backoff can protect that service while it recovers.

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

The actor consumes the message that triggered the restart, then continues with the next queued message. Handle expected application errors with `StatusReply` and `askWithStatus`. See the [account example](examples/bank.ts) for a balance check before persistence.

## Recover an entity

Use a stable persistence ID for each entity. The command handler chooses a batch of events. The event handler computes the next state during both live processing and replay. Put customer-visible effects in `thenReply` or `thenRun` so they follow a successful write.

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

`MemoryJournal` lives for the lifetime of its object. Use `SqliteJournal` for process restarts and same-host workers. For multiple hosts, supply a shared `Journal` with atomic compare-and-append. See [storage and operations](FEATURES.md#persistence).

## Process a stream

```ts
import { Flow, Source } from "pekko-typescript/stream";

const squares = Flow.create<number>()
  .filter(n => n % 2 === 0)
  .mapAsync(4, async n => n * n);

const batches = await Source.range(1, 6).via(squares).grouped(2).runCollect();
console.log(batches); // [[4, 16], [36]]
```

`mapAsync` limits the number of in-flight elements and emits results in input order. `ActorFlow.ask` uses that same limit for request/reply protocols.

## Guides

[Persistent account](examples/bank.ts) · [Shard handoff](examples/cluster.mjs)

## Development

| Command | What it checks |
| --- | --- |
| `npm test` | Strict types, actor lifecycle, persistence, stream demand and real worker processes |
| `npm run test:coverage` | Local V8 coverage for the compiled library |
| `npm run test:reference` | Trace comparison with Apache Pekko 2.1.0 using Java 17+ and Maven |
| `npm run test:tls` | Two mutually authenticated TLS clients using temporary OpenSSL certificates |
| `npm run test:package` | Offline install of a fresh archive, public imports, consumer types and both examples |

The reference suite resolves Apache artifacts through Maven and writes its snapshots to a temporary directory. The default test suite runs locally using Node.js and loopback sockets.

## License

[Apache License 2.0](LICENSE)
