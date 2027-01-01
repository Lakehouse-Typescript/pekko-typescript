# Pekko actor and stream patterns

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Features](FEATURES.md)

[State transitions](#state-transitions) · [Choose a supervision strategy](#choose-a-supervision-strategy) · [Recover an entity](#recover-an-entity) · [Process a stream](#process-a-stream)

Run `npm pack` to create a local archive. In a second project, run `npm install /path/to/pekko-typescript-0.1.0.tgz`. TypeScript projects can add `@types/node` as a development dependency.

## Run the demos

From the checkout, run `npm ci` and `npm run demo`. The [account example](examples/bank.ts) records three transactions in SQLite and recovers 925 cents in a fresh actor system.

Run `npm run demo:cluster` for the [cluster example](examples/cluster.mjs). Members use the package’s TCP protocol. After one member retires, the same entity reference adds another item to the basket.

## State transitions

A behavior describes how to handle the next message. Returning a new behavior changes state. Returning `Behaviors.same()` or finishing a handler with `void` keeps the current behavior. Returning `Behaviors.stopped()` shuts down the actor and its children.

## Choose a supervision strategy

Create per-actor mutable state inside `Behaviors.setup`. This gives every new incarnation fresh state. For a worker that reads from a service, a bounded backoff can protect that service while it recovers.

[Open the runnable example](README.md#more-examples)

The actor consumes the message that triggered the restart, then continues with the next queued message. Handle expected application errors with `StatusReply` and `askWithStatus`. See the [account example](examples/bank.ts) for a balance check before persistence.

## Recover an entity

Use a stable persistence ID for each entity. The command handler chooses a batch of events. The event handler computes the next state during both live processing and replay. Put customer-visible effects in `thenReply` or `thenRun` so they follow a successful write.

[Open the runnable example](README.md#more-examples)

`MemoryJournal` lives for the lifetime of its object. Use `SqliteJournal` for process restarts and same-host workers. For multiple hosts, supply a shared `Journal` with atomic compare-and-append. See [storage and operations](FEATURES.md#persistence).

## Export a page of events

Use `projectBatchByTag` for a bulk insert or a file writer. This example projects three payments into a map and records one checkpoint. The pair of persistence ID and sequence number identifies each payment across retries.

```ts
import { MemoryJournal, projectBatchByTag } from "pekko-typescript";

const journal = new MemoryJournal<bigint>();
journal.append("loan|1", 0, [10300n, 10300n, 10300n].map((event) => ({
  event, tags: ["paid"],
})));
const payments = new Map<string, bigint>();
const exportPage = () => projectBatchByTag(journal, "ledger", "paid", (page) => {
  for (const { persistenceId, sequenceNr, event } of page) {
    payments.set(`${persistenceId}:${sequenceNr}`, event);
  }
});

console.log(await exportPage()); // { processed: 3, offset: 3 }
console.log(await exportPage()); // { processed: 0, offset: 3 }
```

For a database, use a unique key on those two columns and await the transaction commit in the handler. Each call starts after the latest saved offset. If the sink commits and the process restarts before the checkpoint, the same keys make replay safe. Choose a page size with the optional fifth argument. From a built checkout, run `node scripts/benchmark-projections.mjs` to compare checkpoints per event and per page on SQLite.

## Process a stream

[Open the runnable example](README.md#more-examples)

`mapAsync` limits the number of in-flight elements and emits results in input order. `ActorFlow.ask` uses that same limit for request/reply protocols.

## Development

| Command | What it checks |
| --- | --- |
| `npm test` | Strict types, actor lifecycle, persistence, stream demand and real worker processes |
| `npm run test:coverage` | Local V8 coverage for the compiled library |
| `npm run test:reference` | Trace comparison with Apache Pekko 2.1.0 using Java 17+ and Maven |
| `npm run test:tls` | Two mutually authenticated TLS clients using temporary OpenSSL certificates |
| `npm run test:package` | Offline install of a fresh archive, public imports, consumer types and both examples |

The reference suite resolves Apache artifacts through Maven and writes its snapshots to a temporary directory. The default test suite runs locally using Node.js and loopback sockets.
