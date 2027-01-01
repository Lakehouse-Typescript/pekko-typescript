# Feature guide

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Guide](GUIDE.md)

[Actors](#actors) · [Persistence](#persistence) · [Cluster sharding](#cluster-sharding) · [Streams](#streams) · [Verification](#verification)

Use the root entry point for application code or import individual modules. Durations use integer milliseconds. Each actor reference carries its message type, path and incarnation ID.

| Entry point | Main exports |
| --- | --- |
| `pekko-typescript/actor` | `ActorSystem`, `Behaviors`, `SupervisorStrategy`, `Routers`, `ServiceKey`, `ask`, `askWithStatus` |
| `pekko-typescript/persistence` | `EventSourcedBehavior`, `DurableStateBehavior`, `MemoryJournal`, `SqliteJournal`, `projectByTag`, `projectBatchByTag` |
| `pekko-typescript/cluster` | `ClusterSharding`, `ShardCoordinator`, `EntityTypeKey`, `EntityRef`, `shardId` |
| `pekko-typescript/stream` | `Source`, `Flow`, `Sink`, `ActorFlow`, `SourceQueue` |
| `pekko-typescript/testkit` | `ActorTestKit`, `ManualTime`, `TestProbe` |

## Actors

Use `new ActorSystem(name)` to spawn several independent actors. Use `ActorSystem.create(behavior, name)` for a typed guardian. Stopping the guardian terminates its tree. Local messages retain JavaScript object identity, so immutable records are a natural protocol choice.

- `ctx.spawn` and `ctx.spawnAnonymous` create children. The parent can stop a direct child. Each child finishes cleanup before the parent receives `PostStop`.
- `ctx.watch` delivers `Terminated`, or `ChildFailed` with the cause for a failed direct child. An unhandled termination fails the watcher. `ctx.watchWith` supplies a custom message and `ctx.unwatch` cancels observation.
- `ctx.ask`, `ctx.pipeToSelf` and `ctx.messageAdapter` process results on the actor’s mailbox. `ctx.signal` supports cancellation of an incarnation’s outstanding work. An async handler holds its mailbox until the returned promise settles. Use `pipeToSelf` to keep processing other messages while a task runs.
- `Behaviors.withStash(capacity, factory)` buffers selected messages. Return `stash.unstashAll(next)` to process them in arrival order before ordinary mail. Use `unstash(next, count, wrap)` to replay a subset.
- `ctx.timers` supports keyed single, fixed-delay and fixed-rate timers. Replacement, cancellation, restart and stop invalidate queued ticks. `setReceiveTimeout` resets on each ordinary message. `scheduleOnce` returns an independent cancellable.
- `system.receptionist.register`, `find` and `subscribe` use a typed service key. Group routers look up local registrations. Pool routers own a fixed set of children. Routing choices include round-robin, random, broadcast and a stable hash key.

### Delivery and supervision

The default mailbox is FIFO. Set `mailboxCapacity` and choose `drop-new`, `drop-oldest` or `reject` for overload. The last policy throws `MAILBOX_FULL` at a local sender. A dispatcher turn runs up to `throughput` steps, 64 by default. Each system also yields across chains of actor wakeups. Run CPU-intensive handlers in separate workers or processes.

| Strategy | After a failed message |
| --- | --- |
| Default or `stop()` | Terminate the actor and its children |
| `resume()` | Keep the current behavior and continue |
| `restart()` | Signal `PreRestart`, stop children by default and rerun the supervised behavior |
| `restartWithBackoff(min, max, jitter, options)` | Delay successive restarts exponentially and queue incoming work |

Pass a predicate as the third argument to `Behaviors.supervise` to handle specific failures. Nest strategies for different error types. `maxRestarts` and `withinMs` cap attempts. For setup failures choose a finite restart limit or a backoff. Immediate unlimited restart stops on a failed initialization. Backoff resets after a healthy interval of `(min + max) / 2` milliseconds by default. Set `resetBackoffAfterMs` to choose another interval.

`ask` accepts a timeout or `{ timeoutMs, signal, scheduler }`. The first reply wins. Timeout or cancellation ends the wait. The original command can still complete, so use an application command ID when retries must be idempotent. `askWithStatus` unwraps a successful value and rejects with the supplied error.

### Lifecycle and observability

Use `system.events.subscribe` for start, restart, stop, failure, dead-letter and unhandled-message events. `system.inspect()` returns state, queue depth and counts per actor. Use `isPekkoError(error, code)` from the root entry point to narrow library errors.

`system.stop(ref)` finishes the current handler and discards queued messages. `system.gracefulStop(ref)` closes admission and drains the mailbox. `system.whenIdle()` waits for currently scheduled work. Future timer ticks and external responses have their own lifetimes. `system.addShutdownTask` registers cleanup in reverse registration order. `terminate()` and asynchronous disposal wait for the actor tree.

## Persistence

The [event sourcing model](https://pekko.apache.org/docs/pekko/current/typed/persistence.html) separates decisions from state updates. Commands arrive serially after recovery. The handler receives the state, command, typed effect factory, actor context and sequence number.

- Choose `persist`, `persistAll`, `none`, `reply`, `stash`, `unstashAll`, `unhandled` or `stop`. Chain `thenRun`, `thenReply`, `thenUnstashAll` and `thenStop`.
- Keep the event handler deterministic and return immutable state. It validates every event in a batch before the journal writes any of them. Recovery verifies contiguous sequence numbers from the latest snapshot through the journal head.
- An append compares the expected sequence number in the same transaction as the batch. A missing entry or a hole in a tag array rejects the whole batch with `INVALID_ARGUMENT` before it consumes any offsets. A conflicting writer receives `CONFLICT` as the cause of `PERSIST_FAILED`. Restart the behavior to refresh state. An ambiguous write requires a fresh recovery.
- `snapshotWhen` sees the updated state for each event until the first match. The snapshot contains the final batch state. `snapshotEvery` uses count-based retention. `keepSnapshots` defaults to two intervals. `deleteEventsOnSnapshot` enables history pruning at the retention boundary. Keep history for projections that replay from offset zero.
- `onSignal` receives lifecycle, recovery, snapshot and write results. An unsuccessful snapshot leaves the committed journal available for replay. Completion callbacks run after persistence and snapshot handling.
- `DurableStateBehavior` stores a current value and revision. The delete effect restores the empty state and advances the revision.
- `eventsByPersistenceId` uses inclusive sequence bounds. `eventsByTag` uses an exclusive global offset and a page size. Both projection helpers check the page size, tag membership and strictly increasing offsets before delivery. Gaps between offsets are valid because other tags share the journal.
- `projectByTag` saves each offset after its handler completes. [`projectBatchByTag`](GUIDE.md#export-a-page-of-events) calls the handler once per nonempty page and saves the last offset after the handler resolves. Both read up to 100 events by default and return `{ processed, offset }`. Use one active consumer per projection name and make external effects idempotent for at-least-once delivery.

Both journals copy values through Node’s V8 serializer. Store data records and stable IDs. Keep live actor references in commands. SQLite uses WAL, full synchronous commits, a five-second busy timeout and synchronous Node SQLite calls. Place its database on a local filesystem shared by the worker processes. For high write volume or several hosts, implement the asynchronous journal interfaces against a shared transactional store.

`MemoryJournal` indexes each tag in global offset order. A page read searches only the requested tag. The index stores a reference per distinct tag on each event and releases it when retention prunes that event. After building, run `node --expose-gc scripts/benchmark-tags.mjs` to measure writes, heap usage and page reads. Add `--unique` to measure a different tag per event.

## Cluster sharding

`new ClusterSharding(system)` hosts entities locally. For a network, start `ShardCoordinator.listen()`, connect each system using `ClusterSharding.connect(system, { ...server.address, nodeId })`, and call `init` on members that host a given type. Other members use `entityRefFor` as proxies. Use `await cluster.ready()` after registration to wait for outstanding handoffs. The [cluster example](examples/cluster.mjs) shows the complete flow.

The coordinator assigns entities using [Pekko’s default shard ID calculation](https://pekko.apache.org/docs/pekko/current/typed/cluster-sharding.html) and selects owners by rendezvous hashing. The coordinator defaults to 100 shards, a loopback listener and an ephemeral port. Set a fixed port for separate processes. A member publishes a distinct node ID on each live connection. `members`, `localEntities()`, `server.inspect()` and event subscriptions expose placement and handoffs.

- Use `entity.passivate()`, `region.passivateLocal(id)` or `idleTimeoutMs` to release state. A passivating entity drains its mailbox while its region buffers new messages for the next incarnation. `stopMessage` provides a final protocol message.
- `cluster.singleton` reserves the entity ID `singleton` for a dedicated type. Use the same type key and protocol on every host.
- During graceful leave or rebalance, the coordinator buffers incoming messages, asks the old owner to drain the shard, and releases the buffer after acknowledgement. Close members before the coordinator for orderly shutdown.
- A single coordinator owns routing and membership. Losing it closes the connected regions. Recreate the coordinator and reconnect systems to resume. Heartbeats detect lost members. At-most-once delivery allows in-flight requests to time out during an abrupt failure. For network partitions use a shared store with writer fencing and idempotent application commands.
- The native protocol uses length-prefixed JSON with tagged values and a 4 MiB frame limit. It carries records, arrays, dates, maps, sets, bigints, byte arrays, errors, local actor references and entity references. Use mutually authenticated Node TLS options on a trusted network across machines. The default plain TCP listener is intended for trusted local processes.

## Streams

Sources are lazy async iterables. Supply a generator factory to `Source.from` for repeatable runs. Use `map`, `filter`, `mapConcat`, `grouped`, `drop`, `take`, `concat`, `scan`, `throttle` and `recover` to shape the stream. `Flow` holds reusable transformations. Sinks support collection, head, folding, iteration and draining.

`mapAsync` retains input order. `mapAsyncUnordered` emits in completion order. Both bound work, count completed results waiting for downstream demand, and omit nullish async results. Callbacks receive an abort signal for cancellation. Pass `{ signal }` to a run method for external cancellation.

`Source.queue(capacity)` returns a single-consumer source and a producer queue. Await `queue.offer(item)` for admission. The default policy applies backpressure with one pending offer. Other policies are `drop-new`, `drop-head` and `fail`. Complete to drain accepted work, or fail to release pending producers with an error.

## Verification

`ActorTestKit` supplies an actor system with manual time, message probes and an `advance(ms)` helper that drains scheduled work around each clock change. Probe assertion deadlines use real time.

The optional Java reference program runs the same deterministic command sequence against Apache Pekko 2.1.0 and the TypeScript runtime. It compares setup and lifecycle signals, stop, resume, restart, state transitions, snapshot predicates, post-commit effects and 306 shard IDs including Unicode and signed integer overflow cases. Local integration tests exercise the package’s transport, worker loss, SQLite recovery, projections, backpressure and graceful handoff.

