import {
  ActorSystem,
  type ActorRef,
  type Behavior,
  Behaviors,
  SupervisorStrategy,
  EventSourcedBehavior,
  DurableStateBehavior,
  MemoryJournal,
  projectBatchByTag,
  SqliteJournal,
  ClusterSharding,
  EntityTypeKey,
  type EntityRef,
  ServiceKey,
  Routers,
  ask,
  askWithStatus,
  type StatusReply,
  isPekkoError,
} from "pekko-typescript";
import { ActorTestKit } from "pekko-typescript/testkit";

type Request =
  { op: "get"; replyTo: ActorRef<number> } | { op: "add"; delta: number };
function counter(n: number): Behavior<Request> {
  return Behaviors.receive<Request>((ctx, cmd) => {
    if (cmd.op === "add") return counter(n + cmd.delta);
    cmd.replyTo.tell(n);
    ctx.timers.startSingleTimer("tick", { op: "add", delta: 1 }, 200);
    return Behaviors.same();
  });
}
export async function contracts() {
  const system = ActorSystem.create(counter(1), "typed");
  const worker = system.spawn(
    Behaviors.supervise(counter(0), SupervisorStrategy.restart()),
    "worker",
  );
  const a: number = await ask<Request, number>(
    worker,
    (replyTo) => ({ op: "get", replyTo }),
    200,
  );
  // @ts-expect-error The add command requires a delta.
  worker.tell({ op: "add" });
  await ask<Request, string>(
    worker,
    // @ts-expect-error The reply type must match the request.
    (replyTo) => ({ op: "get", replyTo }),
    200,
  );
  const service = ServiceKey.create<Request>("counter");
  system.receptionist.register(service, worker);
  const group = system.spawn(Routers.group(service), "pool");
  group.tell({ op: "add", delta: a });
  // @ts-expect-error The router preserves the protocol.
  group.tell(3);
  const sharding = new ClusterSharding(system);
  const key = EntityTypeKey.create<Request>("wallet");
  const journal = new MemoryJournal<number, number>();
  const summary = await projectBatchByTag(
    journal,
    "export",
    "count",
    (rows) => {
      for (const { event } of rows) event.toFixed();
      // @ts-expect-error Projection pages preserve journal order.
      rows.reverse();
    },
  );
  summary.offset.toFixed();
  const region = sharding.init(key, (entity) =>
    EventSourcedBehavior<Request, number, number>({
      journal,
      persistenceId: entity.entityId,
      emptyState: () => 0,
      eventHandler: (s, e) => s + e,
      commandHandler: (s, c, fx) =>
        c.op === "add"
          ? fx.persist(c.delta).thenRun((n) => {
              n.toFixed();
            })
          : fx.reply(c.replyTo, s),
    }),
  );
  const entity: EntityRef<Request> = region.entityRefFor("123");
  const result: number = await entity.ask<number>(
    (replyTo) => ({ op: "get", replyTo }),
    100,
  );
  // @ts-expect-error A sharded actor must keep the protocol from its key.
  entity.tell({ op: "add", delta: "one" });
  const db = new SqliteJournal<number, number>(":memory:");
  const ref = system.spawn(
    DurableStateBehavior<Request, number>({
      store: db,
      persistenceId: "durable",
      emptyState: () => 0,
      commandHandler: (s, c, fx) =>
        c.op === "add" ? fx.persist(s + c.delta) : fx.reply(c.replyTo, s),
    }),
    "durable",
  );
  ref.tell({ op: "add", delta: result });
  const kit = new ActorTestKit();
  const p = kit.createTestProbe<ActorRef<StatusReply<string>>>();
  const status: string = await askWithStatus<
    ActorRef<StatusReply<string>>,
    string
  >(p.ref, (to) => to, 100);
  if (isPekkoError(status, "CONFLICT")) throw status;
  await kit.shutdown();
  await system.terminate();
  db.close();
}
