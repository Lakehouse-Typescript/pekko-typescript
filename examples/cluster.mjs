import {
  ActorSystem,
  ClusterSharding,
  EntityTypeKey,
  EventSourcedBehavior,
  MemoryJournal,
  PersistenceId,
  ShardCoordinator,
} from "pekko-typescript";

// Each member has its own system and TCP connection. This demo shares one in-process journal.
const server = await ShardCoordinator.listen();
const systems = [];
const journal = new MemoryJournal();
const key = new EntityTypeKey("basket");

async function member(nodeId) {
  const system = new ActorSystem(nodeId);
  systems.push(system);
  return ClusterSharding.connect(system, { ...server.address, nodeId });
}
function host(cluster) {
  cluster.init(key, (ctx) =>
    EventSourcedBehavior({
      persistenceId: PersistenceId.of(key.name, ctx.entityId),
      journal,
      emptyState: () => [],
      eventHandler: (items, fruit) => [...items, fruit],
      commandHandler: (_, cmd, fx) =>
        fx
          .persist(cmd.fruit)
          .thenReply(cmd.replyTo, (items) => ({ node: ctx.nodeId, items })),
    }),
  );
}
try {
  const client = await member("client");
  const a = await member("first");
  const b = await member("second");
  host(a);
  host(b);
  await Promise.all([a.ready(), b.ready()]);
  const basket = client.entityRefFor(key, "alice");
  const add = (fruit) => basket.ask((replyTo) => ({ fruit, replyTo }), 2000);
  const first = await add("apple");
  console.log(first);
  await (first.node === a.nodeId ? a : b).close();
  console.log(await add("pear"));
} finally {
  await Promise.all(systems.map((system) => system.terminate()));
  await server.close();
}
