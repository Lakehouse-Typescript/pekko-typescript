import {
  ActorSystem,
  ClusterSharding,
  EntityTypeKey,
  EventSourcedBehavior,
  PersistenceId,
  SqliteJournal,
} from "pekko-typescript";

const [nodeId, port, filename] = process.argv.slice(2);
const system = new ActorSystem(nodeId);
const journal = new SqliteJournal(filename);
const cluster = await ClusterSharding.connect(system, {
  nodeId,
  port: Number(port),
});
const key = new EntityTypeKey("account");
cluster.init(key, (entity) =>
  EventSourcedBehavior({
    journal,
    persistenceId: PersistenceId.of(key.name, entity.entityId),
    snapshotEvery: 3,
    emptyState: () => 0,
    eventHandler: (s, e) => s + e,
    commandHandler: (_, cmd, fx) =>
      (cmd.delta ? fx.persist(cmd.delta) : fx.none()).thenReply(
        cmd.replyTo,
        (balance) => ({
          balance,
          nodeId,
          entityId: entity.entityId,
          pid: process.pid,
        }),
      ),
  }),
);
await cluster.ready();
process.on("message", async (command) => {
  if (command === "leave") await cluster.close();
});
cluster.whenClosed.then(async () => {
  await system.terminate();
  journal.close();
  process.disconnect();
});
process.send("ready");
