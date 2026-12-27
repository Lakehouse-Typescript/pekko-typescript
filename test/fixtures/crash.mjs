import {
  ActorSystem,
  EventSourcedBehavior,
  SqliteJournal,
  ask,
} from "pekko-typescript";
const system = new ActorSystem("writer");
const journal = new SqliteJournal(process.argv[2]);
const actor = system.spawn(
  EventSourcedBehavior({
    persistenceId: "wallet",
    journal,
    snapshotEvery: 2,
    emptyState: () => 0,
    eventHandler: (s, e) => s + e,
    commandHandler: (_, cmd, effect) =>
      effect.persist(cmd.delta).thenReply(cmd.to, (s) => s),
  }),
  "wallet",
);
for (const delta of [2, 3, 4]) await ask(actor, (to) => ({ delta, to }), 1000);
process.kill(process.pid, "SIGKILL");
