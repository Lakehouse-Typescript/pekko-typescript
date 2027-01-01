// Run `npm run demo` from the repository root.

import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  ActorSystem,
  EventSourcedBehavior,
  SqliteJournal,
  StatusReply,
  askWithStatus,
  type ActorRef,
  type Behavior,
} from "pekko-typescript";

type Command = {
  cents: number;
  replyTo: ActorRef<StatusReply<number>>;
};

function account(journal: SqliteJournal<number, number>): Behavior<Command> {
  return EventSourcedBehavior<Command, number, number>({
    persistenceId: "account|42",
    journal,
    emptyState: () => 0,
    eventHandler: (balance, delta) => balance + delta,
    snapshotEvery: 2,
    commandHandler: (balance, { cents, replyTo }, effect) => {
      if (
        !Number.isSafeInteger(cents) ||
        !Number.isSafeInteger(balance + cents) ||
        balance + cents < 0
      )
        return effect.reply(
          replyTo,
          StatusReply.error(new Error("Check the amount and available funds")),
        );
      if (cents === 0)
        return effect.reply(replyTo, StatusReply.success(balance));
      return effect
        .persist(cents)
        .thenReply(replyTo, (updated) => StatusReply.success(updated));
    },
  });
}

async function session(filename: string, amounts: number[]) {
  const journal = new SqliteJournal<number, number>(filename);
  const system = new ActorSystem("bank");
  try {
    const ref = system.spawn(account(journal), "account");
    for (const cents of amounts) {
      const balance = await askWithStatus<Command, number>(
        ref,
        (replyTo) => ({ cents, replyTo }),
        2000,
      );
      console.log(
        cents === 0 ? "Recovered balance" : "Balance",
        balance,
        "cents",
      );
    }
  } finally {
    await system.terminate();
    journal.close();
  }
}
const directory = mkdtempSync(join(tmpdir(), "accounts-"));
try {
  const file = join(directory, "bank.sqlite");
  await session(file, [1200, -300, 25]);
  await session(file, [0]);
} finally {
  rmSync(directory, { recursive: true, force: true });
}
