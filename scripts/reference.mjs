import { execFileSync } from "node:child_process";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { tmpdir } from "node:os";
import {
  ActorSystem,
  Behaviors as B,
  SupervisorStrategy as S,
  MemoryJournal,
  EventSourcedBehavior,
} from "pekko-typescript";
import { shardId } from "../dist/cluster/hash.js";

const inputs = Array.from({ length: 160 }, (_, i) =>
  i % 13 === 4 ? "fail" : String(((i * 251) % 53) - 23),
).concat("stop");
const ids = [
  "abc",
  "e\u0301",
  "é",
  "polygenelubricants",
  "🍉",
  "customer:42",
  ...Array.from({ length: 300 }, (_, i) => "東京/" + i * 577),
];
const trace = [];
function counter(n) {
  return B.receive(
    (_, message) => {
      if (message === "fail") throw Error("fail");
      if (message === "stop") return B.stopped();
      const total = n + Number(message);
      trace.push("n=" + total);
      return counter(total);
    },
    (_, sig) => {
      trace.push(sig.type === "PreRestart" ? "restart" : "stop");
    },
  );
}
for (const strategy of [S.restart(), S.resume(), S.stop()]) {
  const system = ActorSystem.create(
    B.supervise(
      B.setup(() => {
        trace.push("setup");
        return counter(0);
      }),
      strategy,
    ),
    "counter",
  );
  for (const msg of inputs) system.tell(msg);
  await system.whenTerminated;
}
const ledger = ActorSystem.create(
  EventSourcedBehavior({
    persistenceId: "ledger",
    journal: new MemoryJournal(),
    emptyState: () => 0,
    eventHandler: (s, e) => s + e,
    commandHandler: (_, batch, fx) =>
      batch.length
        ? fx.persistAll(batch).thenRun((s) => {
            trace.push("committed=" + s);
          })
        : fx.stop(),
    snapshotWhen: (s, _, n) => {
      trace.push("check=" + n + "/" + s);
      return s === 5;
    },
    onSignal: (s, signal) => {
      if (signal.type === "RecoveryCompleted") trace.push("recovered=" + s);
      if (signal.type === "SnapshotCompleted") trace.push("snapshot=" + s);
    },
  }),
  "ledger",
);
for (const batch of [[2, 3, 4], [-2], []]) ledger.tell(batch);
await ledger.whenTerminated;
for (const id of ids) trace.push("shard=" + shardId(id, 101));

const cwd = mkdtempSync(join(tmpdir(), "pekko-reference-"));
try {
  const source = fileURLToPath(new URL("./reference/", import.meta.url));
  const classpath = join(cwd, "classpath.txt");
  execFileSync(
    "mvn",
    [
      "-B",
      "-q",
      "-f",
      join(source, "pom.xml"),
      "org.apache.maven.plugins:maven-dependency-plugin:3.9.0:build-classpath",
      "-Dmdep.outputFile=" + classpath,
    ],
    { cwd, timeout: 180000 },
  );
  const output = execFileSync(
    "java",
    [
      "--class-path",
      readFileSync(classpath, "utf8").trim(),
      join(source, "Reference.java"),
      inputs.join(","),
      ...ids,
    ],
    { cwd, encoding: "utf8", timeout: 90000 },
  );
  const expected = output
    .split(/\r?\n/)
    .filter((line) => line.startsWith("TRACE "))
    .map((line) => line.slice(6));
  assert.deepEqual(trace, expected);
  console.log(
    "Matched " +
      trace.length +
      " observations against Apache Pekko 2.1.0, including " +
      ids.length +
      " shard IDs.",
  );
} finally {
  rmSync(cwd, { recursive: true, force: true });
}
