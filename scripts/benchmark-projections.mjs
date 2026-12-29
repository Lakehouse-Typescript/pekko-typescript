import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  SqliteJournal,
  projectBatchByTag,
  projectByTag,
} from "pekko-typescript/persistence";

const directory = mkdtempSync(join(tmpdir(), "pekko-projections-"));
try {
  const journal = new SqliteJournal(join(directory, "journal.sqlite"));
  try {
    const entries = Array.from({ length: 256 }, (_, i) => ({
      event: { id: 9007199254740993n + BigInt(i), cents: 10300n },
      tags: ["paid"],
    }));
    journal.append("loan|1", 0, entries);
    let run = 0;
    async function measure(limit, batch) {
      const name = "export-" + ++run;
      let total = 0n;
      const accept = ({ event }) => {
        total += event.cents;
      };
      const start = performance.now();
      const result = batch
        ? await projectBatchByTag(
            journal,
            name,
            "paid",
            (rows) => rows.forEach(accept),
            limit,
          )
        : await projectByTag(journal, name, "paid", accept, limit);
      const ms = performance.now() - start;
      assert.equal(total, 10300n * BigInt(limit));
      assert.equal(result.processed, limit);
      assert.equal(journal.loadOffset(name), limit);
      return ms;
    }
    for (const size of [3, 256]) {
      const results = [[], []];
      for (let i = 0; i < 24; i++) {
        for (const mode of [i % 2, 1 - (i % 2)]) {
          const elapsed = await measure(size, mode);
          if (i >= 5) results[mode].push(elapsed);
        }
      }
      const [single, batch] = results.map(
        (sample) => sample.sort((a, b) => a - b)[Math.floor(sample.length / 2)],
      );
      console.log(
        size +
          " events, median per page: " +
          single.toFixed(3) +
          " ms per-event checkpoints, " +
          batch.toFixed(3) +
          " ms grouped (" +
          (single / batch).toFixed(2) +
          "x)",
      );
    }
  } finally {
    journal.close();
  }
} finally {
  rmSync(directory, { recursive: true, force: true });
}
