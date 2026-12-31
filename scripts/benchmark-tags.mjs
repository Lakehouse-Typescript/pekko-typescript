import assert from "node:assert/strict";
import { MemoryJournal } from "pekko-typescript/persistence";

const unique = process.argv.includes("--unique");

function load(ids) {
  const journal = new MemoryJournal();
  for (let id = 0; id < ids; id++) {
    const batch = [];
    for (let i = 0; i < 10; i++) {
      const event = id * 10 + i;
      const tags = unique ? ["id" + event] : ["all"];
      if (!unique && event % 100 === 3) {
        tags.unshift("sparse");
      }
      batch.push({ event, tags });
    }
    journal.append("i" + id, 0, batch);
  }
  return journal;
}

function read(journal, tag, pages) {
  let count = 0;
  const start = performance.now();
  for (let i = 0; i < pages; i++) {
    count += journal.eventsByTag(tag, i * 1000, 100).length;
  }
  return { count, ms: performance.now() - start };
}

function heap() {
  global.gc();
  global.gc();
  return process.memoryUsage().heapUsed / 2 ** 20;
}

function warmup() {
  const journal = load(1500);
  for (const tag of ["all", "sparse", "missing"]) {
    read(journal, tag, 15);
  }
}

assert.ok(global.gc, "Run with node --expose-gc scripts/benchmark-tags.mjs");
warmup();
const before = heap();
const start = performance.now();
const journal = load(10000);
const writeMs = performance.now() - start;
const heapMiB = heap() - before;
console.log({ events: 100000, unique, writeMs, heapMiB });
if (unique) {
  assert.equal(journal.eventsByTag("id345")[0].event, 345);
} else {
  for (const [tag, expected] of Object.entries({
    sparse: 9550,
    all: 10000,
    missing: 0,
  })) {
    read(journal, tag, 5);
    const { count, ms } = read(journal, tag, 100);
    assert.equal(count, expected);
    console.log({ tag, pages: 100, count, ms });
  }
}
