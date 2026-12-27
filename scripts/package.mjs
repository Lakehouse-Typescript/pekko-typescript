import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import {
  copyFileSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

const cwd = mkdtempSync(join(tmpdir(), "pekko-consumer-"));
const run = (program, args) =>
  execFileSync(program, args, { cwd, encoding: "utf8", timeout: 60000 });
try {
  const manifest = JSON.parse(readFileSync("package.json", "utf8"));
  const [archive] = JSON.parse(
    execFileSync("npm", ["pack", "--json", "--pack-destination", cwd], {
      encoding: "utf8",
    }),
  );
  const contents = new Set(archive.files.map((file) => file.path));
  for (const required of [
    "README.md",
    "FEATURES.md",
    "LICENSE",
    "examples/bank.ts",
    "examples/cluster.mjs",
  ])
    assert(contents.has(required), required);
  for (const exported of Object.values(manifest.exports)) {
    for (const file of typeof exported === "string"
      ? [exported]
      : Object.values(exported))
      assert(contents.has(file.slice(2)), file);
  }
  for (const file of contents)
    assert(!/^(src|test|scripts|node_modules)\//.test(file), file);
  writeFileSync(
    join(cwd, "package.json"),
    JSON.stringify({ private: true, type: "module" }),
  );
  run("npm", [
    "install",
    "--offline",
    "--ignore-scripts",
    "--no-audit",
    "--no-fund",
    "./" + archive.filename,
  ]);
  for (const path of [
    "test/contracts.ts",
    "examples/bank.ts",
    "examples/cluster.mjs",
  ])
    copyFileSync(path, join(cwd, path.split("/").at(-1)));
  const snippets = [
    ...readFileSync("README.md", "utf8").matchAll(/```ts\n([\s\S]+?)```/g),
  ];
  assert.equal(snippets.length, 4);
  for (const [i, snippet] of snippets.entries())
    writeFileSync(join(cwd, "readme-" + i + ".mts"), snippet[1]);
  writeFileSync(
    join(cwd, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        target: "ES2023",
        module: "NodeNext",
        strict: true,
        noEmit: true,
        types: ["node"],
        typeRoots: [resolve("node_modules/@types")],
      },
    }),
  );
  run(resolve("node_modules/.bin/tsc"), ["-p", "tsconfig.json"]);
  for (const name of Object.keys(manifest.exports).filter(
    (n) => !n.endsWith(".json"),
  )) {
    const entry = manifest.name + name.slice(1);
    run(process.execPath, [
      "--input-type=module",
      "-e",
      "await import(" + JSON.stringify(entry) + ")",
    ]);
  }
  const expected = [/^7\s*$/, /first 1\s+second 1/, /^2\s+5\s*$/, /4, 16.*36/];
  for (const [i, pattern] of expected.entries()) {
    assert.match(
      run(process.execPath, [
        "--experimental-strip-types",
        "readme-" + i + ".mts",
      ]),
      pattern,
    );
  }
  const balances = run(process.execPath, [
    "--experimental-strip-types",
    "bank.ts",
  ]);
  assert.match(balances, /Recovered balance 925 cents/);
  const cluster = run(process.execPath, ["cluster.mjs"]);
  assert.match(cluster, /apple.*pear/);
  console.log(
    "Installed and verified " +
      archive.filename +
      " (" +
      archive.size +
      " bytes).",
  );
} finally {
  rmSync(cwd, { recursive: true, force: true });
}
