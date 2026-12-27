import { strict as assert } from "node:assert";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  ActorSystem,
  Behaviors,
  ClusterSharding,
  EntityTypeKey,
  ShardCoordinator,
} from "pekko-typescript";

const cwd = mkdtempSync(join(tmpdir(), "pekko-tls-"));
function certificate(name) {
  execFileSync(
    "openssl",
    [
      "req",
      "-x509",
      "-nodes",
      "-newkey",
      "ec",
      "-pkeyopt",
      "ec_paramgen_curve:prime256v1",
      "-days",
      "1",
      "-subj",
      "/CN=" + name,
      "-addext",
      "subjectAltName=DNS:localhost,IP:127.0.0.1",
      "-keyout",
      name + ".key",
      "-out",
      name + ".pem",
    ],
    { cwd, stdio: ["ignore", "ignore", "pipe"] },
  );
  return {
    key: readFileSync(join(cwd, name + ".key")),
    cert: readFileSync(join(cwd, name + ".pem")),
  };
}
try {
  const server = certificate("coordinator");
  const client = certificate("member");
  const tls = {
    ...client,
    ca: server.cert,
    servername: "localhost",
    rejectUnauthorized: true,
  };
  const coordinator = await ShardCoordinator.listen({
    tls: {
      ...server,
      ca: client.cert,
      requestCert: true,
      rejectUnauthorized: true,
    },
  });
  const a = new ActorSystem("orders"),
    b = new ActorSystem("client");
  try {
    const worker = await ClusterSharding.connect(a, {
      ...coordinator.address,
      nodeId: a.name,
      tls,
    });
    const proxy = await ClusterSharding.connect(b, {
      ...coordinator.address,
      nodeId: b.name,
      tls,
    });
    const key = new EntityTypeKey("orders");
    worker.init(key, (entity) =>
      Behaviors.receiveMessage((replyTo) => {
        replyTo.tell([entity.nodeId, entity.entityId]);
      }),
    );
    await worker.ready();
    const result = await proxy
      .entityRefFor(key, "order-7")
      .ask((replyTo) => replyTo, 2000);
    assert.deepEqual(result, ["orders", "order-7"]);
    console.log(
      "Verified a request and reply across two mutually authenticated TLS connections.",
    );
  } finally {
    await Promise.all([a.terminate(), b.terminate()]);
    await coordinator.close();
  }
} finally {
  rmSync(cwd, { recursive: true, force: true });
}
