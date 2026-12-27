import { randomUUID } from "node:crypto";
import { createConnection } from "node:net";
import { connect as connectTls, type ConnectionOptions } from "node:tls";
import { EventStream, type ActorRuntime } from "../actor/index.js";
import { check, duration, integer, nonempty, PekkoError } from "../errors.js";
import { Codec } from "./codec.js";
import { Link, type Frame, type Member } from "./protocol.js";
import {
  EntityRef,
  EntityTypeKey,
  Region,
  type EntityFactory,
  type EntityOptions,
  type RegionRuntime,
  type ShardRegion,
} from "./region.js";

export interface LocalShardingOptions {
  nodeId?: string;
  numberOfShards?: number;
}
export interface ClusterOptions {
  nodeId: string;
  host?: string;
  port: number;
  connectTimeoutMs?: number;
  closeTimeoutMs?: number;
  tls?: ConnectionOptions;
}
export type ClusterEvent =
  | { type: "Membership"; members: readonly Member[] }
  | { type: "Error"; cause: unknown }
  | { type: "Disconnected"; graceful: boolean };
interface Barrier {
  resolve: () => void;
  reject: (cause: unknown) => void;
}

export class ClusterSharding {
  readonly events = new EventStream<ClusterEvent>();
  readonly nodeId: string;
  readonly whenClosed: Promise<void>;
  private finish!: () => void;
  private readonly regions = new Map<string, RegionRuntime>();
  private readonly barriers = new Map<string, Barrier>();
  private readonly removeHook: () => void;
  private shards: number;
  private membership: Member[] = [];
  private transport: Link | undefined;
  private codec: Codec | undefined;
  private heartbeat: NodeJS.Timeout | undefined;
  private closeTimeout = 10000;
  private closing = false;
  private graceful = false;
  private disconnected = false;
  constructor(
    private system: ActorRuntime,
    options: LocalShardingOptions = {},
  ) {
    this.nodeId = nonempty(options.nodeId ?? system.name, "nodeId");
    this.shards = integer(
      options.numberOfShards ?? 100,
      "numberOfShards",
      1,
      2147483647,
    );
    this.whenClosed = new Promise((resolve) => {
      this.finish = resolve;
    });
    this.removeHook = system.addShutdownTask(() => this.close());
  }
  get numberOfShards() {
    return this.shards;
  }
  get members(): readonly Member[] {
    return this.transport
      ? structuredClone(this.membership)
      : this.disconnected
        ? []
        : [
            {
              id: this.nodeId,
              types: [...this.regions.keys()],
              leaving: this.closing,
            },
          ];
  }
  static async connect(system: ActorRuntime, options: ClusterOptions) {
    const port = integer(options.port, "port", 1, 65535);
    const host = options.host ?? "127.0.0.1";
    const timeout = duration(
      options.connectTimeoutMs ?? 5000,
      "connectTimeoutMs",
      1,
    );
    const closeTimeout = duration(
      options.closeTimeoutMs ?? 10000,
      "closeTimeoutMs",
      1,
    );
    nonempty(options.nodeId, "nodeId");
    const cluster = new ClusterSharding(system, { nodeId: options.nodeId });
    cluster.closeTimeout = closeTimeout;
    try {
      await new Promise<void>((resolve, reject) => {
        const socket = options.tls
          ? connectTls({ ...options.tls, port, host })
          : createConnection({ port, host });
        const timer = setTimeout(
          () =>
            link.destroy(
              new PekkoError("UNAVAILABLE", "Cluster join timed out"),
            ),
          timeout,
        );
        const link = new Link(
          socket,
          (frame) => {
            if (frame.op === "error" && frame.fatal) {
              link.destroy(new PekkoError("UNAVAILABLE", frame.detail));
              return;
            }
            if (!cluster.codec) {
              check(frame.op === "welcome", "Expected cluster welcome");
              cluster.shards = frame.shards;
              cluster.codec = new Codec(
                frame.session,
                (address, value) => {
                  link.send({
                    op: "ref",
                    session: address.session,
                    uid: address.uid,
                    body: cluster.codec!.encode(value),
                  });
                },
                (name, id) =>
                  cluster.entityRefFor(new EntityTypeKey<unknown>(name), id),
              );
              cluster.heartbeat = setInterval(() => {
                if (Date.now() - link.lastSeen > frame.heartbeatMs * 4)
                  link.destroy(
                    new PekkoError(
                      "UNAVAILABLE",
                      "Coordinator heartbeat expired",
                    ),
                  );
              }, frame.heartbeatMs);
              cluster.heartbeat.unref();
            } else {
              cluster.receive(frame);
              // Joining must remain possible while an existing owner is still draining.
              if (frame.op === "members") {
                clearTimeout(timer);
                resolve();
              }
            }
          },
          (cause) => {
            clearTimeout(timer);
            reject(
              cause ??
                new PekkoError(
                  "UNAVAILABLE",
                  "Cluster connection closed during join",
                ),
            );
            void cluster.disconnect(cause);
          },
        );
        cluster.transport = link;
        link.send({ op: "join", version: 1, node: cluster.nodeId });
      });
      return cluster;
    } catch (cause) {
      cluster.transport?.destroy();
      await cluster.disconnect();
      throw cause;
    }
  }
  private report(cause: unknown) {
    this.events.publish({ type: "Error", cause });
  }
  private receive(frame: Frame) {
    switch (frame.op) {
      case "ping":
        this.transport!.send({ op: "pong" });
        break;
      case "members":
        this.membership = frame.members;
        this.events.publish({ type: "Membership", members: this.members });
        break;
      case "route":
        try {
          const region = this.regions.get(frame.type);
          check(region, "Unexpected entity type");
          region.deliver(frame.id, this.codec!.decode(frame.body));
        } catch (cause) {
          this.report(cause);
        }
        break;
      case "ref":
        try {
          this.codec!.deliver(frame.uid, frame.body);
        } catch (cause) {
          this.report(cause);
        }
        break;
      case "retire": {
        const region = this.regions.get(frame.type);
        check(region, "Unexpected entity type");
        void region
          .drain(frame.shard)
          .then(() => {
            if (!this.disconnected)
              this.transport!.send({ ...frame, op: "retired" });
          })
          .catch((cause) => {
            this.report(cause);
            this.transport!.destroy();
          });
        break;
      }
      case "ready":
        this.barriers.get(frame.id)?.resolve();
        break;
      case "left":
        this.graceful = true;
        this.transport!.end();
        break;
      case "error":
        this.report(new PekkoError("UNAVAILABLE", frame.detail));
        break;
      default:
        throw new PekkoError(
          "PROTOCOL_ERROR",
          "Unexpected coordinator message",
        );
    }
  }
  private ensureOpen() {
    if (this.closing) throw new PekkoError("CLOSED", "Sharding is closing");
  }
  /** Wait until all previous registrations and outstanding shard handoffs have settled. */
  async ready(timeoutMs = 10000): Promise<void> {
    this.ensureOpen();
    if (!this.transport) return;
    const id = randomUUID();
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(
        () =>
          reject(new PekkoError("UNAVAILABLE", "Cluster handoff timed out")),
        duration(timeoutMs, "timeoutMs", 1),
      );
      this.barriers.set(id, {
        resolve: () => {
          clearTimeout(timer);
          resolve();
        },
        reject: (cause) => {
          clearTimeout(timer);
          reject(cause);
        },
      });
      try {
        this.transport!.send({ op: "barrier", id });
      } catch (cause) {
        clearTimeout(timer);
        reject(cause);
      }
    }).finally(() => {
      this.barriers.delete(id);
    });
  }
  init<T>(
    key: EntityTypeKey<T>,
    factory: EntityFactory<T>,
    options: EntityOptions<T> = {},
  ): ShardRegion<T> {
    this.ensureOpen();
    if (this.regions.has(key.name))
      throw new PekkoError("NAME_TAKEN", "Already hosting " + key.name);
    const region = new Region(
      this.system,
      this.nodeId,
      this.shards,
      key,
      factory,
      options,
      (id) => this.entityRefFor(key, id),
    );
    this.transport?.send({ op: "host", type: key.name });
    this.regions.set(key.name, region);
    return region;
  }
  singleton<T>(
    key: EntityTypeKey<T>,
    factory: EntityFactory<T>,
    options: EntityOptions<T> = {},
  ): EntityRef<T> {
    return this.init(key, factory, options).entityRefFor("singleton");
  }
  entityRefFor<T>(key: EntityTypeKey<T>, id: string): EntityRef<T> {
    return new EntityRef(key, id, (message) => {
      this.ensureOpen();
      check(message != null, "A sharded message must be defined");
      if (this.transport) {
        this.transport.send({
          op: "route",
          type: key.name,
          id,
          body: this.codec!.encode(message),
        });
      } else {
        const region = this.regions.get(key.name);
        if (!region)
          throw new PekkoError("UNAVAILABLE", "No host for " + key.name);
        region.deliver(id, message);
      }
    });
  }
  localEntities() {
    return [...this.regions].map(([type, r]) => ({
      type,
      ids: r.localEntityIds(),
    }));
  }
  private async disconnect(cause?: unknown) {
    if (this.disconnected) return this.whenClosed;
    this.closing = true;
    this.disconnected = true;
    clearInterval(this.heartbeat);
    this.removeHook();
    if (cause) this.report(cause);
    for (const barrier of this.barriers.values())
      barrier.reject(new PekkoError("CLOSED", "Cluster connection closed"));
    this.barriers.clear();
    this.codec?.clear();
    this.membership = [];
    try {
      await Promise.all(
        [...this.regions.values()].map((region) => region.drain()),
      );
    } catch (error) {
      this.report(error);
    }
    this.events.publish({ type: "Disconnected", graceful: this.graceful });
    this.finish();
  }
  close(): Promise<void> {
    if (this.closing) return this.whenClosed;
    this.closing = true;
    if (!this.transport) {
      this.graceful = true;
      void this.disconnect();
    } else {
      const link = this.transport;
      const timer = setTimeout(
        () =>
          link.destroy(
            new PekkoError("UNAVAILABLE", "Cluster leave timed out"),
          ),
        this.closeTimeout,
      );
      void this.whenClosed.then(() => clearTimeout(timer));
      try {
        link.send({ op: "leave" });
      } catch {
        link.destroy();
      }
    }
    return this.whenClosed;
  }
  async [Symbol.asyncDispose]() {
    await this.close();
  }
}
