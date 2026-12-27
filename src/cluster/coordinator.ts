import { randomUUID } from "node:crypto";
import { createServer, type Server, type Socket } from "node:net";
import { createServer as createTlsServer, type TlsOptions } from "node:tls";
import { check, duration, integer, PekkoError } from "../errors.js";
import { EventStream } from "../actor/index.js";
import { Link, type Frame, type Member, type Routed } from "./protocol.js";
import { shardId } from "./hash.js";

export interface CoordinatorOptions {
  host?: string;
  port?: number;
  numberOfShards?: number;
  heartbeatMs?: number;
  bufferCapacity?: number;
  tls?: TlsOptions;
}
export interface ShardInfo {
  type: string;
  shard: string;
  owner: string;
  moving: boolean;
  pending: number;
}
export type CoordinatorEvent =
  | { type: "MemberUp" | "MemberLeft" | "MemberLost"; nodeId: string }
  | {
      type: "HandoffStarted" | "HandoffCompleted";
      nodeId: string;
      entityType: string;
      shard: string;
    }
  | { type: "Error"; cause: unknown };

interface Peer {
  id: string;
  session: string;
  types: Set<string>;
  leaving: boolean;
  link: Link;
}
interface Slot {
  type: string;
  shard: string;
  owner: Peer;
  token?: string;
  pending: { source: Peer; frame: Routed }[];
}
function slotKey(type: string, shard: string) {
  return JSON.stringify([type, shard]);
}

// Rendezvous hashing keeps the owners of unrelated shards stable on membership changes.
function score(key: string, member: string) {
  const text = JSON.stringify([key, member]);
  let h = 0x811c9dc5;
  for (let i = 0; i < text.length; i++)
    h = Math.imul(h ^ text.charCodeAt(i), 16777619);
  h = Math.imul(h ^ (h >>> 16), 0x7feb352d);
  h = Math.imul(h ^ (h >>> 15), 0x846ca68b);
  return (h ^ (h >>> 16)) >>> 0;
}

export class ShardCoordinator {
  readonly events = new EventStream<CoordinatorEvent>();
  private readonly server: Server;
  private readonly sockets = new Set<Socket>();
  private readonly peers = new Map<string, Peer>();
  private readonly sessions = new Map<string, Peer>();
  private readonly slots = new Map<string, Slot>();
  private readonly barriers = new Map<Peer, string[]>();
  private readonly heartbeatMs: number;
  private readonly bufferCapacity: number;
  readonly numberOfShards: number;
  private interval: NodeJS.Timeout | undefined;
  private buffered = 0;
  private closing: Promise<void> | undefined;

  private constructor(options: CoordinatorOptions) {
    this.numberOfShards = integer(
      options.numberOfShards ?? 100,
      "numberOfShards",
      1,
      2147483647,
    );
    this.heartbeatMs = duration(options.heartbeatMs ?? 2000, "heartbeatMs", 10);
    this.bufferCapacity = integer(
      options.bufferCapacity ?? 10000,
      "bufferCapacity",
    );
    this.server = options.tls
      ? createTlsServer(options.tls, (s) => this.accept(s))
      : createServer((s) => this.accept(s));
    this.server.on("connection", (socket) => {
      this.sockets.add(socket);
      socket.once("close", () => {
        this.sockets.delete(socket);
      });
    });
  }
  static async listen(
    options: CoordinatorOptions = {},
  ): Promise<ShardCoordinator> {
    const service = new ShardCoordinator(options);
    const port = integer(options.port ?? 0, "port", 0, 65535);
    await new Promise<void>((resolve, reject) => {
      service.server.once("error", reject);
      service.server.listen(port, options.host ?? "127.0.0.1", () => {
        service.server.off("error", reject);
        service.server.on("error", (cause) =>
          service.events.publish({ type: "Error", cause }),
        );
        resolve();
      });
    });
    service.interval = setInterval(() => service.pulse(), service.heartbeatMs);
    service.interval.unref();
    return service;
  }
  get address() {
    const address = this.server.address();
    if (!address || typeof address === "string")
      throw new PekkoError("CLOSED", "Coordinator is closed");
    return { host: address.address, port: address.port };
  }
  get members(): Member[] {
    return [...this.peers.values()].map((p) => ({
      id: p.id,
      types: [...p.types].sort(),
      leaving: p.leaving,
    }));
  }
  inspect(): ShardInfo[] {
    return [...this.slots.values()].map((s) => ({
      type: s.type,
      shard: s.shard,
      owner: s.owner.id,
      moving: !!s.token,
      pending: s.pending.length,
    }));
  }
  private send(peer: Peer, frame: Frame) {
    try {
      peer.link.send(frame);
    } catch (cause) {
      this.events.publish({ type: "Error", cause });
      peer.link.destroy();
    }
  }
  private broadcast() {
    const members = this.members;
    for (const peer of this.peers.values())
      this.send(peer, { op: "members", members });
  }
  private pulse() {
    for (const peer of this.peers.values()) {
      if (Date.now() - peer.link.lastSeen > this.heartbeatMs * 4)
        peer.link.destroy();
      else this.send(peer, { op: "ping" });
    }
  }
  private accept(socket: Socket) {
    let peer: Peer | undefined;
    socket.setTimeout(10000, () => socket.destroy());
    const link = new Link(
      socket,
      (frame) => {
        if (!peer) {
          check(frame.op === "join", "Join the cluster first");
          if (this.peers.has(frame.node)) {
            link.send({
              op: "error",
              fatal: true,
              detail: "Node ID already in use: " + frame.node,
            });
            link.end();
            return;
          }
          socket.setTimeout(0);
          peer = {
            id: frame.node,
            session: randomUUID(),
            types: new Set(),
            link,
            leaving: false,
          };
          this.peers.set(peer.id, peer);
          this.sessions.set(peer.session, peer);
          this.send(peer, {
            op: "welcome",
            session: peer.session,
            shards: this.numberOfShards,
            heartbeatMs: this.heartbeatMs,
          });
          this.broadcast();
          this.events.publish({ type: "MemberUp", nodeId: peer.id });
        } else this.receive(peer, frame);
      },
      (cause) => {
        if (cause && !this.closing)
          this.events.publish({ type: "Error", cause });
        if (peer && this.sessions.has(peer.session)) this.remove(peer, false);
      },
    );
  }
  private receive(peer: Peer, frame: Frame) {
    switch (frame.op) {
      case "host":
        check(!peer.leaving, "Member is leaving");
        peer.types.add(frame.type);
        this.broadcast();
        this.rebalance();
        break;
      case "route":
        this.route(peer, frame);
        break;
      case "ref": {
        const recipient = this.sessions.get(frame.session);
        if (recipient) this.send(recipient, frame);
        break;
      }
      case "pong":
        break;
      case "leave":
        peer.leaving = true;
        this.broadcast();
        this.rebalance();
        this.settle();
        break;
      case "retired": {
        const key = slotKey(frame.type, frame.shard),
          slot = this.slots.get(key);
        if (slot && slot.owner === peer && slot.token === frame.token) {
          this.release(key, slot);
          this.settle();
        }
        break;
      }
      case "barrier": {
        const ids = this.barriers.get(peer) ?? [];
        ids.push(frame.id);
        this.barriers.set(peer, ids);
        this.settle();
        break;
      }
      default:
        throw new PekkoError("PROTOCOL_ERROR", "Unexpected member message");
    }
  }
  private choose(type: string, key: string) {
    let best = -1,
      owner: Peer | undefined;
    for (const p of this.peers.values()) {
      if (!p.leaving && p.types.has(type)) {
        const rank = score(key, p.id);
        if (rank > best || (rank === best && owner && p.id < owner.id)) {
          best = rank;
          owner = p;
        }
      }
    }
    return owner;
  }
  private route(source: Peer, frame: Routed) {
    const shard = shardId(frame.id, this.numberOfShards);
    const key = slotKey(frame.type, shard);
    let slot = this.slots.get(key);
    if (!slot) {
      const owner = this.choose(frame.type, key);
      if (!owner) {
        if (this.sessions.has(source.session))
          this.send(source, {
            op: "error",
            fatal: false,
            detail: "No host for " + frame.type,
          });
        return;
      }
      slot = { owner, type: frame.type, shard, pending: [] };
      this.slots.set(key, slot);
    }
    if (slot.token) {
      if (this.buffered >= this.bufferCapacity) {
        this.send(source, {
          op: "error",
          fatal: false,
          detail: "Shard handoff buffer is full",
        });
        return;
      }
      slot.pending.push({ source, frame });
      this.buffered++;
    } else this.send(slot.owner, frame);
  }
  private rebalance() {
    for (const [key, slot] of this.slots) {
      if (slot.token || this.choose(slot.type, key) === slot.owner) continue;
      slot.token = randomUUID();
      this.send(slot.owner, {
        op: "retire",
        type: slot.type,
        shard: slot.shard,
        token: slot.token,
      });
      this.events.publish({
        type: "HandoffStarted",
        nodeId: slot.owner.id,
        entityType: slot.type,
        shard: slot.shard,
      });
    }
  }
  private release(key: string, slot: Slot) {
    this.slots.delete(key);
    this.buffered -= slot.pending.length;
    for (const item of slot.pending) this.route(item.source, item.frame);
    this.events.publish({
      type: "HandoffCompleted",
      nodeId: slot.owner.id,
      entityType: slot.type,
      shard: slot.shard,
    });
  }
  private settle() {
    const owners = new Set<Peer>();
    let moving = false;
    for (const slot of this.slots.values()) {
      owners.add(slot.owner);
      if (slot.token) moving = true;
    }
    for (const p of this.peers.values())
      if (p.leaving && !owners.has(p)) {
        this.remove(p, true);
        this.send(p, { op: "left" });
        p.link.end();
      }
    if (!moving) {
      for (const [p, ids] of this.barriers)
        for (const id of ids) this.send(p, { op: "ready", id });
      this.barriers.clear();
    }
  }
  private remove(peer: Peer, clean: boolean) {
    this.sessions.delete(peer.session);
    this.peers.delete(peer.id);
    this.barriers.delete(peer);
    if (this.closing) return;
    if (!clean) {
      for (const [key, slot] of this.slots)
        if (slot.owner === peer) this.release(key, slot);
      this.settle();
    }
    this.events.publish({
      type: clean ? "MemberLeft" : "MemberLost",
      nodeId: peer.id,
    });
    this.broadcast();
  }
  close() {
    return (this.closing ??= new Promise<void>((resolve) => {
      clearInterval(this.interval);
      this.server.close(() => resolve());
      for (const socket of this.sockets) socket.destroy();
      this.slots.clear();
      this.barriers.clear();
    }));
  }
  async [Symbol.asyncDispose]() {
    await this.close();
  }
}
