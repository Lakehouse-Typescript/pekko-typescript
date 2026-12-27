import type { Socket } from "node:net";
import { check, integer, nonempty, PekkoError } from "../errors.js";

export interface Member {
  id: string;
  types: string[];
  leaving: boolean;
}
export interface Routed {
  op: "route";
  type: string;
  id: string;
  body: unknown;
}
export type Frame =
  | { op: "join"; version: number; node: string }
  | { op: "welcome"; session: string; shards: number; heartbeatMs: number }
  | { op: "members"; members: Member[] }
  | { op: "host"; type: string }
  | { op: "ref"; session: string; uid: string; body: unknown }
  | { op: "retire" | "retired"; type: string; shard: string; token: string }
  | { op: "leave" | "left" | "ping" | "pong" }
  | { op: "barrier" | "ready"; id: string }
  | { op: "error"; detail: string; fatal: boolean }
  | Routed;

function parse(value: unknown): Frame {
  check(
    value && typeof value === "object" && "op" in value,
    "Expected a cluster frame",
  );
  const frame = value as Frame;
  switch (frame.op) {
    case "join":
      nonempty(frame.node, "node");
      check(frame.version === 1, "Cluster protocol version mismatch");
      break;
    case "welcome":
      nonempty(frame.session, "session");
      integer(frame.shards, "shards", 1, 2147483647);
      integer(frame.heartbeatMs, "heartbeatMs", 1);
      break;
    case "members":
      check(Array.isArray(frame.members), "Invalid membership list");
      break;
    case "host":
      nonempty(frame.type, "type");
      break;
    case "ref":
      nonempty(frame.session, "session");
      nonempty(frame.uid, "uid");
      break;
    case "route":
      nonempty(frame.type, "type");
      nonempty(frame.id, "id");
      break;
    case "retire":
    case "retired":
      nonempty(frame.type, "type");
      nonempty(frame.token, "token");
      nonempty(frame.shard, "shard");
      break;
    case "barrier":
    case "ready":
      nonempty(frame.id, "id");
      break;
    case "leave":
    case "left":
    case "ping":
    case "pong":
    case "error":
      break;
    default:
      throw new PekkoError("PROTOCOL_ERROR", "Unknown cluster frame");
  }
  return frame;
}
export const maxFrameBytes = 4 * 1024 * 1024;
export class Link {
  private header = Buffer.alloc(4);
  private body: Buffer | undefined;
  private cursor = 0;
  private ended = false;
  lastSeen = Date.now();
  constructor(
    readonly socket: Socket,
    receive: (frame: Frame) => void,
    close: (error?: Error) => void,
  ) {
    socket.setNoDelay(true);
    let error: Error | undefined;
    socket.on("error", (err) => {
      error = err;
    });
    socket.on("close", () => {
      this.ended = true;
      close(error);
    });
    socket.on("data", (chunk: Buffer) => {
      try {
        let start = 0;
        while (start < chunk.length && !this.ended) {
          const buffer = this.body ?? this.header;
          const copied = chunk.copy(buffer, this.cursor, start);
          this.cursor += copied;
          start += copied;
          if (this.cursor !== buffer.length) continue;
          this.cursor = 0;
          if (!this.body) {
            const length = this.header.readUInt32BE();
            integer(length, "frame size", 1, maxFrameBytes);
            this.body = Buffer.allocUnsafe(length);
          } else {
            const message = parse(JSON.parse(this.body.toString("utf8")));
            this.body = undefined;
            this.lastSeen = Date.now();
            receive(message);
          }
        }
      } catch (cause) {
        this.destroy(
          new PekkoError("PROTOCOL_ERROR", "Invalid cluster frame", { cause }),
        );
      }
    });
  }
  send(message: Frame) {
    if (this.ended || this.socket.destroyed)
      throw new PekkoError("CLOSED", "Cluster connection is closed");
    const payload = Buffer.from(JSON.stringify(message));
    if (payload.length > maxFrameBytes)
      throw new PekkoError("SERIALIZATION", "Message exceeds 4 MiB");
    if (this.socket.writableLength + payload.length > 4 * maxFrameBytes)
      throw new PekkoError(
        "MAILBOX_FULL",
        "Cluster connection write queue is full",
      );
    const frame = Buffer.allocUnsafe(4 + payload.length);
    frame.writeUInt32BE(payload.length);
    payload.copy(frame, 4);
    this.socket.write(frame);
  }
  end() {
    this.ended = true;
    this.socket.end();
  }
  destroy(error?: Error) {
    this.ended = true;
    this.socket.destroy(error);
  }
}
