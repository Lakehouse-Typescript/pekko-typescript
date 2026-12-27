import { check, PekkoError } from "../errors.js";
import { lifecycle, refOf, type ActorRef } from "../actor/ref.js";
import { EntityRef } from "./region.js";

type Address = { session: string; uid: string; path: string };
const addresses = new WeakMap<ActorRef<never>, Address>();
function invalid(message: string): never {
  throw new PekkoError("SERIALIZATION", message);
}

// Tag all containers so user object keys can never be interpreted as routing metadata.
export class Codec {
  private readonly refs = new Map<string, ActorRef<unknown>>();
  constructor(
    private readonly session: string,
    private send: (address: Address, message: unknown) => void,
    private entity: (name: string, id: string) => EntityRef<unknown>,
  ) {}
  deliver(uid: string, body: unknown) {
    this.refs.get(uid)?.tell(this.decode(body));
  }
  clear() {
    this.refs.clear();
  }
  encode(value: unknown): unknown {
    const path = new Set<object>();
    const visit = (item: unknown, depth: number): unknown => {
      if (depth > 100) invalid("Message nesting exceeds 100 levels");
      if (
        item === null ||
        typeof item === "boolean" ||
        typeof item === "string"
      )
        return item;
      if (typeof item === "number")
        return Number.isFinite(item) && !Object.is(item, -0)
          ? item
          : ["num", Object.is(item, -0) ? "-0" : String(item)];
      if (typeof item === "undefined") return ["void"];
      if (typeof item === "bigint") return ["int", String(item)];
      if (typeof item !== "object")
        return invalid("Unsupported message value: " + typeof item);
      if (item instanceof EntityRef)
        return ["entity", item.typeKey.name, item.entityId];
      const ref = item as ActorRef<unknown>;
      const remote = addresses.get(ref);
      if (remote) return ["ref", remote.session, remote.uid, remote.path];
      const life = lifecycle.get(ref);
      if (life) {
        if (!this.refs.has(ref.uid) && !life.stopped()) {
          this.refs.set(ref.uid, ref);
          void life.done.then(() => {
            this.refs.delete(ref.uid);
          });
        }
        return ["ref", this.session, ref.uid, ref.path];
      }
      if (path.has(item)) invalid("Cyclic cluster message");
      path.add(item);
      const next = (v: unknown) => visit(v, depth + 1);
      let result: unknown;
      if (item instanceof Date) result = ["date", item.toISOString()];
      else if (item instanceof Uint8Array)
        result = [
          Buffer.isBuffer(item) ? "buffer" : "bytes",
          Buffer.from(item).toString("base64"),
        ];
      else if (item instanceof Error)
        result = ["error", item.name, item.message];
      else if (Array.isArray(item))
        result = ["array", ...Array.from(item, next)];
      else if (item instanceof Set) result = ["set", ...Array.from(item, next)];
      else if (item instanceof Map)
        result = ["map", ...Array.from(item, ([k, v]) => [next(k), next(v)])];
      else {
        const proto = Object.getPrototypeOf(item);
        if (proto !== Object.prototype && proto !== null)
          invalid("Use data records or a supported cluster value");
        result = [
          "record",
          ...Object.entries(item).map(([k, v]) => [k, next(v)]),
        ];
      }
      path.delete(item);
      return result;
    };
    return visit(value, 0);
  }
  decode(body: unknown): unknown {
    const visit = (item: unknown, depth: number): unknown => {
      if (depth > 100) invalid("Message nesting exceeds 100 levels");
      if (
        item === null ||
        ["string", "number", "boolean"].includes(typeof item)
      )
        return item;
      if (!Array.isArray(item)) invalid("Invalid wire record");
      const [tag, a, b, c] = item as unknown[];
      const next = (v: unknown) => visit(v, depth + 1);
      switch (tag) {
        case "void":
          return undefined;
        case "num":
          return Number(a);
        case "int":
          return BigInt(String(a));
        case "date":
          return new Date(String(a));
        case "bytes":
          return Uint8Array.from(Buffer.from(String(a), "base64"));
        case "buffer":
          return Buffer.from(String(a), "base64");
        case "error":
          return Object.assign(new Error(String(b)), { name: String(a) });
        case "array":
          return item.slice(1).map(next);
        case "set":
          return new Set(item.slice(1).map(next));
        case "map":
          return new Map(
            item.slice(1).map(([k, v]) => [next(k), next(v)] as const),
          );
        case "record":
          return Object.fromEntries(
            item.slice(1).map(([k, v]) => {
              check(typeof k === "string", "Invalid field name");
              return [k, next(v)];
            }),
          );
        case "entity":
          return this.entity(String(a), String(b));
        case "ref": {
          check(
            typeof a === "string" &&
              typeof b === "string" &&
              typeof c === "string",
            "Invalid actor reference",
          );
          if (a === this.session && this.refs.has(b)) return this.refs.get(b);
          const address = { session: a, uid: b, path: c };
          const ref = refOf<unknown>(
            c,
            (message) => this.send(address, message),
            b,
          );
          addresses.set(ref, address);
          return ref;
        }
        default:
          return invalid("Unknown wire tag");
      }
    };
    return visit(body, 0);
  }
}
