import { spawnRegionEntity } from "../actor/system.js";
import {
  ask,
  askWithStatus,
  Behaviors,
  isTerminated,
  whenTerminated,
  type ActorRef,
  type ActorRuntime,
  type AskTimeout,
  type Behavior,
  type Cancellable,
  type SpawnOptions,
  type StatusReply,
} from "../actor/index.js";
import { check, duration, integer, nonempty, PekkoError } from "../errors.js";
import { shardId } from "./hash.js";

export class EntityTypeKey<T> {
  declare private readonly protocol: (message: T) => T;
  constructor(readonly name: string) {
    nonempty(name, "entity type");
  }
  static create<T>(name: string) {
    return new EntityTypeKey<T>(name);
  }
}

export class EntityRef<T> implements ActorRef<T> {
  readonly path: string;
  readonly uid: string;
  constructor(
    readonly typeKey: EntityTypeKey<T>,
    readonly entityId: string,
    readonly tell: (message: T) => void,
  ) {
    nonempty(entityId, "entityId");
    this.path =
      "pekko://sharding/" +
      encodeURIComponent(typeKey.name) +
      "/" +
      encodeURIComponent(entityId);
    this.uid = this.path;
  }
  ask<R>(create: (replyTo: ActorRef<R>) => T, timeout: AskTimeout) {
    return ask<T, R>(this, create, timeout);
  }
  askWithStatus<R>(
    create: (replyTo: ActorRef<StatusReply<R>>) => T,
    timeout: AskTimeout,
  ) {
    return askWithStatus<T, R>(this, create, timeout);
  }
}

export interface EntityContext<T> {
  readonly typeKey: EntityTypeKey<T>;
  readonly entityId: string;
  readonly shardId: string;
  readonly nodeId: string;
  readonly system: ActorRuntime;
  passivate(): void;
}
export interface EntityOptions<T> {
  idleTimeoutMs?: number;
  stopMessage?: T;
  bufferCapacity?: number;
  spawn?: SpawnOptions;
}
export type EntityFactory<T> = (entity: EntityContext<T>) => Behavior<T>;
export type ShardingEnvelope<T> = { entityId: string; message: T };
export interface ShardRegion<T> {
  tell(envelope: ShardingEnvelope<T>): void;
  entityRefFor(id: string): EntityRef<T>;
  localEntityIds(): string[];
  passivateLocal(id: string): Promise<void>;
}
export interface RegionRuntime {
  deliver(id: string, message: unknown): void;
  drain(shard?: string): Promise<void>;
  localEntityIds(): string[];
}
interface Active<T> {
  ref: ActorRef<T>;
  shard: string;
  pending: T[];
  timer: Cancellable | undefined;
  closing: boolean;
  finished: Promise<void>;
}

export class Region<T> implements RegionRuntime, ShardRegion<T> {
  private active = new Map<string, Active<T>>();
  private readonly capacity: number;
  constructor(
    private system: ActorRuntime,
    private nodeId: string,
    private count: number,
    private key: EntityTypeKey<T>,
    private factory: EntityFactory<T>,
    private options: EntityOptions<T>,
    readonly entityRefFor: (id: string) => EntityRef<T>,
  ) {
    this.capacity = integer(options.bufferCapacity ?? 1000, "bufferCapacity");
    if (options.idleTimeoutMs !== undefined)
      duration(options.idleTimeoutMs, "idleTimeoutMs", 1);
  }
  tell({ entityId, message }: ShardingEnvelope<T>) {
    this.entityRefFor(entityId).tell(message);
  }
  localEntityIds() {
    return [...this.active.keys()];
  }
  private activate(id: string) {
    const shard = shardId(id, this.count);
    const ref = spawnRegionEntity<T>(
      this.system,
      Behaviors.setup(() =>
        this.factory({
          typeKey: this.key,
          entityId: id,
          shardId: shard,
          nodeId: this.nodeId,
          system: this.system,
          passivate: () => {
            if (this.active.get(id) === entry) void this.passivateLocal(id);
          },
        }),
      ),
      this.options.spawn,
    );
    const entry: Active<T> = {
      ref,
      shard,
      pending: [],
      timer: undefined,
      closing: false,
      finished: Promise.resolve(),
    };
    this.active.set(id, entry);
    entry.finished = whenTerminated(ref).then(() => {
      entry.timer?.cancel();
      if (this.active.get(id) !== entry) return;
      this.active.delete(id);
      for (const message of entry.pending) {
        try {
          this.deliver(id, message);
        } catch (cause) {
          this.system.events.publish({
            type: "Failure",
            ref,
            cause,
            decision: "stop",
          });
        }
      }
    });
    return entry;
  }
  deliver(id: string, message: unknown) {
    nonempty(id, "entityId");
    check(message != null, "A sharded message must be defined");
    let entry = this.active.get(id);
    if (!entry || (!entry.closing && isTerminated(entry.ref)))
      entry = this.activate(id);
    if (entry.closing) {
      if (entry.pending.length >= this.capacity) {
        this.system.events.publish({
          type: "DeadLetter",
          ref: entry.ref,
          reason: "overflow",
          message,
        });
        throw new PekkoError(
          "MAILBOX_FULL",
          "Entity passivation buffer is full",
        );
      }
      entry.pending.push(message as T);
      return;
    }
    entry.ref.tell(message as T);
    if (this.options.idleTimeoutMs !== undefined) {
      entry.timer?.cancel();
      entry.timer = this.system.scheduler.scheduleOnce(
        this.options.idleTimeoutMs,
        () => {
          void this.passivateLocal(id);
        },
      );
    }
  }
  passivateLocal(id: string): Promise<void> {
    const entry = this.active.get(id);
    if (!entry) return Promise.resolve();
    if (!entry.closing) {
      entry.closing = true;
      entry.timer?.cancel();
      try {
        if (this.options.stopMessage !== undefined)
          entry.ref.tell(this.options.stopMessage);
      } catch (cause) {
        this.system.events.publish({
          type: "Failure",
          ref: entry.ref,
          cause,
          decision: "cleanup",
        });
      }
      void this.system.gracefulStop(entry.ref);
    }
    return entry.finished;
  }
  async drain(shard?: string) {
    // A passivating entity can have accepted messages waiting for its next incarnation.
    for (;;) {
      const pending: Promise<void>[] = [];
      for (const [id, entry] of this.active)
        if (shard === undefined || entry.shard === shard)
          pending.push(this.passivateLocal(id));
      if (!pending.length) return;
      await Promise.all(pending);
    }
  }
}
