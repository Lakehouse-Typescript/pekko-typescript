import { integer } from "../errors.js";
import { Behaviors, type Behavior } from "./behavior.js";
import type { ActorRef } from "./ref.js";
import type { ServiceKey } from "./receptionist.js";
import type { SpawnOptions } from "./system.js";

export type Routing<T> =
  "round-robin" | "random" | "broadcast" | { hashKey: (message: T) => string };
function score(text: string) {
  let hash = 2166136261;
  for (let i = 0; i < text.length; i++)
    hash = Math.imul(hash ^ text.charCodeAt(i), 16777619);
  return hash >>> 0;
}

function dispatcher<T>(routing: Routing<T>) {
  let next = 0;
  return (refs: readonly ActorRef<T>[], message: T) => {
    if (routing === "broadcast") {
      for (const ref of refs) ref.tell(message);
    } else if (typeof routing === "object") {
      const key = routing.hashKey(message);
      let best = -1,
        winner: ActorRef<T> | undefined;
      for (const ref of refs) {
        const rank = score(key + "\0" + ref.path);
        if (rank > best) {
          best = rank;
          winner = ref;
        }
      }
      winner?.tell(message);
    } else {
      const index =
        routing === "random"
          ? Math.floor(Math.random() * refs.length)
          : next++ % refs.length;
      refs[index]!.tell(message);
    }
  };
}

export const Routers = {
  pool<T>(
    size: number,
    behavior: Behavior<T>,
    routing: Routing<T> = "round-robin",
    options?: SpawnOptions,
  ): Behavior<T> {
    integer(size, "size");
    return Behaviors.setup<T>((ctx) => {
      const refs: ActorRef<T>[] = [];
      const dispatch = dispatcher(routing);
      for (let i = 0; i < size; i++) {
        const ref = ctx.spawn(behavior, "worker-" + i, options);
        refs.push(ref);
        ctx.watch(ref);
      }
      return Behaviors.receive<T>(
        (_, msg) => {
          dispatch(refs, msg);
        },
        (_, sig) => {
          if (sig.type === "ChildFailed" || sig.type === "Terminated") {
            const i = refs.findIndex((r) => r === sig.ref);
            if (i !== -1) refs.splice(i, 1);
            if (!refs.length) return Behaviors.stopped();
          }
          return Behaviors.same();
        },
      );
    });
  },
  group<T>(
    key: ServiceKey<T>,
    routing: Routing<T> = "round-robin",
  ): Behavior<T> {
    return Behaviors.setup<T>((ctx) => {
      const dispatch = dispatcher(routing);
      return Behaviors.receiveMessage<T>((message) => {
        const refs = ctx.system.receptionist.find(key);
        if (refs.length) dispatch(refs, message);
        else
          ctx.system.events.publish({
            type: "DeadLetter",
            ref: ctx.self,
            message,
            reason: "unreachable",
          });
      });
    });
  },
};
