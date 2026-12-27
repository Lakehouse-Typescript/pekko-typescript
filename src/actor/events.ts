import type { ActorRef } from "./ref.js";

export type RuntimeEvent =
  | {
      type: "DeadLetter";
      ref: ActorRef<never>;
      message: unknown;
      reason: "stopped" | "overflow" | "unreachable";
    }
  | { type: "UnhandledMessage"; ref: ActorRef<never>; message: unknown }
  | {
      type: "Failure";
      ref: ActorRef<never>;
      cause: unknown;
      decision: "resume" | "restart" | "stop" | "cleanup" | "delivery";
    }
  | { type: "Started" | "Stopped" | "Restarted"; ref: ActorRef<never> };

export class EventStream<E> {
  private readonly subscribers = new Set<(event: E) => void>();
  subscribe(listener: (event: E) => void): () => void {
    this.subscribers.add(listener);
    return () => {
      this.subscribers.delete(listener);
    };
  }
  publish(event: E) {
    for (const listener of [...this.subscribers]) {
      try {
        listener(event);
      } catch {
        /* Diagnostics stay isolated from actor execution. */
      }
    }
  }
  get size() {
    return this.subscribers.size;
  }
}
