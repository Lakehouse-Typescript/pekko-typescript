import { check, nonempty, isPekkoError } from "../errors.js";
import { lifecycle, type ActorRef } from "./ref.js";

export class ServiceKey<T> {
  declare private readonly protocol: (message: T) => T;
  constructor(readonly id: string) {
    nonempty(id, "service id");
  }
  static create<T>(id: string) {
    return new ServiceKey<T>(id);
  }
}
type Entry = { services: Set<ActorRef<never>>; subscribers: Set<() => void> };

export class Receptionist {
  private readonly entries = new Map<string, Entry>();
  private entry(id: string): Entry {
    let entry = this.entries.get(id);
    if (!entry) {
      entry = { services: new Set(), subscribers: new Set() };
      this.entries.set(id, entry);
    }
    return entry;
  }
  private cleanup(id: string, entry: Entry) {
    if (
      entry.services.size === 0 &&
      entry.subscribers.size === 0 &&
      this.entries.get(id) === entry
    )
      this.entries.delete(id);
  }
  register<T>(key: ServiceKey<T>, ref: ActorRef<T>): () => void {
    const life = lifecycle.get(ref);
    check(life && !life.stopped(), "Register a live local actor");
    const entry = this.entry(key.id);
    const remove = () => {
      if (!entry.services.delete(ref)) return;
      this.cleanup(key.id, entry);
      for (const listener of [...entry.subscribers]) listener();
    };
    if (!entry.services.has(ref)) {
      entry.services.add(ref);
      void life.done.then(remove);
      for (const listener of [...entry.subscribers]) listener();
    }
    return remove;
  }
  find<T>(key: ServiceKey<T>): readonly ActorRef<T>[] {
    return Array.from(
      this.entries.get(key.id)?.services ?? [],
    ) as ActorRef<T>[];
  }
  subscribe<T>(
    key: ServiceKey<T>,
    subscriber: ActorRef<readonly ActorRef<T>[]>,
  ): () => void {
    const entry = this.entry(key.id);
    const send = () => {
      try {
        subscriber.tell(this.find(key));
      } catch (cause) {
        // A bounded local subscriber already reports the dropped listing to its system.
        if (!isPekkoError(cause, "MAILBOX_FULL")) throw cause;
      }
    };
    entry.subscribers.add(send);
    const remove = () => {
      entry.subscribers.delete(send);
      this.cleanup(key.id, entry);
    };
    void lifecycle.get(subscriber)?.done.then(remove);
    send();
    return remove;
  }
}
