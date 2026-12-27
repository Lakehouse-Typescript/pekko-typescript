import { Queue } from "../actor/queue.js";
import { check, integer, PekkoError } from "../errors.js";

export type OverflowStrategy =
  "backpressure" | "drop-new" | "drop-head" | "fail";
export type QueueOfferResult = "enqueued" | "dropped" | "closed";
interface Offer<T> {
  value: T;
  resolve: (result: QueueOfferResult) => void;
  reject: (cause: unknown) => void;
}

export class SourceQueue<T> {
  private buffer = new Queue<T>();
  private offers = new Queue<Offer<T>>();
  private waiting: (() => void) | undefined;
  private ending = false;
  private consumed = false;
  private failure: { cause: unknown } | undefined;
  constructor(
    readonly capacity: number,
    private overflow: OverflowStrategy = "backpressure",
    private maxConcurrentOffers = 1,
  ) {
    integer(capacity, "capacity", 0);
    integer(maxConcurrentOffers, "maxConcurrentOffers");
    check(
      ["backpressure", "drop-new", "drop-head", "fail"].includes(overflow),
      "Invalid queue overflow strategy",
    );
  }
  get size() {
    return this.buffer.size;
  }
  get pendingOffers() {
    return this.offers.size;
  }
  async offer(value: T): Promise<QueueOfferResult> {
    if (this.failure) throw this.failure.cause;
    if (this.ending) return "closed";
    check(value != null, "Stream elements must be defined");
    if (
      this.buffer.size < this.capacity ||
      (this.waiting && !this.buffer.size)
    ) {
      this.buffer.push(value);
      this.wake();
      return "enqueued";
    }
    switch (this.overflow) {
      case "drop-new":
        return "dropped";
      case "drop-head":
        if (!this.buffer.size) return "dropped";
        this.buffer.take();
        this.buffer.push(value);
        return "enqueued";
      case "fail": {
        const error = new PekkoError("MAILBOX_FULL", "Stream queue is full");
        this.fail(error);
        throw error;
      }
      case "backpressure":
        if (this.offers.size >= this.maxConcurrentOffers)
          throw new PekkoError(
            "MAILBOX_FULL",
            "Await an outstanding offer before submitting another",
          );
        return new Promise<QueueOfferResult>((resolve, reject) => {
          this.offers.push({ value, resolve, reject });
          this.wake();
        });
    }
  }
  complete() {
    this.ending = true;
    this.wake();
  }
  fail(cause: unknown) {
    if (this.failure) return;
    this.failure = { cause };
    this.ending = true;
    this.buffer = new Queue();
    while (this.offers.size) this.offers.take().reject(cause);
    this.wake();
  }
  private wake() {
    this.waiting?.();
    this.waiting = undefined;
  }
  private cancel() {
    this.ending = true;
    this.buffer = new Queue();
    while (this.offers.size) this.offers.take().resolve("closed");
    this.wake();
  }
  /** @internal */
  consume(signal: AbortSignal): AsyncGenerator<T> {
    check(!this.consumed, "A materialized queue has a single consumer");
    this.consumed = true;
    const cancel = () => this.cancel();
    signal.addEventListener("abort", cancel, { once: true });
    return this.read(signal, cancel);
  }
  private async *read(
    signal: AbortSignal,
    cancel: () => void,
  ): AsyncGenerator<T> {
    try {
      for (;;) {
        signal.throwIfAborted();
        if (this.failure) throw this.failure.cause;
        if (this.buffer.size) {
          const value = this.buffer.take();
          if (this.offers.size) {
            const offer = this.offers.take();
            this.buffer.push(offer.value);
            offer.resolve("enqueued");
          }
          yield value;
        } else if (this.offers.size) {
          const offer = this.offers.take();
          offer.resolve("enqueued");
          yield offer.value;
        } else if (this.ending) return;
        else
          await new Promise<void>((resolve) => {
            this.waiting = resolve;
          });
      }
    } finally {
      signal.removeEventListener("abort", cancel);
      this.cancel();
    }
  }
}
