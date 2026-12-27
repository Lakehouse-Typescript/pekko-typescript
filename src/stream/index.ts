import { setTimeout as wait } from "node:timers/promises";
import {
  ask,
  type ActorRef,
  type MaybePromise,
  type RecipientRef,
} from "../actor/index.js";
import { check, duration, integer, PekkoError } from "../errors.js";
import { parallel, type AsyncMap } from "./parallel.js";
import { SourceQueue, type OverflowStrategy } from "./queue.js";

export {
  SourceQueue,
  type QueueOfferResult,
  type OverflowStrategy,
} from "./queue.js";
export { type AsyncMap } from "./parallel.js";

type Input<T> = Iterable<T> | AsyncIterable<T>;
type InputFactory<T> = (signal: AbortSignal) => Input<T>;
type Factory<T> = (signal: AbortSignal) => AsyncIterable<T>;
export interface RunOptions {
  signal?: AbortSignal;
}

export class Sink<T, R> {
  constructor(
    readonly consume: (
      input: AsyncIterable<T>,
      signal: AbortSignal,
    ) => MaybePromise<R>,
  ) {}
  static seq<T>(): Sink<T, T[]> {
    return new Sink(async (input) => {
      const items: T[] = [];
      for await (const item of input) items.push(item);
      return items;
    });
  }
  static foreach<T>(consume: (item: T) => MaybePromise<void>): Sink<T, void> {
    return new Sink(async (input) => {
      for await (const item of input) await consume(item);
    });
  }
  static ignore<T>(): Sink<T, void> {
    return Sink.foreach(() => {});
  }
  static head<T>(): Sink<T, T> {
    return new Sink(async (input) => {
      for await (const item of input) return item;
      throw new PekkoError("UNAVAILABLE", "Expected a nonempty stream");
    });
  }
  static fold<T, R>(
    initial: R,
    reduce: (acc: R, value: T) => MaybePromise<R>,
  ): Sink<T, R> {
    return new Sink(async (input) => {
      let acc = initial;
      for await (const item of input) acc = await reduce(acc, item);
      return acc;
    });
  }
}

export class Source<T> implements AsyncIterable<T> {
  constructor(private readonly build: Factory<T>) {}
  private static async *read<T>(
    open: InputFactory<T>,
    signal: AbortSignal,
  ): AsyncGenerator<T> {
    signal.throwIfAborted();
    const input = open(signal);
    signal.throwIfAborted();
    // A nested source should share cancellation with its enclosing pipeline.
    const values = input instanceof Source ? input.build(signal) : input;
    for await (const item of values) {
      signal.throwIfAborted();
      check(item != null, "Stream elements must be defined");
      yield item;
      // A downstream callback can cancel before we pull the next item.
      signal.throwIfAborted();
    }
  }
  static from<T>(items: Input<T> | InputFactory<T>): Source<T> {
    const open = typeof items === "function" ? items : () => items;
    return new Source<T>((signal) => Source.read(open, signal));
  }
  static single<T>(item: T) {
    return Source.from([item]);
  }
  static empty<T>() {
    return Source.from<T>([]);
  }
  static range(start: number, end: number, step = 1) {
    check(
      Number.isSafeInteger(start) &&
        Number.isSafeInteger(end) &&
        Number.isSafeInteger(step) &&
        step !== 0,
      "Use integer bounds and a nonzero step",
    );
    return Source.from<number>(function* () {
      for (let n = start; step > 0 ? n <= end : n >= end; n += step) yield n;
    });
  }
  static queue<T>(
    capacity: number,
    overflow: OverflowStrategy = "backpressure",
    maxConcurrentOffers = 1,
  ) {
    const queue = new SourceQueue<T>(capacity, overflow, maxConcurrentOffers);
    return { source: new Source<T>((signal) => queue.consume(signal)), queue };
  }
  private transform<U>(
    stage: (input: AsyncIterable<T>, signal: AbortSignal) => AsyncIterable<U>,
  ): Source<U> {
    return new Source((signal) => stage(this.build(signal), signal));
  }
  via<U>(flow: Flow<T, U>): Source<U> {
    return flow.apply(this);
  }
  map<U>(map: (value: T) => U): Source<U> {
    return this.transform(async function* (values) {
      for await (const value of values) {
        const result = map(value);
        check(result != null, "A mapped element must be defined");
        yield result;
      }
    });
  }
  mapConcat<U>(map: (value: T) => Input<U>): Source<U> {
    return this.transform(async function* (input, signal) {
      for await (const value of input)
        yield* Source.read(() => map(value), signal);
    });
  }
  filter(predicate: (value: T) => boolean): Source<T> {
    return this.transform(async function* (input) {
      for await (const item of input) if (predicate(item)) yield item;
    });
  }
  mapAsync<U>(parallelism: number, map: AsyncMap<T, U>): Source<U> {
    integer(parallelism, "parallelism");
    return new Source((signal) =>
      parallel(this.build, parallelism, true, map, signal),
    );
  }
  mapAsyncUnordered<U>(parallelism: number, map: AsyncMap<T, U>): Source<U> {
    integer(parallelism, "parallelism");
    return new Source((signal) =>
      parallel(this.build, parallelism, false, map, signal),
    );
  }
  grouped(size: number): Source<T[]> {
    integer(size, "size");
    return this.transform(async function* (input) {
      let batch: T[] = [];
      for await (const item of input) {
        batch.push(item);
        if (batch.length === size) {
          yield batch;
          batch = [];
        }
      }
      if (batch.length) yield batch;
    });
  }
  take(count: number): Source<T> {
    integer(count, "count", 0);
    return this.transform(async function* (input) {
      let remaining = count;
      if (!remaining) return;
      for await (const item of input) {
        yield item;
        if (!--remaining) return;
      }
    });
  }
  drop(count: number): Source<T> {
    integer(count, "count", 0);
    return this.transform(async function* (input) {
      let remaining = count;
      for await (const item of input)
        if (remaining > 0) remaining--;
        else yield item;
    });
  }
  scan<U>(initial: U, update: (previous: U, item: T) => U): Source<U> {
    return this.transform(async function* (input) {
      let next = initial;
      yield next;
      for await (const item of input) {
        next = update(next, item);
        yield next;
      }
    });
  }
  throttle(elements: number, perMs: number): Source<T> {
    integer(elements, "elements");
    duration(perMs, "perMs", 1);
    return this.transform(async function* (input, signal) {
      let due = 0;
      for await (const item of input) {
        const delay = due - performance.now();
        if (delay > 0) await wait(Math.ceil(delay), undefined, { signal });
        due = Math.max(due, performance.now()) + perMs / elements;
        yield item;
      }
    });
  }
  concat(other: Source<T>): Source<T> {
    return this.transform(async function* (input, signal) {
      yield* input;
      yield* other.build(signal);
    });
  }
  recover(recover: (cause: unknown) => T): Source<T> {
    return this.transform(async function* (input, signal) {
      try {
        yield* input;
      } catch (cause) {
        signal.throwIfAborted();
        yield recover(cause);
      }
    });
  }
  [Symbol.asyncIterator](): AsyncIterableIterator<T> {
    const controller = new AbortController();
    const iterator = this.build(controller.signal)[Symbol.asyncIterator]();
    return {
      next: async () => {
        try {
          const item = await iterator.next();
          if (item.done) controller.abort();
          return item;
        } catch (cause) {
          controller.abort();
          throw cause;
        }
      },
      return: async () => {
        controller.abort();
        await iterator.return?.();
        return { done: true, value: undefined };
      },
      [Symbol.asyncIterator]() {
        return this;
      },
    };
  }
  async runWith<R>(sink: Sink<T, R>, options: RunOptions = {}): Promise<R> {
    const controller = new AbortController();
    const signal = options.signal
      ? AbortSignal.any([options.signal, controller.signal])
      : controller.signal;
    signal.throwIfAborted();
    let abort: () => void;
    const cancelled = new Promise<never>((_, reject) => {
      abort = () => reject(signal.reason);
    });
    signal.addEventListener("abort", abort!, { once: true });
    try {
      return await Promise.race([
        sink.consume(this.build(signal), signal),
        cancelled,
      ]);
    } finally {
      signal.removeEventListener("abort", abort!);
      controller.abort();
    }
  }
  runCollect(options?: RunOptions) {
    return this.runWith(Sink.seq<T>(), options);
  }
  runForeach(consume: (item: T) => MaybePromise<void>, options?: RunOptions) {
    return this.runWith(Sink.foreach(consume), options);
  }
  runFold<U>(
    initial: U,
    reduce: (acc: U, item: T) => MaybePromise<U>,
    options?: RunOptions,
  ) {
    return this.runWith(Sink.fold(initial, reduce), options);
  }
}

export class Flow<I, O> {
  constructor(readonly apply: (source: Source<I>) => Source<O>) {}
  static create<T>(): Flow<T, T> {
    return new Flow((source) => source);
  }
  static fromFunction<I, O>(map: (value: I) => O): Flow<I, O> {
    return Flow.create<I>().map(map);
  }
  via<T>(next: Flow<O, T>): Flow<I, T> {
    return new Flow((source) => next.apply(this.apply(source)));
  }
  map<T>(map: (value: O) => T): Flow<I, T> {
    return new Flow((source) => this.apply(source).map(map));
  }
  mapAsync<T>(limit: number, map: AsyncMap<O, T>): Flow<I, T> {
    return new Flow((source) => this.apply(source).mapAsync(limit, map));
  }
  mapAsyncUnordered<T>(limit: number, map: AsyncMap<O, T>): Flow<I, T> {
    return new Flow((source) =>
      this.apply(source).mapAsyncUnordered(limit, map),
    );
  }
  filter(accept: (item: O) => boolean): Flow<I, O> {
    return new Flow((source) => this.apply(source).filter(accept));
  }
  grouped(size: number): Flow<I, O[]> {
    return new Flow((source) => this.apply(source).grouped(size));
  }
}
export const ActorFlow = {
  ask<I, M, R>(
    parallelism: number,
    ref: RecipientRef<M>,
    request: (item: I, replyTo: ActorRef<R>) => M,
    timeoutMs: number,
  ): Flow<I, R> {
    return Flow.create<I>().mapAsync<R>(parallelism, (item, signal) =>
      ask<M, R>(ref, (to) => request(item, to), { timeoutMs, signal }),
    );
  },
};
