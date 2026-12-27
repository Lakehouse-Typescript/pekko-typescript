import type { MaybePromise } from "../actor/index.js";
import { Queue } from "../actor/queue.js";

export type AsyncMap<I, O> = (
  value: I,
  signal: AbortSignal,
) => MaybePromise<O | null | undefined>;

// Pull at most one upstream element at a time. Completed work counts toward
// capacity until downstream requests it, including results waiting for order.
export function parallel<I, O>(
  source: (s: AbortSignal) => AsyncIterable<I>,
  limit: number,
  ordered: boolean,
  map: AsyncMap<I, O>,
  outer: AbortSignal,
): AsyncGenerator<O> {
  const controller = new AbortController();
  const signal = AbortSignal.any([outer, controller.signal]);
  const input = source(signal);
  return run(input, limit, ordered, map, controller, signal);
}

async function* run<I, O>(
  input: AsyncIterable<I>,
  limit: number,
  ordered: boolean,
  map: AsyncMap<I, O>,
  controller: AbortController,
  signal: AbortSignal,
): AsyncGenerator<O> {
  const iterator = input[Symbol.asyncIterator]();
  let pulled = 0,
    emitted = 0,
    done = false,
    pulling = false;
  let failure: { cause: unknown } | undefined;
  const completed = new Map<number, O | null | undefined>();
  const order = new Queue<number>();
  let notify: (() => void) | undefined;
  function wake() {
    notify?.();
    notify = undefined;
  }
  function fail(cause: unknown) {
    failure ??= { cause };
    wake();
  }
  const abort = () => fail(signal.reason);
  signal.addEventListener("abort", abort, { once: true });
  function pull() {
    if (
      pulling ||
      done ||
      failure ||
      signal.aborted ||
      pulled - emitted >= limit
    )
      return;
    pulling = true;
    void Promise.resolve(iterator.next())
      .then((result) => {
        pulling = false;
        if (signal.aborted) return;
        if (result.done) {
          done = true;
          wake();
          return;
        }
        const id = pulled++;
        void Promise.resolve()
          .then(() => map(result.value, signal))
          .then((value) => {
            if (signal.aborted) return;
            completed.set(id, value);
            if (!ordered) order.push(id);
            wake();
          }, fail);
        pull();
      })
      .catch(fail);
  }
  try {
    signal.throwIfAborted();
    pull();
    for (;;) {
      if (failure) throw failure.cause;
      if (done && emitted === pulled) return;
      if (ordered ? completed.has(emitted) : order.size > 0) {
        const id = ordered ? emitted : order.take();
        const value = completed.get(id);
        completed.delete(id);
        emitted++;
        if (value != null) yield value;
        pull();
      } else
        await new Promise<void>((resolve) => {
          notify = resolve;
        });
    }
  } finally {
    signal.removeEventListener("abort", abort);
    controller.abort();
    const cleanup = iterator.return?.();
    if (pulling) void cleanup?.catch(() => {});
    else await cleanup;
  }
}
