// Amortized O(1) FIFO with a stack for messages returned by an unstash.
export class Queue<T> {
  private front: T[] = [];
  private back: T[] = [];
  get size() {
    return this.front.length + this.back.length;
  }
  push(item: T) {
    this.back.push(item);
  }
  prepend(items: readonly T[]) {
    for (let i = items.length - 1; i >= 0; i--) this.front.push(items[i]!);
  }
  take(): T {
    if (this.front.length === 0) {
      this.front = this.back.reverse();
      this.back = [];
    }
    return this.front.pop()!;
  }
}
