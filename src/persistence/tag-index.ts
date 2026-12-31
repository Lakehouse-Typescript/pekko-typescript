import type { EventEnvelope } from "./journal.js";

// Keep only the offset of a pruned event so searches can still skip over it.
type Slot<E> = EventEnvelope<E> | number;
type TagRows<E> = { rows: Slot<E>[]; removed: number };

function firstAfter<E>(rows: Slot<E>[], after: number) {
  let lo = 0;
  let hi = rows.length;
  while (lo < hi) {
    const mid = lo + Math.floor((hi - lo) / 2);
    const row = rows[mid]!;
    const offset = typeof row === "number" ? row : row.offset;
    if (offset <= after) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  return lo;
}

export class TagIndex<E> {
  // Only allocate a list once a second event shares the tag.
  private readonly tags = new Map<string, EventEnvelope<E> | TagRows<E>>();

  add(row: EventEnvelope<E>) {
    for (const tag of row.tags) {
      const index = this.tags.get(tag);
      if (!index) {
        this.tags.set(tag, row);
      } else if ("rows" in index) {
        index.rows.push(row);
      } else {
        this.tags.set(tag, { rows: [index, row], removed: 0 });
      }
    }
  }

  remove(row: EventEnvelope<E>) {
    for (const tag of row.tags) {
      const index = this.tags.get(tag)!;
      if (!("rows" in index)) {
        this.tags.delete(tag);
        continue;
      }
      const { rows } = index;
      rows[firstAfter(rows, row.offset - 1)] = row.offset;
      index.removed++;
      // Avoid shifting every later event for each deletion during retention.
      if (index.removed * 2 >= rows.length) {
        const live = rows.filter((entry) => typeof entry !== "number");
        if (live.length === 1) {
          this.tags.set(tag, live[0]!);
        } else {
          index.rows = live;
          index.removed = 0;
        }
      }
    }
  }

  page(tag: string, after: number, limit: number): EventEnvelope<E>[] {
    const index = this.tags.get(tag);
    if (!index) {
      return [];
    }
    if (!("rows" in index)) {
      return index.offset > after ? [index] : [];
    }
    const { rows } = index;
    const page: EventEnvelope<E>[] = [];
    for (
      let i = firstAfter(rows, after);
      i < rows.length && page.length < limit;
      i++
    ) {
      const row = rows[i]!;
      if (typeof row !== "number") {
        page.push(row);
      }
    }
    return page;
  }
}
