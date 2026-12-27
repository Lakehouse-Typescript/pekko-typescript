import { integer, nonempty } from "../errors.js";

/** Same UTF-16 code units and signed 32-bit overflow as Java String.hashCode. */
export function shardId(entityId: string, numberOfShards = 100): string {
  nonempty(entityId, "entityId");
  integer(numberOfShards, "numberOfShards", 1, 2147483647);
  let hash = 0;
  for (let i = 0; i < entityId.length; i++)
    hash = (Math.imul(31, hash) + entityId.charCodeAt(i)) | 0;
  // Java's absolute value for Integer.MIN_VALUE remains negative.
  return String((Math.abs(hash) | 0) % numberOfShards);
}
