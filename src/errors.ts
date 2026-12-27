export type PekkoErrorCode =
  | "INVALID_ARGUMENT"
  | "NAME_TAKEN"
  | "ACTOR_STOPPED"
  | "ASK_TIMEOUT"
  | "DEATH_PACT"
  | "STASH_OVERFLOW"
  | "MAILBOX_FULL"
  | "CONFLICT"
  | "RECOVERY_FAILED"
  | "PERSIST_FAILED"
  | "CLOSED"
  | "PROTOCOL_ERROR"
  | "UNAVAILABLE"
  | "SERIALIZATION"
  | "PROBE_TIMEOUT";

export class PekkoError extends Error {
  override readonly name = "PekkoError";
  constructor(
    readonly code: PekkoErrorCode,
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
  }
}

export function isPekkoError<C extends PekkoErrorCode = PekkoErrorCode>(
  error: unknown,
  code?: C,
): error is PekkoError & { code: C } {
  return (
    error instanceof PekkoError && (code === undefined || error.code === code)
  );
}

export function check(condition: unknown, detail: string): asserts condition {
  if (!condition) throw new PekkoError("INVALID_ARGUMENT", detail);
}
export function integer(
  value: number,
  name: string,
  min = 1,
  max = Number.MAX_SAFE_INTEGER,
): number {
  check(
    Number.isSafeInteger(value) && value >= min && value <= max,
    name + " must be an integer from " + min + " through " + max,
  );
  return value;
}
export function duration(ms: number, name = "delayMs", min = 0): number {
  return integer(ms, name, min, 2_147_483_647);
}
export function nonempty(name: string, label: string): string {
  check(
    typeof name === "string" && name.length > 0,
    label + " must be a nonempty string",
  );
  return name;
}
