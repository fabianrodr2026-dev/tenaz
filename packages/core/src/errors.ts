/** Base class for every error Tenaz throws on purpose. */
export class TenazError extends Error {
  override name = "TenazError";
}

/** A value cannot be stored as a checkpoint, input or output. */
export class SerializationError extends TenazError {
  override name = "SerializationError";
  readonly path: string;

  constructor(path: string, reason: string) {
    super(`Cannot store the value at ${path}: ${reason}`);
    this.path = path;
  }
}

/** The shape errors take in the database: on failed steps, attempts and failed runs. */
export interface SerializedError {
  readonly name: string;
  readonly message: string;
  readonly code?: string;
  readonly stack?: string;
}

export function serializeError(error: unknown): SerializedError {
  if (error instanceof Error) {
    const code = (error as { code?: unknown }).code;
    return {
      name: error.name,
      message: error.message,
      ...(typeof code === "string" ? { code } : {}),
      ...(error.stack ? { stack: error.stack } : {}),
    };
  }
  return { name: "NonError", message: describeThrown(error) };
}

function describeThrown(value: unknown): string {
  if (typeof value === "string") return value;
  if (typeof value === "bigint" || typeof value === "symbol" || typeof value === "function") {
    return value.toString();
  }
  try {
    return JSON.stringify(value) ?? "undefined";
  } catch {
    return Object.prototype.toString.call(value);
  }
}
