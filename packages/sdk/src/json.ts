import { createHash } from "node:crypto";
import { NonSerializableError } from "./errors.js";

/**
 * Deterministic JSON: object keys sorted, undefined object fields dropped.
 * Throws NonSerializableError for anything that would not round-trip through JSON.
 */
export function canonicalize(value: unknown): string {
  return encode(value, "$", new Set());
}

function encode(v: unknown, path: string, stack: Set<object>): string {
  if (v === null) return "null";
  switch (typeof v) {
    case "string":
      return JSON.stringify(v);
    case "boolean":
      return v ? "true" : "false";
    case "number":
      if (!Number.isFinite(v))
        throw new NonSerializableError(path, `${v} is not finite`);
      return JSON.stringify(v);
    case "object": {
      if (stack.has(v))
        throw new NonSerializableError(path, "circular reference");
      stack.add(v);
      try {
        if (Array.isArray(v)) {
          const items: string[] = [];
          // Index loop, not map(): map() skips holes in sparse arrays.
          for (let i = 0; i < v.length; i++) {
            if (!(i in v) || v[i] === undefined)
              throw new NonSerializableError(
                `${path}[${i}]`,
                "undefined or empty slot in array",
              );
            items.push(encode(v[i], `${path}[${i}]`, stack));
          }
          return `[${items.join(",")}]`;
        }
        const proto = Object.getPrototypeOf(v);
        if (proto !== Object.prototype && proto !== null) {
          throw new NonSerializableError(
            path,
            `${proto?.constructor?.name ?? "object"} is not plain JSON`,
          );
        }
        const rec = v as Record<string, unknown>;
        const parts: string[] = [];
        for (const k of Object.keys(rec).sort()) {
          if (rec[k] === undefined) continue;
          parts.push(
            `${JSON.stringify(k)}:${encode(rec[k], `${path}.${k}`, stack)}`,
          );
        }
        return `{${parts.join(",")}}`;
      } finally {
        stack.delete(v);
      }
    }
    default:
      throw new NonSerializableError(path, `${typeof v} is not JSON`);
  }
}

export function sha256(s: string): string {
  return createHash("sha256").update(s).digest("hex");
}
