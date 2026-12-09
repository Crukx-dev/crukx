import { createHmac } from "node:crypto";
import { isIPv6 } from "node:net";

export type Limited = "visitor" | "everyone";

export class LimitError extends Error {
  constructor(readonly limited: Limited) {
    super(`daily limit reached: ${limited}`);
    this.name = "LimitError";
  }
}

/**
 * The address a limit applies to. Vercel sets x-real-ip itself, so a visitor cannot forge it
 * there; another host must do the same. One IPv6 customer owns at least a /64, so the limit
 * applies to that whole block.
 */
export function network(headers: Headers): string {
  const ip = headers.get("x-real-ip")?.trim().toLowerCase() ?? "";
  if (!isIPv6(ip)) return ip || "unknown";
  const mapped = /^::ffff:(\d+\.\d+\.\d+\.\d+)$/.exec(ip);
  if (mapped?.[1]) return mapped[1];
  const [head = "", tail] = (ip.split("%")[0] ?? "").split("::");
  const left = head ? head.split(":") : [];
  const right = tail ? tail.split(":") : [];
  const zeros = tail === undefined ? 0 : 8 - left.length - right.length;
  return [...left, ...Array<string>(Math.max(0, zeros)).fill("0"), ...right]
    .slice(0, 4)
    .map((part) => Number.parseInt(part, 16).toString(16))
    .join(":");
}

/** Keyed, so addresses cannot be recovered from the database by trying them all. */
export const anonymous = (address: string, key: string) =>
  createHmac("sha256", key).update(`studio-limit:${address}`).digest("hex");
