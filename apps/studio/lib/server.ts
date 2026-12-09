import { createHash, randomBytes } from "node:crypto";
import { Crukx, type CrukxEvent } from "@crukxdev/sdk";
import { RetryError, generateText } from "ai";
import { cookies } from "next/headers";
import { take, tenantStore } from "./db";
import { LimitError, anonymous, network } from "./limits";
import type { Generate } from "./workflow";

export const MODEL = process.env.STUDIO_MODEL || "openai/gpt-4.1-nano";
/** Per day. Calls cost money; requests only cost database work, so they allow more. */
const LIMITS = {
  call: {
    visitor: Number(process.env.STUDIO_VISITOR_CALLS || 40),
    everyone: Number(process.env.STUDIO_DAILY_CALLS || 400),
  },
  request: { visitor: 200, everyone: 5000 },
};
export const databaseUrl = process.env.DATABASE_URL || undefined;

const COOKIE = "studio_visitor";
const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
export const isRunId = (v: unknown): v is string =>
  typeof v === "string" && UUID.test(v);

/**
 * A visitor is a random cookie that scripts cannot read. Only its hash is stored, so the
 * database alone is not enough to act as a visitor.
 */
export async function visitor(create: boolean): Promise<string | undefined> {
  const jar = await cookies();
  let secret = jar.get(COOKIE)?.value;
  if (!secret || !/^[0-9a-f]{64}$/.test(secret)) {
    if (!create) return undefined;
    secret = randomBytes(32).toString("hex");
    jar.set(COOKIE, secret, {
      httpOnly: true,
      sameSite: "strict",
      secure: process.env.NODE_ENV === "production",
      path: "/",
      maxAge: 2 * 24 * 60 * 60,
    });
  }
  return createHash("sha256").update(secret).digest("hex");
}

export function client(tenant: string, onEvent?: (e: CrukxEvent) => void) {
  if (databaseUrl)
    return new Crukx({
      store: tenantStore(databaseUrl, tenant),
      tenant,
      onEvent,
    });
  if (process.env.VERCEL) throw new Error("DATABASE_URL is not set");
  return new Crukx({ tenant, onEvent });
}

/** Counts uses against the caller's daily limits; throws LimitError when one is used up. */
export function limiter(headers: Headers) {
  const url = databaseUrl;
  if (!url) return async () => {};
  const who = anonymous(network(headers), url);
  return async (kind: "call" | "request") => {
    const limited = await take(url, kind, who, LIMITS[kind]);
    if (limited) throw new LimitError(limited);
  };
}

/** The AI provider refused because too many requests were made recently. */
export function isRateLimit(e: unknown): boolean {
  const cause = RetryError.isInstance(e) ? e.lastError : e;
  return (cause as { statusCode?: number } | undefined)?.statusCode === 429;
}

export const generate: Generate = async (model, prompt, abortSignal) => {
  const r = await generateText({
    model,
    prompt,
    abortSignal,
    maxOutputTokens: 300,
    maxRetries: 1,
  });
  const { inputTokens, outputTokens } = r.totalUsage ?? r.usage;
  const cost = Number(r.providerMetadata?.gateway?.cost);
  return {
    text: r.text.trim(),
    usage: {
      model,
      ...(inputTokens === undefined ? {} : { inputTokens }),
      ...(outputTokens === undefined ? {} : { outputTokens }),
      ...(Number.isFinite(cost) ? { costUsd: cost } : {}),
    },
  };
};
