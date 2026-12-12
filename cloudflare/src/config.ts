import type { SyncHub } from "./hub";
import { validNamespace } from "./auth";
import { record } from "./protocol";

export interface Variables {
  TAU_SYNC_TOKEN?: string;
  TAU_SYNC_TOKENS?: string;
  TAU_SYNC_NAMESPACE?: string;
  TAU_SYNC_RETENTION?: string;
  TAU_SYNC_AUTH_TIMEOUT?: string;
  TAU_SYNC_HEARTBEAT?: string;
  TAU_SYNC_IDLE_TIMEOUT?: string;
  TAU_SYNC_MAX_OBJECT_BYTES?: string;
  TAU_SYNC_RATE_LIMIT?: string;
  TAU_SYNC_MAX_CONNECTIONS?: string;
}
export interface Env extends Variables {
  BLOBS: R2Bucket;
  HUB: DurableObjectNamespace<SyncHub>;
}
export interface Config {
  tokens: Map<string, string[]>;
  retentionMs: number;
  authTimeoutMs: number;
  heartbeatMs: number;
  idleTimeoutMs: number;
  maxObjectBytes: number;
  rateLimit: number;
  maxConnections: number;
}

function duration(text: string | undefined, fallback: number): number {
  if (!text) return fallback;
  const units: Record<string, number> = {
    ns: 1e-6,
    us: 0.001,
    µs: 0.001,
    μs: 0.001,
    ms: 1,
    s: 1000,
    m: 60_000,
    h: 3_600_000,
  };
  let consumed = "",
    total = 0;
  for (const part of text
    .replace(/^\+/, "")
    .matchAll(/(\d+(?:\.\d*)?|\.\d+)(ns|us|µs|μs|ms|s|m|h)/g)) {
    consumed += part[0];
    total += Number(part[1]) * units[part[2]];
  }
  if (consumed !== text.replace(/^\+/, "") || !Number.isSafeInteger(total) || total <= 0)
    throw new Error("invalid_duration_configuration");
  return total;
}
function capacity(text: string | undefined, fallback: number, maximum: number): number {
  if (!text) return fallback;
  const number = Number(text);
  if (!/^\d+$/.test(text) || !Number.isSafeInteger(number) || number < 1 || number > maximum)
    throw new Error("invalid_capacity");
  return number;
}

export function loadConfig(env: Variables): Config {
  const tokens = new Map<string, string[]>();
  if (env.TAU_SYNC_TOKENS) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(env.TAU_SYNC_TOKENS);
    } catch {
      throw new Error("invalid_token_configuration");
    }
    if (!record(parsed)) throw new Error("invalid_token_configuration");
    for (const [token, names] of Object.entries(parsed)) {
      if (
        !Array.isArray(names) ||
        !names.length ||
        !names.every(name => typeof name === "string" && validNamespace(name))
      )
        throw new Error("invalid_token_configuration");
      tokens.set(token, names);
    }
  }
  if (env.TAU_SYNC_TOKEN) tokens.set(env.TAU_SYNC_TOKEN, [env.TAU_SYNC_NAMESPACE || "default"]);
  if (!tokens.size) throw new Error("access_token_required");
  for (const [token, names] of tokens)
    if (
      new TextEncoder().encode(token).length < 32 ||
      /[\r\n]/.test(token) ||
      !names.every(validNamespace)
    )
      throw new Error("invalid_token_configuration");
  const config: Config = {
    tokens,
    retentionMs: duration(env.TAU_SYNC_RETENTION, 168 * 3_600_000),
    authTimeoutMs: duration(env.TAU_SYNC_AUTH_TIMEOUT, 5000),
    heartbeatMs: duration(env.TAU_SYNC_HEARTBEAT, 15_000),
    idleTimeoutMs: duration(env.TAU_SYNC_IDLE_TIMEOUT, 45_000),
    maxObjectBytes: capacity(env.TAU_SYNC_MAX_OBJECT_BYTES, 96 * 1024 * 1024, 96 * 1024 * 1024),
    rateLimit: capacity(env.TAU_SYNC_RATE_LIMIT, 500, 100_000),
    maxConnections: capacity(env.TAU_SYNC_MAX_CONNECTIONS, 1024, 100_000),
  };
  if (config.idleTimeoutMs <= config.heartbeatMs)
    throw new Error("idle_timeout_must_exceed_heartbeat");
  return config;
}
