import { isIP } from "node:net";
import type { FastifyServerOptions } from "fastify";
import { integerInRange } from "./media-processing.js";

export type RateLimitBucketName =
  | "preAuth"
  | "mediaRegister"
  | "uploadIp"
  | "uploadProject"
  | "mediaStatus"
  | "mediaDelivery"
  | "projectRead"
  | "projectWrite"
  | "dashboardRead"
  | "dashboardWrite";

export interface RateLimitRule {
  max: number;
  windowMs: number;
}

export interface RateLimitConfig {
  keyPrefix: string;
  trustProxy: false | string[];
  redisCommandTimeoutMs: number;
  redisConnectTimeoutMs: number;
  buckets: Record<RateLimitBucketName, RateLimitRule>;
}

const KEY_PREFIX_PATTERN = /^[a-zA-Z0-9][a-zA-Z0-9:_-]{0,63}$/;
const MAX_WINDOW_MS = 60 * 60 * 1000;
const MIN_WINDOW_MS = 1_000;
const MAX_LIMIT = 1_000_000;

export const LOG_REDACT_PATHS = [
  "req.headers.authorization",
  'req.headers["x-api-key"]',
  "req.headers.cookie",
  'req.headers["proxy-authorization"]',
  'res.headers["set-cookie"]',
  "headers.authorization",
  'headers["x-api-key"]',
  "headers.cookie",
  'headers["proxy-authorization"]',
] as const;

function parseTrustProxyEntry(entry: string): string {
  if (!entry || entry !== entry.trim() || entry === "*" || entry === "true") {
    throw new Error("TRUST_PROXY must contain explicit proxy IP or CIDR entries");
  }

  const slash = entry.indexOf("/");
  if (slash === -1) {
    if (isIP(entry) === 0) {
      throw new Error("TRUST_PROXY contains an invalid IP address");
    }
    return entry;
  }

  if (entry.indexOf("/", slash + 1) !== -1) {
    throw new Error("TRUST_PROXY contains an invalid CIDR entry");
  }

  const address = entry.slice(0, slash);
  const rawPrefix = entry.slice(slash + 1);
  const family = isIP(address);
  if (family === 0 || !/^\d+$/.test(rawPrefix)) {
    throw new Error("TRUST_PROXY contains an invalid CIDR entry");
  }

  const prefix = Number(rawPrefix);
  const maxPrefix = family === 4 ? 32 : 128;
  // Reject catch-all prefixes like 0.0.0.0/0 or ::/0.
  if (prefix < 1 || prefix > maxPrefix) {
    throw new Error("TRUST_PROXY CIDR prefix must be between 1 and the address bit width");
  }

  return entry;
}

export function parseTrustProxyConfig(
  raw: string | undefined,
): false | string[] {
  if (raw === undefined || raw.trim() === "" || raw.trim().toLowerCase() === "false") {
    return false;
  }
  const entries = raw.split(",").map((part) => part.trim());
  if (entries.some((part) => part === "")) {
    throw new Error("TRUST_PROXY must contain explicit proxy IP or CIDR entries");
  }
  return [...new Set(entries.map(parseTrustProxyEntry))];
}

function parseKeyPrefix(raw: string | undefined): string {
  if (raw === undefined || raw === "") {
    return "lumen:rl";
  }
  if (!KEY_PREFIX_PATTERN.test(raw)) {
    throw new Error(
      "RATE_LIMIT_KEY_PREFIX must be 1-64 alphanumeric, ':', '_', or '-' characters",
    );
  }
  return raw;
}

function settingFromEnv(
  env: NodeJS.ProcessEnv,
  name: string,
  fallback: number,
  max: number,
  min = 1,
): number {
  const raw = env[name];
  if (raw === undefined) {
    return fallback;
  }
  if (!/^\d+$/.test(raw.trim())) {
    throw new Error(`${name} must be a decimal integer`);
  }
  return integerInRange(name, Number(raw.trim()), min, max);
}

export function getRateLimitConfig(
  env: NodeJS.ProcessEnv = process.env,
): RateLimitConfig {
  const windowMs = settingFromEnv(
    env,
    "RATE_LIMIT_WINDOW_MS",
    60_000,
    MAX_WINDOW_MS,
    MIN_WINDOW_MS,
  );

  const rule = (name: string, fallback: number): RateLimitRule => ({
    max: settingFromEnv(env, name, fallback, MAX_LIMIT),
    windowMs,
  });

  return {
    keyPrefix: parseKeyPrefix(env.RATE_LIMIT_KEY_PREFIX),
    trustProxy: parseTrustProxyConfig(env.TRUST_PROXY),
    redisCommandTimeoutMs: settingFromEnv(
      env,
      "RATE_LIMIT_REDIS_COMMAND_TIMEOUT_MS",
      1_000,
      10_000,
      50,
    ),
    redisConnectTimeoutMs: settingFromEnv(
      env,
      "RATE_LIMIT_REDIS_CONNECT_TIMEOUT_MS",
      2_000,
      10_000,
      100,
    ),
    buckets: {
      preAuth: rule("RATE_LIMIT_PRE_AUTH_MAX", 120),
      mediaRegister: rule("RATE_LIMIT_REGISTER_MAX", 20),
      uploadIp: rule("RATE_LIMIT_UPLOAD_IP_MAX", 30),
      uploadProject: rule("RATE_LIMIT_UPLOAD_PROJECT_MAX", 20),
      mediaStatus: rule("RATE_LIMIT_STATUS_MAX", 120),
      mediaDelivery: rule("RATE_LIMIT_DELIVERY_MAX", 60),
      projectRead: rule("RATE_LIMIT_PROJECT_READ_MAX", 60),
      projectWrite: rule("RATE_LIMIT_PROJECT_WRITE_MAX", 30),
      dashboardRead: rule("RATE_LIMIT_DASHBOARD_READ_MAX", 60),
      dashboardWrite: rule("RATE_LIMIT_DASHBOARD_WRITE_MAX", 15),
    },
  };
}

export function applyLogRedaction(
  logger: FastifyServerOptions["logger"],
): FastifyServerOptions["logger"] {
  if (logger === false || logger === undefined) {
    return logger;
  }
  if (logger === true) {
    return {
      redact: {
        paths: [...LOG_REDACT_PATHS],
        censor: "[Redacted]",
      },
    };
  }
  if (typeof logger !== "object") {
    return logger;
  }

  const loggerObj = logger as Record<string, unknown>;
  const existing = loggerObj.redact;
  const existingPaths = Array.isArray(existing)
    ? existing.filter((item): item is string => typeof item === "string")
    : existing &&
        typeof existing === "object" &&
        Array.isArray((existing as Record<string, unknown>).paths)
      ? ((existing as Record<string, unknown>).paths as unknown[]).filter(
          (item): item is string => typeof item === "string",
        )
      : [];
  const mergedPaths = [...new Set([...LOG_REDACT_PATHS, ...existingPaths])];
  const redact =
    existing && typeof existing === "object" && !Array.isArray(existing)
      ? { ...(existing as Record<string, unknown>), paths: mergedPaths }
      : { paths: mergedPaths, censor: "[Redacted]" };

  return {
    ...loggerObj,
    redact,
  } as FastifyServerOptions["logger"];
}
