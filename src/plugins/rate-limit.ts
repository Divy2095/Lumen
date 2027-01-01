import type {
  FastifyInstance,
  FastifyPluginAsync,
  FastifyReply,
  FastifyRequest,
} from "fastify";
import fp from "fastify-plugin";
import type { Redis } from "ioredis";
import {
  getRateLimitConfig,
  type RateLimitBucketName,
  type RateLimitConfig,
} from "../config/rate-limit.js";
import {
  closeRedisConnection,
  createRedisConnection,
} from "../config/redis.js";
import { hashSha256 } from "../shared/crypto.js";

export type RateLimitDecision =
  | { allowed: true }
  | { allowed: false; retryAfterSeconds: number; unavailable?: false }
  | { allowed: false; unavailable: true };

export interface RateLimitStore {
  consume(
    key: string,
    limit: number,
    windowMs: number,
  ): Promise<RateLimitDecision>;
  close?(): Promise<void>;
}

export interface RateLimiter {
  check(
    bucket: RateLimitBucketName,
    subject: string,
  ): Promise<RateLimitDecision>;
  close?(): Promise<void>;
}

export interface RateLimitRedisClient {
  status: Redis["status"];
  connect(): Promise<unknown>;
  eval(
    script: string,
    numKeys: number,
    key: string,
    windowMs: number,
  ): Promise<unknown>;
  quit(): Promise<"OK">;
  disconnect(): void;
}

declare module "fastify" {
  interface FastifyInstance {
    rateLimiter?: RateLimiter;
  }
}

export const RATE_LIMIT_LUA_SCRIPT = [
  "local current = redis.call('INCR', KEYS[1])",
  "local ttl = redis.call('PTTL', KEYS[1])",
  "if current == 1 or ttl < 0 then",
  "  redis.call('PEXPIRE', KEYS[1], ARGV[1])",
  "  ttl = tonumber(ARGV[1])",
  "end",
  "return {current, ttl}",
].join("\n");

function withTimeout<T>(promise: Promise<T>, timeoutMs: number): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new Error("Rate limit backend timeout"));
    }, timeoutMs);
    timer.unref();
    promise.then(
      (value) => {
        clearTimeout(timer);
        resolve(value);
      },
      (error) => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

function parseScriptResult(raw: unknown, limit: number): RateLimitDecision {
  if (!Array.isArray(raw) || raw.length !== 2) {
    return { allowed: false, unavailable: true };
  }
  const current = Number(raw[0]);
  const ttlMs = Number(raw[1]);
  if (
    !Number.isFinite(current) ||
    current < 1 ||
    !Number.isFinite(ttlMs)
  ) {
    return { allowed: false, unavailable: true };
  }
  if (current <= limit) {
    return { allowed: true };
  }
  return {
    allowed: false,
    retryAfterSeconds: Math.max(1, Math.ceil(Math.max(1, ttlMs) / 1000)),
  };
}

export class RedisRateLimitStore implements RateLimitStore {
  private readonly client: RateLimitRedisClient;
  private readonly ownsClient: boolean;
  private readonly commandTimeoutMs: number;
  private readonly connectTimeoutMs: number;
  private connecting?: Promise<unknown> | undefined;

  constructor(
    config: Pick<
      RateLimitConfig,
      "redisCommandTimeoutMs" | "redisConnectTimeoutMs"
    >,
    client?: RateLimitRedisClient,
  ) {
    this.commandTimeoutMs = config.redisCommandTimeoutMs;
    this.connectTimeoutMs = config.redisConnectTimeoutMs;
    this.ownsClient = client === undefined;
    this.client =
      client ??
      createRedisConnection({
        lazyConnect: true,
        maxRetriesPerRequest: 0,
        enableOfflineQueue: false,
        connectTimeout: config.redisConnectTimeoutMs,
        commandTimeout: config.redisCommandTimeoutMs,
        retryStrategy: (times: number) => Math.min(times * 200, 5_000),
      });
  }

  async consume(
    key: string,
    limit: number,
    windowMs: number,
  ): Promise<RateLimitDecision> {
    try {
      if (this.client.status === "wait") {
        this.connecting = withTimeout(
          this.client.connect(),
          this.connectTimeoutMs,
        ).finally(() => {
          this.connecting = undefined;
        });
      }
      await this.connecting;
      if (this.client.status !== "ready") {
        return { allowed: false, unavailable: true };
      }
      const raw = await withTimeout(
        this.client.eval(RATE_LIMIT_LUA_SCRIPT, 1, key, windowMs),
        this.commandTimeoutMs,
      );
      return parseScriptResult(raw, limit);
    } catch {
      return { allowed: false, unavailable: true };
    }
  }

  async close(): Promise<void> {
    if (!this.ownsClient) {
      return;
    }
    await closeRedisConnection(this.client);
  }
}

export function createRateLimiter(
  config: RateLimitConfig,
  store: RateLimitStore = new RedisRateLimitStore(config),
): RateLimiter {
  return {
    async check(
      bucket: RateLimitBucketName,
      subject: string,
    ): Promise<RateLimitDecision> {
      const rule = config.buckets[bucket];
      const key = `${config.keyPrefix}:${bucket}:${hashSha256(subject)}`;
      return store.consume(key, rule.max, rule.windowMs);
    },
    async close(): Promise<void> {
      await store.close?.();
    },
  };
}

export function normalizeClientIp(rawIp: string | undefined): string {
  if (!rawIp || typeof rawIp !== "string") {
    return "unknown";
  }
  const trimmed = rawIp.trim();
  if (!trimmed) {
    return "unknown";
  }
  if (trimmed.toLowerCase().startsWith("::ffff:")) {
    return trimmed.slice(7);
  }
  return trimmed;
}

export interface EnforceRateLimitOptions {
  bucket: RateLimitBucketName;
  subject: string;
  failClosed: boolean;
  closeOnReject?: boolean;
}

/**
 * Checks a rate-limit bucket and sends the standardized 429/503 reply when rejected.
 * Returns true if the request is permitted to proceed, false if a reply was sent.
 */
export async function enforceRateLimit(
  fastify: FastifyInstance,
  reply: FastifyReply,
  options: EnforceRateLimitOptions,
): Promise<boolean> {
  const limiter = fastify.rateLimiter;
  if (!limiter) {
    return true;
  }

  let decision: RateLimitDecision;
  try {
    decision = await limiter.check(options.bucket, options.subject);
  } catch {
    decision = { allowed: false, unavailable: true };
  }

  if (decision.allowed) {
    return true;
  }

  if (decision.unavailable) {
    fastify.log.warn(
      { bucket: options.bucket, failClosed: options.failClosed },
      "Rate limit backend unavailable",
    );
    if (!options.failClosed) {
      return true;
    }
    if (options.closeOnReject) {
      reply.header("Connection", "close");
    }
    await reply.status(503).send({
      error: "rate_limit_unavailable",
      message: "Rate limiting is temporarily unavailable.",
    });
    return false;
  }

  reply.header("Retry-After", String(decision.retryAfterSeconds));
  reply.header("Cache-Control", "no-store");
  if (options.closeOnReject) {
    reply.header("Connection", "close");
  }
  await reply.status(429).send({
    error: "rate_limited",
    message: "Too many requests. Please retry later.",
  });
  return false;
}

export function preAuthRateLimit(
  fastify: FastifyInstance,
  failClosed: boolean,
  bucket: RateLimitBucketName = "preAuth",
) {
  return async (request: FastifyRequest, reply: FastifyReply): Promise<void> => {
    await enforceRateLimit(fastify, reply, {
      bucket,
      subject: `ip:${normalizeClientIp(request.ip)}`,
      failClosed,
    });
  };
}

export function projectRateLimit(
  fastify: FastifyInstance,
  bucket: RateLimitBucketName,
  failClosed: boolean,
  getProjectId: (request: FastifyRequest) => string | undefined,
) {
  return async (request: FastifyRequest, reply: FastifyReply): Promise<void> => {
    const projectId = getProjectId(request);
    if (!projectId) {
      return;
    }
    await enforceRateLimit(fastify, reply, {
      bucket,
      subject: `project:${projectId}`,
      failClosed,
    });
  };
}

export interface RateLimitPluginOptions {
  limiter?: RateLimiter;
  config?: RateLimitConfig;
}

const rateLimitPluginImpl: FastifyPluginAsync<RateLimitPluginOptions> = async (
  fastify,
  options,
) => {
  const ownsLimiter = options.limiter === undefined;
  const limiter =
    options.limiter ?? createRateLimiter(options.config ?? getRateLimitConfig());

  fastify.decorate("rateLimiter", limiter);

  if (ownsLimiter) {
    fastify.addHook("onClose", async () => {
      await limiter.close?.();
    });
  }
};

export const rateLimitPlugin = fp(rateLimitPluginImpl, {
  name: "rate-limit",
});

export default rateLimitPlugin;
