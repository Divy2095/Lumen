import type { Redis } from "ioredis";
import {
  DEFAULT_READINESS_CHECK_TIMEOUT_MS,
  MAX_READINESS_CHECK_TIMEOUT_MS,
} from "../../config/pipeline-reliability.js";
import { integerInRange } from "../../config/media-processing.js";
import { createRedisConnection, getRedisConfig } from "../../config/redis.js";

export interface RedisReadinessClient {
  status: Redis["status"];
  connect(): Promise<unknown>;
  ping(): Promise<string>;
  disconnect(): void;
}

export interface RedisReadinessChecker {
  check(): Promise<boolean>;
  close?(): Promise<void>;
}

export interface RedisReadinessCheckerOptions {
  timeoutMs?: number | undefined;
  clientFactory?: (() => RedisReadinessClient) | undefined;
}

function withBoundedTimeout<T>(
  promise: Promise<T>,
  timeoutMs: number,
): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new Error("Redis readiness check timeout"));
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

/**
 * Bounded, single-flight Redis readiness probe reusing the existing ioredis
 * configuration. Uses lazy connect and disables background retries so startup
 * and outages never cause reconnect storms or leaked timers/sockets.
 */
export function createRedisReadinessChecker(
  options: RedisReadinessCheckerOptions = {},
): RedisReadinessChecker {
  const timeoutMs = integerInRange(
    "READINESS_CHECK_TIMEOUT_MS",
    options.timeoutMs ?? DEFAULT_READINESS_CHECK_TIMEOUT_MS,
    100,
    MAX_READINESS_CHECK_TIMEOUT_MS,
  );

  // Validate Redis env settings eagerly without opening any socket.
  if (options.clientFactory === undefined) {
    getRedisConfig();
  }

  const createClient =
    options.clientFactory ??
    (() =>
      createRedisConnection({
        lazyConnect: true,
        maxRetriesPerRequest: 0,
        enableOfflineQueue: false,
        enableReadyCheck: false,
        autoResendUnfulfilledCommands: false,
        connectTimeout: timeoutMs,
        commandTimeout: timeoutMs,
        retryStrategy: () => null,
      }));

  let client: RedisReadinessClient | undefined;
  let inFlight: Promise<boolean> | undefined;
  let closed = false;

  const disposeClient = (): void => {
    const current = client;
    client = undefined;
    if (!current) return;
    try {
      current.disconnect();
    } catch {
      // Best-effort socket/timer cleanup.
    }
  };

  const runProbe = async (): Promise<boolean> => {
    if (closed) {
      return false;
    }

    if (
      client &&
      (client.status === "end" ||
        client.status === "close" ||
        client.status === "reconnecting")
    ) {
      disposeClient();
    }

    const activeClient = (client ??= createClient());
    const deadline = performance.now() + timeoutMs;
    try {
      if (activeClient.status === "wait") {
        await withBoundedTimeout(activeClient.connect(), timeoutMs);
      }
      if (closed || client !== activeClient || activeClient.status !== "ready") {
        disposeClient();
        return false;
      }
      const remainingMs = deadline - performance.now();
      if (remainingMs <= 0) {
        disposeClient();
        return false;
      }
      const reply = await withBoundedTimeout(activeClient.ping(), remainingMs);
      if (reply !== "PONG") {
        disposeClient();
        return false;
      }
      return true;
    } catch {
      if (client === activeClient) {
        disposeClient();
      } else {
        try {
          activeClient.disconnect();
        } catch {
          // Best-effort cleanup.
        }
      }
      return false;
    }
  };

  return {
    check(): Promise<boolean> {
      if (closed) {
        return Promise.resolve(false);
      }
      if (inFlight) {
        return inFlight;
      }
      const promise = runProbe().finally(() => {
        if (inFlight === promise) {
          inFlight = undefined;
        }
      });
      inFlight = promise;
      return promise;
    },
    async close(): Promise<void> {
      closed = true;
      disposeClient();
      await inFlight?.catch(() => {});
    },
  };
}
