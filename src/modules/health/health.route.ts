import type { FastifyPluginAsync } from "fastify";
import type { QueryConfig } from "pg";
import { DEFAULT_READINESS_CHECK_TIMEOUT_MS } from "../../config/pipeline-reliability.js";
import type { RedisReadinessChecker } from "./redis-readiness.js";

interface BoundedQueryConfig extends QueryConfig {
  query_timeout?: number;
}

export interface HealthRoutesOptions {
  redisChecker?: RedisReadinessChecker | undefined;
  timeoutMs?: number | undefined;
}

const NO_CACHE_HEADER = "no-store, no-cache, must-revalidate, proxy-revalidate";

async function checkDatabase(
  db: Pick<Parameters<FastifyPluginAsync>[0]["db"], "query"> | undefined,
  timeoutMs: number,
): Promise<boolean> {
  if (!db) {
    return false;
  }
  const query: BoundedQueryConfig = {
    text: "SELECT 1;",
    query_timeout: timeoutMs,
  };
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      db.query(query).then(() => true),
      new Promise<boolean>((resolve) => {
        timer = setTimeout(resolve, timeoutMs, false);
        timer.unref();
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

async function checkRedis(
  redisChecker: RedisReadinessChecker | undefined,
): Promise<boolean> {
  if (!redisChecker) {
    return false;
  }
  return await redisChecker.check();
}

export const healthRoutes: FastifyPluginAsync<HealthRoutesOptions> = async (
  fastify,
  options,
) => {
  const timeoutMs = options.timeoutMs ?? DEFAULT_READINESS_CHECK_TIMEOUT_MS;

  fastify.get("/health", async (_request, reply) => {
    reply.header("Cache-Control", NO_CACHE_HEADER);
    return {
      status: "ok",
      service: "lumen",
      timestamp: new Date().toISOString(),
    };
  });

  fastify.get("/ready", async (_request, reply) => {
    reply.header("Cache-Control", NO_CACHE_HEADER);
    const [dbResult, redisResult] = await Promise.allSettled([
      checkDatabase(fastify.db, timeoutMs),
      checkRedis(options.redisChecker),
    ]);

    const databaseOk = dbResult.status === "fulfilled" && dbResult.value === true;
    const redisOk =
      redisResult.status === "fulfilled" && redisResult.value === true;

    if (!databaseOk) {
      fastify.log.error(
        dbResult.status === "rejected" ? dbResult.reason : undefined,
        "Database readiness check failed",
      );
    }
    if (!redisOk) {
      fastify.log.error(
        redisResult.status === "rejected" ? redisResult.reason : undefined,
        "Redis readiness check failed",
      );
    }

    const checks = {
      database: databaseOk ? "ok" : "error",
      redis: redisOk ? "ok" : "error",
    } as const;

    if (databaseOk && redisOk) {
      return {
        status: "ready",
        service: "lumen",
        checks,
        timestamp: new Date().toISOString(),
      };
    }

    return reply.status(503).send({
      status: "not_ready",
      service: "lumen",
      checks,
      timestamp: new Date().toISOString(),
    });
  });
};

export default healthRoutes;
