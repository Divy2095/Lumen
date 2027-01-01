import Fastify, {
  type FastifyInstance,
  type FastifyServerOptions,
  type FastifyError,
} from "fastify";
import cors from "@fastify/cors";
import databasePlugin from "./plugins/database.js";
import authenticatePlugin from "./plugins/authenticate.js";
import clerkAuthPlugin, {
  type ClerkService,
} from "./modules/auth/clerk.service.js";
import { browserProjectRoutes } from "./modules/browser/browser-project.route.js";
import { browserMediaRoutes } from "./modules/browser/browser-media.route.js";
import { dashboardRoutes } from "./modules/browser/dashboard.route.js";
import { getCorsConfig } from "./config/cors.js";
import { applyLogRedaction, getRateLimitConfig } from "./config/rate-limit.js";
import rateLimitPlugin, { type RateLimiter } from "./plugins/rate-limit.js";
import { getPipelineReliabilityConfig } from "./config/pipeline-reliability.js";
import { healthRoutes } from "./modules/health/health.route.js";
import {
  createRedisReadinessChecker,
  type RedisReadinessChecker,
} from "./modules/health/redis-readiness.js";
import { mediaRoutes } from "./modules/media/media.route.js";
import {
  browserMediaRouteStorageOptions,
  createStorageRuntime,
  mediaRouteStorageOptions,
  type StorageRuntime,
} from "./shared/storage/storage-runtime.js";

export interface BuildAppOptions extends FastifyServerOptions {
  skipDatabase?: boolean;
  /** In-process verification service injection for deterministic tests, never request-controlled. */
  clerkService?: ClerkService | null;
  /** Optional caller-owned storage runtime override for deterministic tests; defaults to environment selection. */
  storageRuntime?: StorageRuntime;
  /** Optional caller-owned rate limiter override for deterministic tests. */
  rateLimiter?: RateLimiter;
  /** Optional caller-owned Redis readiness checker override for deterministic tests. */
  readinessRedis?: RedisReadinessChecker;
}

export function buildApp(opts: BuildAppOptions = {}): FastifyInstance {
  const {
    skipDatabase,
    clerkService,
    storageRuntime: providedStorageRuntime,
    rateLimiter,
    readinessRedis: providedReadinessRedis,
    ...fastifyOpts
  } = opts;
  const rateLimitConfig = getRateLimitConfig();
  const logger = applyLogRedaction(fastifyOpts.logger);
  const app = Fastify({
    ...fastifyOpts,
    trustProxy: fastifyOpts.trustProxy ?? rateLimitConfig.trustProxy,
    ...(logger !== undefined ? { logger } : {}),
  });

  const corsConfig = getCorsConfig();
  app.register(cors, {
    origin: [...corsConfig.allowedOrigins],
    methods: ["GET", "POST", "PUT", "PATCH"],
    allowedHeaders: ["Authorization", "Content-Type", "Range"],
    exposedHeaders: ["Accept-Ranges", "Content-Range", "Retry-After"],
    credentials: false,
    maxAge: 600,
  });

  if (rateLimiter !== undefined) {
    app.register(rateLimitPlugin, { limiter: rateLimiter });
  } else if (!skipDatabase) {
    app.register(rateLimitPlugin, { config: rateLimitConfig });
  }

  app.register(
    clerkAuthPlugin,
    clerkService === undefined ? {} : { service: clerkService },
  );

  // Content type parser for raw binary streaming uploads.
  // Supports video/mp4 with media parameters (e.g. codecs, charset) and application/octet-stream.
  // Passing null streams directly to request.raw without buffering in memory.
  const rawStreamParser = (
    _req: any,
    _payload: any,
    done: (err: Error | null) => void,
  ) => {
    done(null);
  };

  app.addContentTypeParser(/^video\/mp4/i, rawStreamParser);
  app.addContentTypeParser("application/octet-stream", rawStreamParser);

  // Centralized error handler ensuring internal errors are sanitized
  // and appropriate client error codes are preserved.
  app.setErrorHandler((error: FastifyError, request, reply) => {
    if (
      error.code === "FST_ERR_CTP_INVALID_MEDIA_TYPE" ||
      error.statusCode === 415
    ) {
      return reply.status(415).send({
        error: "unsupported_media_type",
        message: "Content-Type must be video/mp4 or application/octet-stream",
      });
    }

    if (error.validation) {
      return reply.status(400).send({
        error: "validation_error",
        message: error.message,
      });
    }

    if (error.statusCode && error.statusCode < 500) {
      return reply.status(error.statusCode).send({
        error: (error as any).error ?? "client_error",
        message: error.message,
      });
    }

    request.log.error({ err: error }, "Internal server error");
    return reply.status(500).send({
      error: "internal_error",
      message: "An internal error occurred",
    });
  });

  if (!skipDatabase) {
    const storageRuntime = providedStorageRuntime ?? createStorageRuntime();
    const ownsStorageRuntime = providedStorageRuntime === undefined;
    try {
      if (ownsStorageRuntime) {
        app.addHook("onClose", async () => {
          storageRuntime.close();
        });
      }
      app.register(databasePlugin);
      app.register(authenticatePlugin);
      app.register(mediaRoutes, mediaRouteStorageOptions(storageRuntime));
      app.register(browserProjectRoutes);
      app.register(
        browserMediaRoutes,
        browserMediaRouteStorageOptions(storageRuntime),
      );
      app.register(dashboardRoutes, {
        target: { database: process.env.PGDATABASE ?? "lumen", role: process.env.PGUSER ?? "lumen" },
      });
    } catch (err) {
      if (ownsStorageRuntime) {
        storageRuntime.close();
      }
      throw err;
    }
  }

  let readinessRedis = providedReadinessRedis;
  let readinessTimeoutMs: number | undefined;
  if (!skipDatabase && readinessRedis === undefined) {
    const reliabilityConfig = getPipelineReliabilityConfig();
    readinessTimeoutMs = reliabilityConfig.readinessCheckTimeoutMs;
    readinessRedis = createRedisReadinessChecker({
      timeoutMs: readinessTimeoutMs,
    });
    const ownedReadinessRedis = readinessRedis;
    app.addHook("onClose", async () => {
      await ownedReadinessRedis.close?.();
    });
  }

  app.register(healthRoutes, {
    redisChecker: readinessRedis,
    ...(readinessTimeoutMs !== undefined
      ? { timeoutMs: readinessTimeoutMs }
      : {}),
  });

  return app;
}

export default buildApp;
