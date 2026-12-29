import { createMediaWorker, defaultWorkerLogger } from "./worker.js";
import { MEDIA_PROCESSING_QUEUE } from "./queue.js";
import { getRedisConfig } from "../config/redis.js";
import { createDatabasePool } from "../database/pool.js";
import { defaultStorageService } from "../shared/storage/local-storage.service.js";
import {
  createStorageRuntime,
  workerStorageOptions,
} from "../shared/storage/storage-runtime.js";

const SHUTDOWN_TIMEOUT_MS = 10000;

async function startWorker(): Promise<void> {
  const logger = defaultWorkerLogger;
  let redisConfig: ReturnType<typeof getRedisConfig>;
  let storageRuntime: ReturnType<typeof createStorageRuntime>;
  try {
    redisConfig = getRedisConfig();
    storageRuntime = createStorageRuntime();
    await defaultStorageService.init();
    for (const dest of storageRuntime.destinations.values()) {
      if (
        dest.backend === "local" &&
        dest.localStorage !== defaultStorageService
      ) {
        await dest.localStorage.init();
      }
    }
  } catch (err) {
    logger.error({ err }, "Invalid worker configuration");
    process.exit(1);
  }

  logger.info(
    {
      queue: MEDIA_PROCESSING_QUEUE,
      redisHost: redisConfig.host,
      redisPort: redisConfig.port,
      storageBackend: storageRuntime.backend,
      defaultDestinationId: storageRuntime.defaultDestinationId,
      ...(storageRuntime.hasS3Destinations
        ? { concurrency: storageRuntime.workerConcurrency }
        : {}),
      pid: process.pid,
    },
    "Starting Lumen media processing worker",
  );

  let db: ReturnType<typeof createDatabasePool> | undefined;
  let worker: ReturnType<typeof createMediaWorker> | undefined;
  try {
    db = createDatabasePool();
    worker = createMediaWorker({
      db,
      ...workerStorageOptions(storageRuntime),
    });
  } catch (err) {
    logger.error({ err }, "Failed to start Lumen media processing worker");
    await worker?.close().catch(() => {});
    await db?.end().catch(() => {});
    try {
      storageRuntime.close();
    } catch {
      // Best-effort SDK client cleanup on startup failure.
    }
    process.exit(1);
  }

  const activeDb = db;
  const activeWorker = worker;
  let isShuttingDown = false;

  const shutdown = async (signal: NodeJS.Signals): Promise<void> => {
    if (isShuttingDown) {
      logger.warn(
        { signal },
        "Worker shutdown already in progress; ignoring duplicate signal",
      );
      return;
    }
    isShuttingDown = true;
    logger.info(
      { signal },
      "Received termination signal; starting graceful worker shutdown",
    );

    const forceShutdownTimer = setTimeout(() => {
      logger.error(
        { timeoutMs: SHUTDOWN_TIMEOUT_MS },
        "Worker graceful shutdown timed out; forcing exit",
      );
      process.exit(1);
    }, SHUTDOWN_TIMEOUT_MS);
    forceShutdownTimer.unref();

    let exitCode = 0;
    try {
      await activeWorker.close();
    } catch (err) {
      exitCode = 1;
      logger.error({ err }, "Error closing media processing worker");
    }
    try {
      await activeDb.end();
    } catch (err) {
      exitCode = 1;
      logger.error({ err }, "Error closing database pool");
    }
    try {
      storageRuntime.close();
    } catch (err) {
      exitCode = 1;
      logger.error({ err }, "Error closing storage runtime client");
    }
    clearTimeout(forceShutdownTimer);
    if (exitCode === 0) {
      logger.info(
        {},
        "Worker gracefully stopped, database pool, Redis, and storage client closed",
      );
    }
    process.exit(exitCode);
  };

  const signals: readonly NodeJS.Signals[] = ["SIGINT", "SIGTERM"];
  for (const signal of signals) {
    process.on(signal, () => {
      void shutdown(signal);
    });
  }

  activeWorker.on("ready", () => {
    logger.info(
      { queue: MEDIA_PROCESSING_QUEUE },
      "Lumen media processing worker is ready and waiting for jobs",
    );
  });
}

void startWorker();
