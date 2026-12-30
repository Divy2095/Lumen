import { createDatabasePool } from "../database/pool.js";
import { integerSetting, MAX_TIMER_MS } from "../config/media-processing.js";
import { ExportCleanupService } from "../modules/media/export-cleanup.service.js";
import { defaultStorageService } from "../shared/storage/local-storage.service.js";
import { createStorageRuntime } from "../shared/storage/storage-runtime.js";
import { defaultWorkerLogger, type WorkerLogger } from "./worker.js";

const SHUTDOWN_TIMEOUT_MS = 10_000;

export interface ExportCleanupRunnerOptions {
  pollIntervalMs?: number | undefined;
  batchSize?: number | undefined;
  logger?: WorkerLogger | undefined;
}

export class ExportCleanupRunner {
  readonly pollIntervalMs: number;
  readonly batchSize: number;
  readonly logger: WorkerLogger;

  private isRunning = false;
  private pollTimer: NodeJS.Timeout | null = null;
  private inFlightPromise: Promise<void> | null = null;
  private abortController: AbortController | null = null;

  constructor(
    private readonly service: Pick<ExportCleanupService, "runPass">,
    options: ExportCleanupRunnerOptions = {},
  ) {
    this.pollIntervalMs = integerSetting(
      "EXPORT_CLEANUP_POLL_INTERVAL_MS",
      options.pollIntervalMs,
      60_000,
      MAX_TIMER_MS,
    );
    this.batchSize = integerSetting(
      "EXPORT_CLEANUP_BATCH_SIZE",
      options.batchSize,
      50,
      500,
    );
    this.logger = options.logger ?? defaultWorkerLogger;
  }

  start(
    onFatalError: (error: unknown) => void = (error) => {
      throw error;
    },
  ): void {
    if (this.isRunning) return;
    this.isRunning = true;
    this.abortController = new AbortController();
    this.logger.info(
      {
        component: "export-cleanup",
        pollIntervalMs: this.pollIntervalMs,
        batchSize: this.batchSize,
      },
      "Export cleanup runner started",
    );
    this.scheduleNext(0, onFatalError);
  }

  async stop(): Promise<void> {
    if (!this.isRunning && !this.inFlightPromise) return;
    this.isRunning = false;
    this.abortController?.abort();
    if (this.pollTimer) {
      clearTimeout(this.pollTimer);
      this.pollTimer = null;
    }
    if (this.inFlightPromise) {
      await this.inFlightPromise.catch(() => {});
    }
    this.logger.info({ component: "export-cleanup" }, "Export cleanup runner stopped");
  }

  async runOnce(): Promise<void> {
    const result = await this.service.runPass({
      batchSize: this.batchSize,
      signal: this.abortController?.signal,
    });
    if (
      result.reconciled > 0 ||
      result.originalsDeleted > 0 ||
      result.originalsFailed > 0 ||
      result.expiredMarked > 0 ||
      result.outputsDeleted > 0 ||
      result.outputsFailed > 0 ||
      result.assetsCompleted > 0
    ) {
      this.logger.info({ component: "export-cleanup", ...result }, "Export cleanup pass completed");
    }
  }

  private scheduleNext(delayMs: number, onFatalError: (error: unknown) => void): void {
    if (!this.isRunning) return;
    this.pollTimer = setTimeout(() => {
      this.pollTimer = null;
      if (!this.isRunning) return;
      const run = this.runOnce()
        .then(() => {
          this.scheduleNext(this.pollIntervalMs, onFatalError);
        })
        .catch((err) => {
          if (!this.isRunning) return;
          this.isRunning = false;
          onFatalError(err);
        })
        .finally(() => {
          if (this.inFlightPromise === run) {
            this.inFlightPromise = null;
          }
        });
      this.inFlightPromise = run;
    }, delayMs);
  }
}

async function runStandalone(): Promise<void> {
  const once = process.argv.includes("--once");
  if (process.argv.slice(2).some((arg) => arg !== "--once")) {
    defaultWorkerLogger.error(
      { component: "export-cleanup" },
      "Usage: npm run export:cleanup [-- --once]",
    );
    process.exit(1);
  }

  const logger = defaultWorkerLogger;
  const storageRuntime = createStorageRuntime();
  await defaultStorageService.init();
  for (const dest of storageRuntime.destinations.values()) {
    if (dest.backend === "local" && dest.localStorage !== defaultStorageService) {
      await dest.localStorage.init();
    }
  }

  const db = createDatabasePool({
    connectionTimeoutMillis: 2_000,
    statement_timeout: 5_000,
    query_timeout: 10_000,
  });
  const service = new ExportCleanupService(db, storageRuntime);
  const runner = new ExportCleanupRunner(service, { logger });

  if (once) {
    try {
      await runner.runOnce();
      process.exitCode = 0;
    } catch (err) {
      logger.error({ component: "export-cleanup", err }, "Export cleanup one-shot pass failed");
      process.exitCode = 1;
    } finally {
      await db.end().catch(() => {});
      storageRuntime.close();
    }
    return;
  }

  let shuttingDown = false;
  const shutdown = async (signal?: NodeJS.Signals): Promise<void> => {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info({ component: "export-cleanup", signal }, "Stopping export cleanup runner");
    const timer = setTimeout(() => {
      logger.error({ component: "export-cleanup" }, "Export cleanup shutdown timed out");
      process.exit(1);
    }, SHUTDOWN_TIMEOUT_MS);
    timer.unref();
    try {
      await runner.stop();
      await db.end();
      storageRuntime.close();
      clearTimeout(timer);
      process.exit(signal ? 0 : 1);
    } catch (err) {
      clearTimeout(timer);
      logger.error({ component: "export-cleanup", err }, "Error shutting down export cleanup");
      process.exit(1);
    }
  };

  process.on("SIGINT", () => void shutdown("SIGINT"));
  process.on("SIGTERM", () => void shutdown("SIGTERM"));

  runner.start((error) => {
    logger.error({ component: "export-cleanup", err: error }, "Fatal export cleanup error");
    void shutdown();
  });
}

if (import.meta.main) {
  void runStandalone();
}
