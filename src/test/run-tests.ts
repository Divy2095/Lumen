import { readdir } from "node:fs/promises";
import { resolve } from "node:path";

const integration = new Set([
  "plugins/rate-limit.integration.test.ts",
  "database/schema.test.ts",
  "modules/media/media.test.ts",
  "modules/media/upload-claims.integration.test.ts",
  "modules/media/upload-recovery.integration.test.ts",
  "modules/media/upload-expiration.integration.test.ts",
  "modules/media/process-and-export.integration.test.ts",
  "modules/media/processing-capacity.integration.test.ts",
  "database/webhook-schema.integration.test.ts",
  "database/webhook-encryption.integration.test.ts",
  "modules/webhooks/webhook-management.integration.test.ts",
  "modules/auth/provisioning.integration.test.ts",
  "modules/browser/browser-media.integration.test.ts",
  "modules/browser/dashboard.integration.test.ts",
  "modules/media/ffmpeg.service.test.ts",
  "modules/media/ffprobe.service.test.ts",
  "modules/media/transcoding.service.test.ts",
  "modules/media/transcoding-scheduling.test.ts",
  "workers/outbox-publisher.test.ts",
  "workers/pipeline.test.ts",
  "workers/pipeline-reliability.integration.test.ts",
  "workers/stuck-work-recovery.integration.test.ts",
  "workers/worker.test.ts",
]);
const safe = new Set([
  "modules/media/mp4-validator.test.ts",
  "modules/media/output-status.test.ts",
  "modules/media/export-cleanup.service.test.ts",
  "modules/media/export-http.test.ts",
  "modules/media/processing-capacity.test.ts",
  "modules/media/upload-publication.test.ts",
  "modules/media/upload-recovery.service.test.ts",
  "modules/media/upload-expiration.service.test.ts",
  "modules/media/rendition-http.test.ts",
  "config/redis.test.ts",
  "config/cors.test.ts",
  "config/pipeline-reliability.test.ts",
  "modules/health/health.test.ts",
  "plugins/rate-limit.test.ts",
  "modules/webhooks/webhook-contract.test.ts",
  "modules/webhooks/webhook-security.test.ts",
  "modules/webhooks/webhook-management.service.test.ts",
  "modules/webhooks/webhook-management.cli.test.ts",
  "database/webhook-schema-contract.test.ts",
  "test/migration-plan.test.ts",
  "modules/auth/provisioning.service.test.ts",
  "modules/auth/provisioning.cli.test.ts",
  "modules/auth/provisioning.lifecycle.test.ts",
  "modules/auth/clerk.service.test.ts",
  "modules/browser/browser-project.route.test.ts",
  "modules/browser/browser-media.route.test.ts",
  "modules/media/encoder-detection.test.ts",
  "modules/media/resource-config.test.ts",
  "modules/media/transcoding-cancellation.test.ts",
  "modules/media/transcoding-profiles.test.ts",
  "modules/media/transcoding-real-media.test.ts",
  "modules/media/transcoding-validation.test.ts",
  "shared/storage/local-storage.service.test.ts",
  "shared/storage/s3-object-reader.test.ts",
  "shared/storage/s3-original-storage.test.ts",
  "shared/storage/s3-output-storage.test.ts",
  "shared/storage/storage-destination.test.ts",
  "shared/storage/storage-runtime.test.ts",
  "shared/storage/export-deletion.test.ts",
  "shared/storage/temp-inventory.test.ts",
  "workers/job-lease.test.ts",
  "workers/outbox-publisher-recovery.test.ts",
  "workers/pipeline-heartbeat.test.ts",
  "workers/pipeline-status.test.ts",
  "workers/processor-retry.test.ts",
  "workers/remote-io.test.ts",
  "workers/rendition-cleanup.test.ts",
  "workers/repository-readiness.test.ts",
  "workers/stuck-work-recovery.test.ts",
  "test/integration-safety.test.ts",
  "test/integration-readiness.test.ts",
  "test/test-runner.test.ts",
]);
const mode = process.argv[2];
if (mode !== "unit" && mode !== "integration")
  throw new Error("Choose unit or integration test mode");
const all = (await readdir("src", { recursive: true }))
  .filter((file) => file.endsWith(".test.ts"))
  .map((file) => file.replaceAll("\\", "/"))
  .sort();
if (all.some((file) => !safe.has(file) && !integration.has(file)))
  throw new Error("Unclassified test file: review its side effects first");
const files = all
  .filter((file) => mode === "integration" || !integration.has(file))
  .map((file) => resolve("src", file));
if (mode === "integration") {
  const { integrationPreflight } = await import("./preflight.js");
  await integrationPreflight();
}
const { runTestFiles } = await import("./test-runner.js");
if (!(await runTestFiles(files, mode === "integration"))) process.exitCode = 1;
