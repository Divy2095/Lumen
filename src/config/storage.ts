import { resolve } from "node:path";
import { integerSetting, MAX_TIMER_MS } from "./media-processing.js";

export const UPLOAD_FINALIZATION_ALLOWANCE_MS = 30_000;

export interface StorageConfig {
  baseDir: string;
  tempDir: string;
  maxUploadSizeBytes: number;
  uploadTokenTtlSeconds: number;
  maxUploadDurationMs: number;
  uploadInactivityTimeoutMs: number;
}

export function getStorageConfig(): StorageConfig {
  const baseDir = resolve(process.env.STORAGE_BASE_DIR ?? "storage");
  const tempDir = resolve(baseDir, ".tmp");
  const maxUploadSizeBytes = 100 * 1024 * 1024; // 100 MB MVP limit
  const uploadTokenTtlSeconds = 3600; // 1 hour token lifetime
  const maxUploadDurationMs = integerSetting(
    "STORAGE_MAX_UPLOAD_DURATION_MS", undefined, 15 * 60 * 1000, MAX_TIMER_MS,
  );
  const uploadInactivityTimeoutMs = process.env.STORAGE_INACTIVITY_TIMEOUT_MS
    ? parseInt(process.env.STORAGE_INACTIVITY_TIMEOUT_MS, 10)
    : 30 * 1000; // 30 seconds default inactivity timeout

  return {
    baseDir,
    tempDir,
    maxUploadSizeBytes,
    uploadTokenTtlSeconds,
    maxUploadDurationMs,
    uploadInactivityTimeoutMs,
  };
}
