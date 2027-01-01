import { integerSetting, MAX_TIMER_MS } from "./media-processing.js";

export const DEFAULT_MAX_ACTIVE_VIDEOS_PER_PROJECT = 2;
export const MAX_ACTIVE_VIDEOS_PER_PROJECT_LIMIT = 1_000;
export const DEFAULT_CAPACITY_RECONCILE_INTERVAL_MS = 60_000;
export const DEFAULT_CAPACITY_RECONCILE_BATCH_SIZE = 50;
export const MAX_CAPACITY_RECONCILE_BATCH_SIZE = 500;

export interface ProcessingCapacityConfig {
  maxActiveVideosPerProject: number;
  reconcileIntervalMs: number;
  reconcileBatchSize: number;
}

export interface ProcessingCapacityConfigOverrides {
  maxActiveVideosPerProject?: number | undefined;
  reconcileIntervalMs?: number | undefined;
  reconcileBatchSize?: number | undefined;
}

/**
 * Resolves operator-configurable per-project processing capacity settings.
 * Uses the alpha default of 2 active videos per project shared across all keys,
 * browser uploads, hosted mode, and export mode.
 *
 * Defaults apply only when env vars are absent; malformed or empty values fail closed.
 */
export function getProcessingCapacityConfig(
  overrides: ProcessingCapacityConfigOverrides = {},
): ProcessingCapacityConfig {
  return {
    maxActiveVideosPerProject: integerSetting(
      "MAX_ACTIVE_VIDEOS_PER_PROJECT",
      overrides.maxActiveVideosPerProject,
      DEFAULT_MAX_ACTIVE_VIDEOS_PER_PROJECT,
      MAX_ACTIVE_VIDEOS_PER_PROJECT_LIMIT,
      1,
    ),
    reconcileIntervalMs: integerSetting(
      "PROCESSING_CAPACITY_RECONCILE_INTERVAL_MS",
      overrides.reconcileIntervalMs,
      DEFAULT_CAPACITY_RECONCILE_INTERVAL_MS,
      MAX_TIMER_MS,
      1_000,
    ),
    reconcileBatchSize: integerSetting(
      "PROCESSING_CAPACITY_RECONCILE_BATCH_SIZE",
      overrides.reconcileBatchSize,
      DEFAULT_CAPACITY_RECONCILE_BATCH_SIZE,
      MAX_CAPACITY_RECONCILE_BATCH_SIZE,
      1,
    ),
  };
}
