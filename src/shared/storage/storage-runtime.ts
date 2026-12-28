import { S3Client } from "@aws-sdk/client-s3";
import type { ObjectStorageReader } from "./object-reader.js";
import type { OriginalUploadPublisher } from "./original-upload.js";
import type { OutputArtifactPublisher } from "./output-artifact.js";
import {
  S3ObjectReader,
  type S3ObjectReadCommandClient,
} from "./s3-object-reader.js";
import {
  DEFAULT_S3_REQUEST_TIMEOUT_MS,
  DEFAULT_S3_UPLOAD_TIMEOUT_MS,
  MAX_S3_TIMEOUT_MS,
  S3OriginalStorageAdapter,
  validateS3OriginalStorageConfig,
  type S3CommandClient,
  type ValidatedS3OriginalStorageConfig,
} from "./s3-original-storage.js";
import {
  S3OutputStorageAdapter,
  type S3OutputCommandClient,
} from "./s3-output-storage.js";

export const STORAGE_BACKEND_ENV = "STORAGE_BACKEND";
export const STORAGE_S3_BUCKET_ENV = "STORAGE_S3_BUCKET";
export const STORAGE_S3_REGION_ENV = "STORAGE_S3_REGION";
export const STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV =
  "STORAGE_S3_EXPECTED_BUCKET_OWNER";
export const STORAGE_S3_REQUEST_TIMEOUT_MS_ENV =
  "STORAGE_S3_REQUEST_TIMEOUT_MS";
export const STORAGE_S3_UPLOAD_TIMEOUT_MS_ENV = "STORAGE_S3_UPLOAD_TIMEOUT_MS";

export const S3_PILOT_WORKER_CONCURRENCY = 1;
const MAX_S3_CONNECTION_TIMEOUT_MS = 10_000;

const S3_SETTING_ENV_NAMES = [
  STORAGE_S3_BUCKET_ENV,
  STORAGE_S3_REGION_ENV,
  STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV,
  STORAGE_S3_REQUEST_TIMEOUT_MS_ENV,
  STORAGE_S3_UPLOAD_TIMEOUT_MS_ENV,
] as const;

export type StorageBackend = "local" | "s3";

export type StorageRuntimeConfig =
  | { readonly backend: "local" }
  | {
      readonly backend: "s3";
      readonly s3: ValidatedS3OriginalStorageConfig;
      readonly workerConcurrency: 1;
    };

export type SharedS3Client = S3CommandClient &
  S3ObjectReadCommandClient &
  S3OutputCommandClient;

export type StorageRuntime =
  | {
      readonly backend: "local";
      close(): void;
    }
  | {
      readonly backend: "s3";
      readonly config: ValidatedS3OriginalStorageConfig;
      readonly originalPublisher: OriginalUploadPublisher;
      readonly objectReader: ObjectStorageReader;
      readonly outputPublisher: OutputArtifactPublisher;
      readonly workerConcurrency: 1;
      readonly remoteIoTimeoutMs: number;
      close(): void;
    };

export interface CreateStorageRuntimeOptions {
  env?: NodeJS.ProcessEnv | undefined;
  /** Optional shared SDK client factory for offline tests or caller-managed client configuration. */
  createClient?: ((config: ValidatedS3OriginalStorageConfig) => SharedS3Client) | undefined;
}

function readRequiredStrictString(
  env: NodeJS.ProcessEnv,
  name: string,
): string {
  const value = env[name];
  if (value === undefined || value === "" || value !== value.trim()) {
    throw new Error(
      `Invalid storage config: ${name} must be a non-empty value without surrounding whitespace when ${STORAGE_BACKEND_ENV} is "s3"`,
    );
  }
  return value;
}

function readOptionalTimeoutMs(
  env: NodeJS.ProcessEnv,
  name: string,
  fallback: number,
): number {
  const raw = env[name];
  if (raw === undefined) {
    return fallback;
  }
  if (!/^\d+$/.test(raw)) {
    throw new Error(
      `Invalid storage config: ${name} must be a positive decimal integer between 1 and ${MAX_S3_TIMEOUT_MS}`,
    );
  }
  const parsed = Number(raw);
  if (!Number.isSafeInteger(parsed) || parsed < 1 || parsed > MAX_S3_TIMEOUT_MS) {
    throw new Error(
      `Invalid storage config: ${name} must be a positive decimal integer between 1 and ${MAX_S3_TIMEOUT_MS}`,
    );
  }
  return parsed;
}

// Enable S3 only with a fresh or verified catalog; keys have one storage backend.
export function resolveStorageRuntimeConfig(
  env: NodeJS.ProcessEnv = process.env,
): StorageRuntimeConfig {
  const rawBackend = env[STORAGE_BACKEND_ENV];
  const backend = rawBackend === undefined ? "local" : rawBackend;

  if (backend !== "local" && backend !== "s3") {
    throw new Error(
      `Invalid storage config: ${STORAGE_BACKEND_ENV} must be "local" or "s3"`,
    );
  }

  if (backend === "local") {
    const presentS3Settings = S3_SETTING_ENV_NAMES.filter((name) => {
      const value = env[name];
      return value !== undefined && value !== "";
    });
    if (presentS3Settings.length > 0) {
      throw new Error(
        `Invalid storage config: ${STORAGE_BACKEND_ENV} must be "s3" when S3 settings are present (${presentS3Settings.join(", ")})`,
      );
    }
    return Object.freeze({ backend: "local" as const });
  }

  const bucket = readRequiredStrictString(env, STORAGE_S3_BUCKET_ENV);
  const region = readRequiredStrictString(env, STORAGE_S3_REGION_ENV);
  const expectedBucketOwner = readRequiredStrictString(
    env,
    STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV,
  );
  const requestTimeoutMs = readOptionalTimeoutMs(
    env,
    STORAGE_S3_REQUEST_TIMEOUT_MS_ENV,
    DEFAULT_S3_REQUEST_TIMEOUT_MS,
  );
  const uploadTimeoutMs = readOptionalTimeoutMs(
    env,
    STORAGE_S3_UPLOAD_TIMEOUT_MS_ENV,
    DEFAULT_S3_UPLOAD_TIMEOUT_MS,
  );

  const s3 = validateS3OriginalStorageConfig({
    bucket,
    region,
    expectedBucketOwner,
    requestTimeoutMs,
    uploadTimeoutMs,
  });

  return Object.freeze({
    backend: "s3" as const,
    s3,
    workerConcurrency: S3_PILOT_WORKER_CONCURRENCY,
  });
}

export function buildSharedS3ClientConfig(
  config: ValidatedS3OriginalStorageConfig,
) {
  return {
    region: config.region,
    maxAttempts: 1,
    requestChecksumCalculation: "WHEN_REQUIRED" as const,
    responseChecksumValidation: "WHEN_REQUIRED" as const,
    followRegionRedirects: false,
    ignoreConfiguredEndpointUrls: true,
    requestHandler: {
      connectionTimeout: Math.min(
        config.requestTimeoutMs,
        MAX_S3_CONNECTION_TIMEOUT_MS,
      ),
      requestTimeout: Math.max(config.requestTimeoutMs, config.uploadTimeoutMs),
      socketTimeout: config.requestTimeoutMs,
      throwOnRequestTimeout: true,
    },
  };
}

export function createSharedS3Client(
  config: ValidatedS3OriginalStorageConfig,
): S3Client {
  return new S3Client(buildSharedS3ClientConfig(config));
}

export function createStorageRuntime(
  options: CreateStorageRuntimeOptions = {},
): StorageRuntime {
  const config = resolveStorageRuntimeConfig(options.env ?? process.env);
  if (config.backend === "local") {
    return Object.freeze({
      backend: "local" as const,
      close() {},
    });
  }

  const clientFactory = options.createClient ?? createSharedS3Client;
  const sharedClient = clientFactory(config.s3);

  let originalPublisher: S3OriginalStorageAdapter;
  let objectReader: S3ObjectReader;
  let outputPublisher: S3OutputStorageAdapter;
  try {
    originalPublisher = new S3OriginalStorageAdapter(config.s3, {
      client: sharedClient,
    });
    objectReader = new S3ObjectReader(config.s3, {
      client: sharedClient,
    });
    outputPublisher = new S3OutputStorageAdapter(config.s3, {
      client: sharedClient,
    });
  } catch (err) {
    sharedClient.destroy?.();
    throw err;
  }

  let closed = false;
  return Object.freeze({
    backend: "s3" as const,
    config: config.s3,
    originalPublisher,
    objectReader,
    outputPublisher,
    workerConcurrency: config.workerConcurrency,
    remoteIoTimeoutMs: config.s3.requestTimeoutMs,
    close() {
      if (closed) return;
      closed = true;
      sharedClient.destroy?.();
    },
  });
}

export function mediaRouteStorageOptions(runtime: StorageRuntime): {
  originalPublisher?: OriginalUploadPublisher;
  objectReader?: ObjectStorageReader;
  publicationTimeoutMs?: number;
} {
  if (runtime.backend === "local") {
    return {};
  }
  return {
    originalPublisher: runtime.originalPublisher,
    objectReader: runtime.objectReader,
    // A failed or ambiguous PUT may require a checksum HEAD before finalization.
    publicationTimeoutMs: runtime.config.uploadTimeoutMs + runtime.config.requestTimeoutMs,
  };
}

export function browserMediaRouteStorageOptions(runtime: StorageRuntime): {
  objectReader?: ObjectStorageReader;
} {
  if (runtime.backend === "local") {
    return {};
  }
  return {
    objectReader: runtime.objectReader,
  };
}

export function workerStorageOptions(runtime: StorageRuntime): {
  objectReader?: ObjectStorageReader;
  outputPublisher?: OutputArtifactPublisher;
  concurrency?: number;
  remoteIoTimeoutMs?: number;
} {
  if (runtime.backend === "local") {
    return {};
  }
  return {
    objectReader: runtime.objectReader,
    outputPublisher: runtime.outputPublisher,
    concurrency: runtime.workerConcurrency,
    remoteIoTimeoutMs: runtime.remoteIoTimeoutMs,
  };
}
