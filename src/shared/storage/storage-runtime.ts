import { createHash } from "node:crypto";
import { resolve } from "node:path";
import { S3Client } from "@aws-sdk/client-s3";
import {
  createLocalExportObjectDeleter,
  S3ExportObjectDeleter,
  type ExportObjectDeleter,
  type S3DeleteCommandClient,
} from "./export-deletion.js";
import { createLocalOriginalUploadPublisher } from "../../modules/media/upload-publication.js";
import {
  defaultStorageService,
  LocalStorageService,
  type StorageService,
} from "./local-storage.service.js";
import type { ObjectStorageReader } from "./object-reader.js";
import {
  isValidStorageDestinationId,
  STORAGE_DESTINATION_ID_PATTERN,
  type OriginalUploadPublisher,
} from "./original-upload.js";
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
export const STORAGE_DESTINATIONS_ENV = "STORAGE_DESTINATIONS";
export const STORAGE_DEFAULT_DESTINATION_ID_ENV =
  "STORAGE_DEFAULT_DESTINATION_ID";
export const STORAGE_LEGACY_DESTINATION_ID_ENV =
  "STORAGE_LEGACY_DESTINATION_ID";
export const STORAGE_S3_BUCKET_ENV = "STORAGE_S3_BUCKET";
export const STORAGE_S3_REGION_ENV = "STORAGE_S3_REGION";
export const STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV =
  "STORAGE_S3_EXPECTED_BUCKET_OWNER";
export const STORAGE_S3_REQUEST_TIMEOUT_MS_ENV =
  "STORAGE_S3_REQUEST_TIMEOUT_MS";
export const STORAGE_S3_UPLOAD_TIMEOUT_MS_ENV = "STORAGE_S3_UPLOAD_TIMEOUT_MS";

export { isValidStorageDestinationId, STORAGE_DESTINATION_ID_PATTERN };

export const S3_PILOT_WORKER_CONCURRENCY = 1;
const MAX_S3_CONNECTION_TIMEOUT_MS = 10_000;
const MAX_STORAGE_DESTINATIONS = 64;

const S3_SETTING_ENV_NAMES = [
  STORAGE_S3_BUCKET_ENV,
  STORAGE_S3_REGION_ENV,
  STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV,
  STORAGE_S3_REQUEST_TIMEOUT_MS_ENV,
  STORAGE_S3_UPLOAD_TIMEOUT_MS_ENV,
] as const;

const LOCAL_DESTINATION_KEYS = new Set(["backend", "baseDir"]);
const S3_DESTINATION_KEYS = new Set([
  "backend",
  "bucket",
  "region",
  "expectedBucketOwner",
  "requestTimeoutMs",
  "uploadTimeoutMs",
]);

export type StorageBackend = "local" | "s3";

export class UnconfiguredStorageDestinationError extends Error {
  constructor(public readonly destinationId: string | null) {
    super(
      destinationId === null
        ? "Storage destination is unresolved for legacy record"
        : "Storage destination is not configured",
    );
    this.name = "UnconfiguredStorageDestinationError";
  }
}

export type StorageDestinationConfig =
  | { readonly id: string; readonly backend: "local"; readonly baseDir?: string }
  | {
      readonly id: string;
      readonly backend: "s3";
      readonly s3: ValidatedS3OriginalStorageConfig;
    };

export type StorageRuntimeConfig =
  | {
      readonly backend: "local";
      readonly defaultDestinationId: string;
      readonly legacyDestinationId: string | null;
      readonly destinations: Readonly<Record<string, StorageDestinationConfig>>;
      readonly hasS3Destinations: boolean;
      readonly workerConcurrency?: 1;
    }
  | {
      readonly backend: "s3";
      readonly s3: ValidatedS3OriginalStorageConfig;
      readonly defaultDestinationId: string;
      readonly legacyDestinationId: string | null;
      readonly destinations: Readonly<Record<string, StorageDestinationConfig>>;
      readonly hasS3Destinations: true;
      readonly workerConcurrency: 1;
    };

export type SharedS3Client = S3CommandClient &
  S3ObjectReadCommandClient &
  S3OutputCommandClient;

export type StorageDestinationRuntime =
  | {
      readonly id: string;
      readonly backend: "local";
      readonly localStorage: StorageService;
      readonly scratchStorage: StorageService;
      readonly originalPublisher: OriginalUploadPublisher;
      readonly exportObjectDeleter: ExportObjectDeleter;
      readonly publicationTimeoutMs: 0;
    }
  | {
      readonly id: string;
      readonly backend: "s3";
      readonly config: ValidatedS3OriginalStorageConfig;
      readonly scratchStorage: StorageService;
      readonly originalPublisher: OriginalUploadPublisher;
      readonly objectReader: ObjectStorageReader;
      readonly outputPublisher: OutputArtifactPublisher;
      readonly exportObjectDeleter: ExportObjectDeleter;
      readonly publicationTimeoutMs: number;
      readonly remoteIoTimeoutMs: number;
    };

export interface StorageRuntime {
  readonly backend: StorageBackend;
  readonly defaultDestinationId: string;
  readonly legacyDestinationId: string | null;
  readonly hasS3Destinations: boolean;
  readonly destinations: ReadonlyMap<string, StorageDestinationRuntime>;
  readonly workerConcurrency?: 1;
  hasDestination(destinationId: string): boolean;
  resolveDestinationId(
    projectDefaultDestinationId: string | null | undefined,
  ): string;
  resolveDestination(
    destinationId: string | null | undefined,
  ): StorageDestinationRuntime;
  close(): void;
}

export interface CreateStorageRuntimeOptions {
  env?: NodeJS.ProcessEnv | undefined;
  /** Optional shared SDK client factory for offline tests or caller-managed client configuration. */
  createClient?:
    | ((
        config: ValidatedS3OriginalStorageConfig,
        destinationId?: string,
      ) => SharedS3Client)
    | undefined;
}

export function deriveImplicitStorageDestinationId(
  spec:
    | { backend: "local"; baseDir: string }
    | {
        backend: "s3";
        bucket: string;
        region: string;
        expectedBucketOwner: string;
      },
): string {
  const canonical =
    spec.backend === "s3"
      ? `s3\0${spec.region}\0${spec.expectedBucketOwner}\0${spec.bucket}`
      : `local\0${resolve(spec.baseDir)}`;
  const digest = createHash("sha256").update(canonical).digest("hex").slice(0, 24);
  return `${spec.backend}-${digest}`;
}

function readRequiredStrictString(env: NodeJS.ProcessEnv, name: string): string {
  const value = env[name];
  if (value === undefined || value === "" || value !== value.trim()) {
    throw new Error(
      `Invalid storage config: ${name} must be a non-empty value without surrounding whitespace when ${STORAGE_BACKEND_ENV} defaults to or is set to "s3"`,
    );
  }
  return value;
}

function readOptionalDestinationId(
  env: NodeJS.ProcessEnv,
  name: string,
): string | undefined {
  const raw = env[name];
  if (raw === undefined) return undefined;
  if (!isValidStorageDestinationId(raw)) {
    throw new Error(
      `Invalid storage config: ${name} must match ${STORAGE_DESTINATION_ID_PATTERN.source}`,
    );
  }
  return raw;
}

function readOptionalTimeoutMs(
  env: NodeJS.ProcessEnv,
  name: string,
  fallback: number,
): number {
  const raw = env[name];
  if (raw === undefined) return fallback;
  const parsed = /^\d+$/.test(raw) ? Number(raw) : NaN;
  if (!Number.isSafeInteger(parsed) || parsed < 1 || parsed > MAX_S3_TIMEOUT_MS) {
    throw new Error(
      `Invalid storage config: ${name} must be a positive decimal integer between 1 and ${MAX_S3_TIMEOUT_MS}`,
    );
  }
  return parsed;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function parseDestinationEntry(
  id: string,
  rawSpec: unknown,
): StorageDestinationConfig {
  if (!isValidStorageDestinationId(id)) {
    throw new Error(
      `Invalid storage config: destination identifier must match ${STORAGE_DESTINATION_ID_PATTERN.source}`,
    );
  }
  if (!isPlainObject(rawSpec) || (rawSpec.backend !== "local" && rawSpec.backend !== "s3")) {
    throw new Error(
      `Invalid storage config: destination "${id}" must specify backend "local" or "s3"`,
    );
  }
  const allowedKeys =
    rawSpec.backend === "local" ? LOCAL_DESTINATION_KEYS : S3_DESTINATION_KEYS;
  for (const key of Object.keys(rawSpec)) {
    if (!allowedKeys.has(key)) {
      throw new Error(
        `Invalid storage config: destination "${id}" contains unsupported setting "${key}"`,
      );
    }
  }
  if (rawSpec.backend === "local") {
    const { baseDir } = rawSpec;
    if (baseDir !== undefined) {
      if (
        typeof baseDir !== "string" ||
        !baseDir ||
        baseDir !== baseDir.trim() ||
        baseDir.includes("\0")
      ) {
        throw new Error(
          `Invalid storage config: destination "${id}" baseDir must be a non-empty path without null bytes or surrounding whitespace`,
        );
      }
      return Object.freeze({ id, backend: "local", baseDir });
    }
    return Object.freeze({ id, backend: "local" });
  }
  const { bucket, region, expectedBucketOwner, requestTimeoutMs, uploadTimeoutMs } =
    rawSpec;
  if (
    typeof bucket !== "string" ||
    bucket !== bucket.trim() ||
    typeof region !== "string" ||
    region !== region.trim() ||
    typeof expectedBucketOwner !== "string" ||
    expectedBucketOwner !== expectedBucketOwner.trim() ||
    (requestTimeoutMs !== undefined && typeof requestTimeoutMs !== "number") ||
    (uploadTimeoutMs !== undefined && typeof uploadTimeoutMs !== "number")
  ) {
    throw new Error(
      `Invalid storage config: destination "${id}" has invalid S3 fields`,
    );
  }
  const s3 = validateS3OriginalStorageConfig({
    bucket,
    region,
    expectedBucketOwner,
    ...(requestTimeoutMs !== undefined ? { requestTimeoutMs } : {}),
    ...(uploadTimeoutMs !== undefined ? { uploadTimeoutMs } : {}),
  });
  return Object.freeze({ id, backend: "s3", s3 });
}

function finalizeRuntimeConfig(input: {
  rawBackend: string | undefined;
  defaultDestinationId: string;
  legacyDestinationId: string | null;
  destinations: Readonly<Record<string, StorageDestinationConfig>>;
}): StorageRuntimeConfig {
  const defaultDest = Object.hasOwn(input.destinations, input.defaultDestinationId)
    ? input.destinations[input.defaultDestinationId]
    : undefined;
  if (!defaultDest) {
    throw new Error(
      `Invalid storage config: ${STORAGE_DEFAULT_DESTINATION_ID_ENV} must reference a configured destination`,
    );
  }
  if (input.rawBackend === "local" && defaultDest.backend !== "local") {
    throw new Error(
      `Invalid storage config: default destination must use "local" backend when ${STORAGE_BACKEND_ENV} is "local"`,
    );
  }
  if (input.rawBackend !== "local" && defaultDest.backend !== "s3") {
    throw new Error(
      `Invalid storage config: default destination cannot use "local" backend unless ${STORAGE_BACKEND_ENV} is "local"`,
    );
  }
  if (
    input.legacyDestinationId !== null &&
    !Object.hasOwn(input.destinations, input.legacyDestinationId)
  ) {
    throw new Error(
      `Invalid storage config: ${STORAGE_LEGACY_DESTINATION_ID_ENV} must reference a configured destination`,
    );
  }
  const hasS3Destinations = Object.values(input.destinations).some(
    (dest) => dest.backend === "s3",
  );
  if (defaultDest.backend === "s3") {
    return Object.freeze({
      backend: "s3" as const,
      s3: defaultDest.s3,
      defaultDestinationId: input.defaultDestinationId,
      legacyDestinationId: input.legacyDestinationId,
      destinations: input.destinations,
      hasS3Destinations: true as const,
      workerConcurrency: S3_PILOT_WORKER_CONCURRENCY,
    });
  }
  return Object.freeze({
    backend: "local" as const,
    defaultDestinationId: input.defaultDestinationId,
    legacyDestinationId: input.legacyDestinationId,
    destinations: input.destinations,
    hasS3Destinations,
    ...(hasS3Destinations
      ? { workerConcurrency: S3_PILOT_WORKER_CONCURRENCY }
      : {}),
  });
}

/**
 * Resolves deployment storage destinations. Defaults to managed S3 unless
 * STORAGE_BACKEND="local" is explicitly selected.
 */
export function resolveStorageRuntimeConfig(
  env: NodeJS.ProcessEnv = process.env,
): StorageRuntimeConfig {
  const rawBackend = env[STORAGE_BACKEND_ENV];
  if (rawBackend !== undefined && rawBackend !== "local" && rawBackend !== "s3") {
    throw new Error(
      `Invalid storage config: ${STORAGE_BACKEND_ENV} must be "local" or "s3"`,
    );
  }
  const explicitDefaultId = readOptionalDestinationId(
    env,
    STORAGE_DEFAULT_DESTINATION_ID_ENV,
  );
  const legacyDestinationId =
    readOptionalDestinationId(env, STORAGE_LEGACY_DESTINATION_ID_ENV) ?? null;

  const presentS3Settings = S3_SETTING_ENV_NAMES.filter((name) => {
    const value = env[name];
    return value !== undefined && value !== "";
  });

  const rawDestinations = env[STORAGE_DESTINATIONS_ENV];
  if (rawDestinations !== undefined) {
    if (presentS3Settings.length > 0) {
      throw new Error(
        `Invalid storage config: ${STORAGE_DESTINATIONS_ENV} cannot be combined with single-destination S3 settings (${presentS3Settings.join(", ")})`,
      );
    }
    if (!rawDestinations || rawDestinations !== rawDestinations.trim()) {
      throw new Error(
        `Invalid storage config: ${STORAGE_DESTINATIONS_ENV} must be a non-empty JSON object without surrounding whitespace`,
      );
    }
    if (explicitDefaultId === undefined) {
      throw new Error(
        `Invalid storage config: ${STORAGE_DEFAULT_DESTINATION_ID_ENV} is required when ${STORAGE_DESTINATIONS_ENV} is set`,
      );
    }
    let parsed: unknown;
    try {
      parsed = JSON.parse(rawDestinations);
    } catch {
      throw new Error(
        `Invalid storage config: ${STORAGE_DESTINATIONS_ENV} must be valid JSON`,
      );
    }
    if (!isPlainObject(parsed)) {
      throw new Error(
        `Invalid storage config: ${STORAGE_DESTINATIONS_ENV} must be a JSON object`,
      );
    }
    const entries = Object.entries(parsed);
    if (entries.length === 0 || entries.length > MAX_STORAGE_DESTINATIONS) {
      throw new Error(
        `Invalid storage config: ${STORAGE_DESTINATIONS_ENV} must configure between 1 and ${MAX_STORAGE_DESTINATIONS} destinations`,
      );
    }
    const destinations = Object.create(null) as Record<string, StorageDestinationConfig>;
    for (const [id, spec] of entries) {
      destinations[id] = parseDestinationEntry(id, spec);
    }
    return finalizeRuntimeConfig({
      rawBackend,
      defaultDestinationId: explicitDefaultId,
      legacyDestinationId,
      destinations: Object.freeze(destinations),
    });
  }

  const backend = rawBackend ?? "s3";
  if (backend === "local") {
    if (presentS3Settings.length > 0) {
      throw new Error(
        `Invalid storage config: ${STORAGE_BACKEND_ENV} must be "s3" when S3 settings are present (${presentS3Settings.join(", ")})`,
      );
    }
    const defaultDestinationId =
      explicitDefaultId ??
      deriveImplicitStorageDestinationId({
        backend: "local",
        baseDir: env.STORAGE_BASE_DIR ?? "storage",
      });
    const destinations = Object.freeze(
      Object.assign(Object.create(null), {
        [defaultDestinationId]: Object.freeze({
          id: defaultDestinationId,
          backend: "local" as const,
        }),
      }),
    ) as Readonly<Record<string, StorageDestinationConfig>>;
    return finalizeRuntimeConfig({
      rawBackend,
      defaultDestinationId,
      legacyDestinationId,
      destinations,
    });
  }

  const s3 = validateS3OriginalStorageConfig({
    bucket: readRequiredStrictString(env, STORAGE_S3_BUCKET_ENV),
    region: readRequiredStrictString(env, STORAGE_S3_REGION_ENV),
    expectedBucketOwner: readRequiredStrictString(
      env,
      STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV,
    ),
    requestTimeoutMs: readOptionalTimeoutMs(
      env,
      STORAGE_S3_REQUEST_TIMEOUT_MS_ENV,
      DEFAULT_S3_REQUEST_TIMEOUT_MS,
    ),
    uploadTimeoutMs: readOptionalTimeoutMs(
      env,
      STORAGE_S3_UPLOAD_TIMEOUT_MS_ENV,
      DEFAULT_S3_UPLOAD_TIMEOUT_MS,
    ),
  });
  const defaultDestinationId =
    explicitDefaultId ??
    deriveImplicitStorageDestinationId({
      backend: "s3",
      bucket: s3.bucket,
      region: s3.region,
      expectedBucketOwner: s3.expectedBucketOwner,
    });
  const destinations = Object.freeze(
    Object.assign(Object.create(null), {
      [defaultDestinationId]: Object.freeze({
        id: defaultDestinationId,
        backend: "s3" as const,
        s3,
      }),
    }),
  ) as Readonly<Record<string, StorageDestinationConfig>>;
  return finalizeRuntimeConfig({
    rawBackend,
    defaultDestinationId,
    legacyDestinationId,
    destinations,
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
  const clientFactory = options.createClient ?? createSharedS3Client;
  const destinationsMap = new Map<string, StorageDestinationRuntime>();
  const createdClients: SharedS3Client[] = [];

  try {
    for (const destConfig of Object.values(config.destinations)) {
      if (destConfig.backend === "local") {
        const localStorage =
          destConfig.baseDir !== undefined
            ? new LocalStorageService(destConfig.baseDir)
            : defaultStorageService;
        destinationsMap.set(
          destConfig.id,
          Object.freeze({
            id: destConfig.id,
            backend: "local" as const,
            localStorage,
            scratchStorage: localStorage,
            originalPublisher: createLocalOriginalUploadPublisher(localStorage),
            exportObjectDeleter: createLocalExportObjectDeleter(localStorage),
            publicationTimeoutMs: 0 as const,
          }),
        );
      } else {
        const sharedClient = clientFactory(destConfig.s3, destConfig.id);
        createdClients.push(sharedClient);
        destinationsMap.set(
          destConfig.id,
          Object.freeze({
            id: destConfig.id,
            backend: "s3" as const,
            config: destConfig.s3,
            scratchStorage: defaultStorageService,
            originalPublisher: new S3OriginalStorageAdapter(destConfig.s3, {
              client: sharedClient,
            }),
            objectReader: new S3ObjectReader(destConfig.s3, {
              client: sharedClient,
            }),
            outputPublisher: new S3OutputStorageAdapter(destConfig.s3, {
              client: sharedClient,
            }),
            // Existing SharedS3Client test doubles omit DeleteObjectCommand; real S3Client supports it.
            exportObjectDeleter: new S3ExportObjectDeleter(destConfig.s3, {
              client: sharedClient as unknown as S3DeleteCommandClient,
            }),
            publicationTimeoutMs:
              destConfig.s3.uploadTimeoutMs + destConfig.s3.requestTimeoutMs,
            remoteIoTimeoutMs: destConfig.s3.requestTimeoutMs,
          }),
        );
      }
    }
  } catch (err) {
    for (const client of createdClients) {
      try {
        client.destroy?.();
      } catch {
        // Best-effort SDK client cleanup on startup failure.
      }
    }
    throw err;
  }

  let closed = false;

  return Object.freeze({
    backend: config.backend,
    defaultDestinationId: config.defaultDestinationId,
    legacyDestinationId: config.legacyDestinationId,
    hasS3Destinations: config.hasS3Destinations,
    destinations: destinationsMap as ReadonlyMap<string, StorageDestinationRuntime>,
    ...(config.hasS3Destinations
      ? { workerConcurrency: S3_PILOT_WORKER_CONCURRENCY }
      : {}),
    hasDestination(destinationId: string): boolean {
      return (
        isValidStorageDestinationId(destinationId) &&
        destinationsMap.has(destinationId)
      );
    },
    resolveDestinationId(
      projectDefaultDestinationId: string | null | undefined,
    ): string {
      if (
        projectDefaultDestinationId === null ||
        projectDefaultDestinationId === undefined
      ) {
        return config.defaultDestinationId;
      }
      if (
        !isValidStorageDestinationId(projectDefaultDestinationId) ||
        !destinationsMap.has(projectDefaultDestinationId)
      ) {
        throw new UnconfiguredStorageDestinationError(projectDefaultDestinationId);
      }
      return projectDefaultDestinationId;
    },
    resolveDestination(
      destinationId: string | null | undefined,
    ): StorageDestinationRuntime {
      const targetId =
        destinationId === null || destinationId === undefined
          ? config.legacyDestinationId
          : destinationId;
      if (targetId === null || !isValidStorageDestinationId(targetId)) {
        throw new UnconfiguredStorageDestinationError(targetId);
      }
      const dest = destinationsMap.get(targetId);
      if (!dest) {
        throw new UnconfiguredStorageDestinationError(targetId);
      }
      return dest;
    },
    close() {
      if (closed) return;
      closed = true;
      for (const client of createdClients) {
        client.destroy?.();
      }
    },
  });
}

export function mediaRouteStorageOptions(runtime: StorageRuntime) {
  return { storageRuntime: runtime };
}

export function browserMediaRouteStorageOptions(runtime: StorageRuntime) {
  return { storageRuntime: runtime };
}

export function workerStorageOptions(runtime: StorageRuntime) {
  return {
    storageRuntime: runtime,
    ...(runtime.hasS3Destinations
      ? { concurrency: S3_PILOT_WORKER_CONCURRENCY }
      : {}),
  };
}
