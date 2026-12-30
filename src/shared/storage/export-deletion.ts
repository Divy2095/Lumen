import { lstat, unlink } from "node:fs/promises";
import {
  DeleteObjectCommand,
  type DeleteObjectCommandOutput,
} from "@aws-sdk/client-s3";
import type { StorageService } from "./local-storage.service.js";
import {
  expectedClaimStorageKey,
  UUID_PATTERN,
} from "./original-upload.js";
import {
  expectedRenditionStorageKey,
  expectedThumbnailStorageKey,
} from "./output-artifact.js";
import { isValidMediaObjectKey } from "./s3-object-reader.js";
import {
  createDefaultS3Client,
  extractErrorMetadata,
  runWithTimeout,
  validateS3OriginalStorageConfig,
  type S3OriginalStorageConfig,
  type ValidatedS3OriginalStorageConfig,
} from "./s3-original-storage.js";

const RENDITION_PROFILE_PATTERN = /^(?:360p|480p|720p|1080p)$/;

export type ScopedExportObjectTarget =
  | {
      kind: "original";
      projectId: string;
      assetId: string;
      claimId: string;
      storageKey: string;
    }
  | {
      kind: "output";
      projectId: string;
      assetId: string;
      outputId: string;
      outputType: "thumbnail" | "rendition";
      logicalKey: string;
      storageKey: string;
    };

export type DeleteObjectResult =
  | { status: "deleted"; alreadyAbsent: boolean }
  | {
      status: "failed";
      retryable: boolean;
      reason:
        | "io_error"
        | "security_violation"
        | "symlink"
        | "not_regular_file";
      code?: string | undefined;
    };

export interface ExportObjectDeleteOptions {
  signal?: AbortSignal | undefined;
}

export interface ExportObjectDeleter {
  deleteObject(
    target: ScopedExportObjectTarget,
    options?: ExportObjectDeleteOptions,
  ): Promise<DeleteObjectResult>;
}

export interface S3DeleteCommandClient {
  send(
    command: DeleteObjectCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<DeleteObjectCommandOutput>;
  destroy?(): void;
}

export function isValidScopedExportTarget(
  target: ScopedExportObjectTarget,
): boolean {
  if (!target || typeof target !== "object") return false;
  if (
    typeof target.projectId !== "string" ||
    typeof target.assetId !== "string" ||
    typeof target.storageKey !== "string" ||
    !UUID_PATTERN.test(target.projectId) ||
    !UUID_PATTERN.test(target.assetId) ||
    !isValidMediaObjectKey(target.storageKey)
  ) {
    return false;
  }

  if (target.kind === "original") {
    return (
      typeof target.claimId === "string" &&
      UUID_PATTERN.test(target.claimId) &&
      target.storageKey ===
        expectedClaimStorageKey(target.projectId, target.assetId, target.claimId)
    );
  }

  if (target.kind === "output") {
    if (
      typeof target.outputId !== "string" ||
      typeof target.logicalKey !== "string" ||
      !UUID_PATTERN.test(target.outputId)
    ) {
      return false;
    }
    if (target.outputType === "thumbnail") {
      return (
        target.logicalKey === "thumbnail_default" &&
        target.storageKey ===
          expectedThumbnailStorageKey(
            target.projectId,
            target.assetId,
            target.outputId,
          )
      );
    }
    if (target.outputType === "rendition") {
      if (!target.logicalKey.startsWith("rendition_")) return false;
      const profile = target.logicalKey.slice("rendition_".length);
      return (
        RENDITION_PROFILE_PATTERN.test(profile) &&
        target.storageKey ===
          expectedRenditionStorageKey(
            target.projectId,
            target.assetId,
            profile,
            target.outputId,
          )
      );
    }
  }

  return false;
}

/**
 * Narrow local deletion adapter for export cleanup: ENOENT is treated as
 * already absent (success), while symlinks, non-files, escapes, and I/O errors
 * fail without masking retryable errors.
 */
export function createLocalExportObjectDeleter(
  storage: Pick<StorageService, "resolvePath">,
): ExportObjectDeleter {
  return {
    async deleteObject(target, options) {
      if (!isValidScopedExportTarget(target)) {
        return {
          status: "failed",
          retryable: false,
          reason: "security_violation",
        };
      }
      if (options?.signal?.aborted) {
        return { status: "failed", retryable: true, reason: "io_error", code: "ABORT_ERR" };
      }

      let targetPath: string;
      try {
        targetPath = storage.resolvePath(target.storageKey);
      } catch (err) {
        const message = err instanceof Error ? err.message : "";
        return {
          status: "failed",
          retryable: false,
          reason: message.includes("symlink") ? "symlink" : "security_violation",
        };
      }

      try {
        const entry = await lstat(targetPath);
        if (entry.isSymbolicLink()) {
          return { status: "failed", retryable: false, reason: "symlink" };
        }
        if (!entry.isFile()) {
          return {
            status: "failed",
            retryable: false,
            reason: "not_regular_file",
          };
        }
      } catch (err) {
        const code = (err as NodeJS.ErrnoException).code;
        if (code === "ENOENT") {
          return { status: "deleted", alreadyAbsent: true };
        }
        if (code === "ELOOP") {
          return { status: "failed", retryable: false, reason: "symlink" };
        }
        return { status: "failed", retryable: true, reason: "io_error", code };
      }

      try {
        await unlink(targetPath);
        return { status: "deleted", alreadyAbsent: false };
      } catch (err) {
        const code = (err as NodeJS.ErrnoException).code;
        if (code === "ENOENT") {
          return { status: "deleted", alreadyAbsent: true };
        }
        return { status: "failed", retryable: true, reason: "io_error", code };
      }
    },
  };
}

/**
 * Exact-key S3 object deletion for Process-and-Export cleanup.
 * Uses single-key DeleteObject with ExpectedBucketOwner and never lists or
 * deletes prefixes. On versioned buckets without stored VersionIds, DeleteObject
 * inserts a delete marker so current reads resolve as missing while noncurrent
 * versions remain governed by bucket lifecycle rules.
 */
export class S3ExportObjectDeleter implements ExportObjectDeleter {
  readonly config: ValidatedS3OriginalStorageConfig;
  private readonly client: S3DeleteCommandClient;
  private readonly ownsClient: boolean;

  constructor(
    config: S3OriginalStorageConfig,
    options?: { client?: S3DeleteCommandClient | undefined },
  ) {
    this.config = validateS3OriginalStorageConfig({
      ...config,
      uploadTimeoutMs: config.requestTimeoutMs ?? 30_000,
    });
    if (options?.client) {
      this.client = options.client;
      this.ownsClient = false;
    } else {
      this.client = createDefaultS3Client(this.config);
      this.ownsClient = true;
    }
  }

  async deleteObject(
    target: ScopedExportObjectTarget,
    options?: ExportObjectDeleteOptions,
  ): Promise<DeleteObjectResult> {
    if (!isValidScopedExportTarget(target)) {
      return {
        status: "failed",
        retryable: false,
        reason: "security_violation",
      };
    }
    if (options?.signal?.aborted) {
      return {
        status: "failed",
        retryable: true,
        reason: "io_error",
        code: "ABORT_ERR",
      };
    }

    const command = new DeleteObjectCommand({
      Bucket: this.config.bucket,
      Key: target.storageKey,
      ExpectedBucketOwner: this.config.expectedBucketOwner,
    });

    const outcome = await runWithTimeout(
      this.config.requestTimeoutMs,
      options?.signal,
      (abortSignal) => this.client.send(command, { abortSignal }),
    );
    if (!outcome.ok) {
      if (outcome.timedOut) {
        return {
          status: "failed",
          retryable: true,
          reason: "io_error",
          code: "TimeoutError",
        };
      }
      if (outcome.callerAborted) {
        return {
          status: "failed",
          retryable: true,
          reason: "io_error",
          code: "AbortError",
        };
      }
      const { awsErrorCode, httpStatusCode } = extractErrorMetadata(outcome.error);
      return {
        status: "failed",
        retryable: true,
        reason: "io_error",
        code:
          awsErrorCode ??
          (httpStatusCode !== undefined ? `HTTP_${httpStatusCode}` : undefined),
      };
    }

    return { status: "deleted", alreadyAbsent: false };
  }

  close(): void {
    if (this.ownsClient) {
      this.client.destroy?.();
    }
  }
}
