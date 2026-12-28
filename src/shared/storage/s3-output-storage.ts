import { constants, type ReadStream } from "node:fs";
import { lstat, open, type FileHandle } from "node:fs/promises";
import {
  ChecksumAlgorithm,
  ChecksumType,
  PutObjectCommand,
  type PutObjectCommandOutput,
} from "@aws-sdk/client-s3";
import {
  isValidOutputArtifactIntent,
  type OutputArtifactIntent,
  type OutputArtifactPublisher,
  type OutputArtifactPublishOptions,
  type OutputArtifactPublishResult,
} from "./output-artifact.js";
import {
  closeReadStreamAndHandle,
  createDefaultS3Client,
  formatPutFailure,
  matchesCanonicalSha256Base64,
  runWithTimeout,
  sha256HexToBase64,
  validateS3OriginalStorageConfig,
  type S3OriginalStorageConfig,
  type ValidatedS3OriginalStorageConfig,
} from "./s3-original-storage.js";

export interface S3OutputCommandClient {
  send(
    command: PutObjectCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<PutObjectCommandOutput>;
  destroy?(): void;
}

export interface S3OutputStorageOptions {
  /** Optional minimal SDK client for offline tests or caller-managed lifecycle. */
  client?: S3OutputCommandClient | undefined;
}

export class S3OutputStorageAdapter implements OutputArtifactPublisher {
  readonly config: ValidatedS3OriginalStorageConfig;
  private readonly client: S3OutputCommandClient;
  private readonly ownsClient: boolean;

  constructor(
    config: S3OriginalStorageConfig,
    options?: S3OutputStorageOptions,
  ) {
    this.config = validateS3OriginalStorageConfig(config);
    if (options?.client) {
      this.client = options.client;
      this.ownsClient = false;
    } else {
      this.client = createDefaultS3Client(this.config);
      this.ownsClient = true;
    }
  }

  /**
   * Create-only PutObject for a validated thumbnail or rendition artifact.
   * Sends IfNoneMatch='*', ContentLength, ContentType, SHA-256 checksum,
   * ExpectedBucketOwner, and no ACL. Never retries, never deletes durable
   * objects, and closes the file handle before returning so the caller can
   * unlink its scratch file.
   */
  async publishOutput(
    tempFilePath: string,
    intent: OutputArtifactIntent,
    options?: OutputArtifactPublishOptions,
  ): Promise<OutputArtifactPublishResult> {
    if (!isValidOutputArtifactIntent(intent)) {
      throw new Error("Invalid output artifact intent");
    }
    if (options?.signal?.aborted) {
      throw new Error("S3 PutObject failed: aborted");
    }

    let handle: FileHandle | undefined;
    let body: ReadStream | undefined;
    try {
      const entry = await lstat(tempFilePath);
      if (entry.isSymbolicLink() || !entry.isFile()) {
        throw new Error(
          "Output artifact file must be a regular non-symlink file",
        );
      }
      handle = await open(
        tempFilePath,
        constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0),
      );
      const fileStat = await handle.stat();
      if (!fileStat.isFile() || fileStat.size !== intent.fileSizeBytes) {
        throw new Error("Output artifact file does not match expected size");
      }
      body = handle.createReadStream({ autoClose: false });
      body.on("error", () => {});

      const command = new PutObjectCommand({
        Bucket: this.config.bucket,
        Key: intent.storageKey,
        Body: body,
        ContentLength: intent.fileSizeBytes,
        ContentType: intent.contentType,
        IfNoneMatch: "*",
        ExpectedBucketOwner: this.config.expectedBucketOwner,
        ChecksumAlgorithm: ChecksumAlgorithm.SHA256,
        ChecksumSHA256: sha256HexToBase64(intent.sha256),
      });

      const outcome = await runWithTimeout(
        this.config.uploadTimeoutMs,
        options?.signal,
        (abortSignal) => this.client.send(command, { abortSignal }),
      );
      if (!outcome.ok) {
        throw formatPutFailure(
          outcome.error,
          outcome.timedOut,
          outcome.callerAborted,
        );
      }

      const output = outcome.value;
      if (
        output.ChecksumType !== undefined &&
        output.ChecksumType !== ChecksumType.FULL_OBJECT
      ) {
        throw new Error("S3 PutObject failed: unsupported checksum type");
      }
      if (
        typeof output.ChecksumSHA256 !== "string" ||
        !matchesCanonicalSha256Base64(output.ChecksumSHA256, intent.sha256)
      ) {
        throw new Error("S3 PutObject failed: checksum verification failed");
      }

      return { tempFileConsumed: false };
    } finally {
      await closeReadStreamAndHandle(body, handle);
    }
  }

  close(): void {
    if (this.ownsClient) {
      this.client.destroy?.();
    }
  }
}
