import { timingSafeEqual } from "node:crypto";
import { constants, type ReadStream } from "node:fs";
import { lstat, open, type FileHandle } from "node:fs/promises";
import {
  ChecksumAlgorithm,
  ChecksumMode,
  ChecksumType,
  HeadObjectCommand,
  PutObjectCommand,
  S3Client,
  type HeadObjectCommandOutput,
  type PutObjectCommandOutput,
} from "@aws-sdk/client-s3";
import {
  isValidClaimedUploadIntent,
  SHA256_HEX_PATTERN,
  type ClaimedUploadIntent,
  type ObjectVerificationResult,
  type OriginalUploadPublisher,
  type PublishOriginalResult,
} from "./original-upload.js";

export const DEFAULT_S3_REQUEST_TIMEOUT_MS = 30_000;
export const DEFAULT_S3_UPLOAD_TIMEOUT_MS = 120_000;
export const MAX_S3_TIMEOUT_MS = 15 * 60 * 1000;

const SHA256_BASE64_PATTERN = /^[A-Za-z0-9+/]{43}=$/;
const BUCKET_NAME_PATTERN = /^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$/;
const IPV4_PATTERN = /^\d{1,3}(?:\.\d{1,3}){3}$/;
const AWS_REGION_PATTERN = /^[a-z]{2}(?:-[a-z0-9]+)+-\d+$/;
const AWS_ACCOUNT_ID_PATTERN = /^\d{12}$/;
const SAFE_ERROR_CODE_PATTERN = /^[A-Za-z0-9_.-]{1,64}$/;
const DEFAULT_CONTENT_TYPE = "video/mp4";
const DISALLOWED_BUCKET_SUFFIXES = [
  "--x-s3",
  "--ol-s3",
  "--table-s3",
  "-s3alias",
] as const;

export interface S3OriginalStorageConfig {
  bucket: string;
  region: string;
  expectedBucketOwner: string;
  requestTimeoutMs?: number | undefined;
  uploadTimeoutMs?: number | undefined;
}

export interface ValidatedS3OriginalStorageConfig {
  readonly bucket: string;
  readonly region: string;
  readonly expectedBucketOwner: string;
  readonly requestTimeoutMs: number;
  readonly uploadTimeoutMs: number;
}

export interface S3CommandClient {
  send(
    command: PutObjectCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<PutObjectCommandOutput>;
  send(
    command: HeadObjectCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<HeadObjectCommandOutput>;
  destroy?(): void;
}

export interface S3OriginalStorageOptions {
  /** Optional minimal SDK client for offline tests or caller-managed lifecycle. */
  client?: S3CommandClient | undefined;
}

export interface S3OperationOptions {
  signal?: AbortSignal | undefined;
}

export function sha256HexToBase64(sha256Hex: string): string {
  if (!SHA256_HEX_PATTERN.test(sha256Hex)) {
    throw new Error("Expected SHA-256 digest must be 64-character lowercase hex");
  }
  return Buffer.from(sha256Hex, "hex").toString("base64");
}

function validateTimeoutMs(value: number, fieldName: string): number {
  if (!Number.isSafeInteger(value) || value < 1 || value > MAX_S3_TIMEOUT_MS) {
    throw new Error(
      `Invalid S3 storage config: ${fieldName} must be an integer between 1 and ${MAX_S3_TIMEOUT_MS}`,
    );
  }
  return value;
}

export function validateS3OriginalStorageConfig(
  config: S3OriginalStorageConfig,
): ValidatedS3OriginalStorageConfig {
  if (!config || typeof config !== "object") {
    throw new Error("Invalid S3 storage config: configuration object is required");
  }
  const { bucket, region, expectedBucketOwner } = config;
  if (
    typeof bucket !== "string" ||
    !BUCKET_NAME_PATTERN.test(bucket) ||
    bucket.includes("..") ||
    bucket.startsWith("xn--") ||
    IPV4_PATTERN.test(bucket) ||
    DISALLOWED_BUCKET_SUFFIXES.some((suffix) => bucket.endsWith(suffix))
  ) {
    throw new Error(
      "Invalid S3 storage config: bucket must be a valid general-purpose S3 bucket name",
    );
  }
  if (typeof region !== "string" || !AWS_REGION_PATTERN.test(region)) {
    throw new Error("Invalid S3 storage config: region must be a valid AWS region");
  }
  if (
    typeof expectedBucketOwner !== "string" ||
    !AWS_ACCOUNT_ID_PATTERN.test(expectedBucketOwner)
  ) {
    throw new Error(
      "Invalid S3 storage config: expectedBucketOwner must be a 12-digit AWS account ID",
    );
  }
  const requestTimeoutMs =
    config.requestTimeoutMs === undefined
      ? DEFAULT_S3_REQUEST_TIMEOUT_MS
      : validateTimeoutMs(config.requestTimeoutMs, "requestTimeoutMs");
  const uploadTimeoutMs =
    config.uploadTimeoutMs === undefined
      ? config.requestTimeoutMs === undefined
        ? DEFAULT_S3_UPLOAD_TIMEOUT_MS
        : requestTimeoutMs
      : validateTimeoutMs(config.uploadTimeoutMs, "uploadTimeoutMs");

  return Object.freeze({
    bucket,
    region,
    expectedBucketOwner,
    requestTimeoutMs,
    uploadTimeoutMs,
  });
}

export function matchesCanonicalSha256Base64(
  candidate: string,
  expectedSha256Hex: string,
): boolean {
  if (!SHA256_BASE64_PATTERN.test(candidate)) return false;
  const actualBytes = Buffer.from(candidate, "base64");
  if (actualBytes.length !== 32 || actualBytes.toString("base64") !== candidate) {
    return false;
  }
  return timingSafeEqual(actualBytes, Buffer.from(expectedSha256Hex, "hex"));
}

function sanitizeCode(value: unknown): string | undefined {
  return typeof value === "string" && SAFE_ERROR_CODE_PATTERN.test(value)
    ? value
    : undefined;
}

export function extractErrorMetadata(error: unknown): {
  httpStatusCode: number | undefined;
  awsErrorCode: string | undefined;
} {
  if (typeof error !== "object" || error === null) {
    return { httpStatusCode: undefined, awsErrorCode: undefined };
  }
  const record = error as {
    name?: unknown;
    Code?: unknown;
    code?: unknown;
    $metadata?: { httpStatusCode?: unknown };
  };
  const rawStatus = record.$metadata?.httpStatusCode;
  const httpStatusCode =
    typeof rawStatus === "number" && Number.isInteger(rawStatus)
      ? rawStatus
      : undefined;
  const nameCode =
    record.name !== "Error" && record.name !== "TypeError"
      ? sanitizeCode(record.name)
      : undefined;
  return {
    httpStatusCode,
    awsErrorCode: sanitizeCode(record.Code) ?? nameCode ?? sanitizeCode(record.code),
  };
}

export function formatPutFailure(
  error: unknown,
  timedOut: boolean,
  callerAborted: boolean,
): Error {
  if (timedOut) return new Error("S3 PutObject failed: timed out");
  if (callerAborted) return new Error("S3 PutObject failed: aborted");
  const { httpStatusCode, awsErrorCode } = extractErrorMetadata(error);
  const details = [
    httpStatusCode !== undefined ? `HTTP ${httpStatusCode}` : undefined,
    awsErrorCode,
  ].filter((part): part is string => part !== undefined);
  return new Error(
    details.length > 0
      ? `S3 PutObject failed (${details.join(", ")})`
      : "S3 PutObject failed",
  );
}

export async function runWithTimeout<T>(
  timeoutMs: number,
  callerSignal: AbortSignal | undefined,
  run: (abortSignal: AbortSignal) => Promise<T>,
): Promise<{ ok: true; value: T } | { ok: false; error: unknown; timedOut: boolean; callerAborted: boolean }> {
  const controller = new AbortController();
  let timedOut = false;
  let callerAborted = false;

  const onCallerAbort = () => {
    callerAborted = true;
    controller.abort(callerSignal?.reason);
  };
  if (callerSignal?.aborted) {
    onCallerAbort();
  } else {
    callerSignal?.addEventListener("abort", onCallerAbort, { once: true });
  }

  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort(new Error("S3 operation timed out"));
  }, timeoutMs);
  timer.unref?.();

  let onAbortRace: (() => void) | undefined;
  const racePromise = new Promise<never>((_resolve, reject) => {
    const rejectAbort = () => {
      const err = new Error(timedOut ? "S3 operation timed out" : "S3 operation aborted");
      err.name = timedOut ? "TimeoutError" : "AbortError";
      reject(err);
    };
    if (controller.signal.aborted) {
      rejectAbort();
      return;
    }
    onAbortRace = rejectAbort;
    controller.signal.addEventListener("abort", onAbortRace, { once: true });
  });
  racePromise.catch(() => {});

  try {
    controller.signal.throwIfAborted();
    const sendPromise = run(controller.signal);
    sendPromise.catch(() => {});
    return { ok: true, value: await Promise.race([sendPromise, racePromise]) };
  } catch (error) {
    return { ok: false, error, timedOut, callerAborted };
  } finally {
    clearTimeout(timer);
    callerSignal?.removeEventListener("abort", onCallerAbort);
    if (onAbortRace) controller.signal.removeEventListener("abort", onAbortRace);
  }
}

export async function closeReadStreamAndHandle(
  stream: ReadStream | undefined,
  handle: FileHandle | undefined,
): Promise<void> {
  if (stream) {
    if (!stream.destroyed) stream.destroy();
    if (!stream.closed) {
      await new Promise<void>((resolve) => {
        const onClose = () => resolve();
        stream.once("close", onClose);
        if (stream.closed) {
          stream.off("close", onClose);
          resolve();
        }
      });
    }
  }
  await handle?.close();
}

export function createDefaultS3Client(
  config: ValidatedS3OriginalStorageConfig,
): S3Client {
  return new S3Client({
    region: config.region,
    maxAttempts: 1,
    requestChecksumCalculation: "WHEN_REQUIRED",
    responseChecksumValidation: "WHEN_REQUIRED",
    followRegionRedirects: false,
    requestHandler: {
      connectionTimeout: Math.min(config.requestTimeoutMs, 10_000),
      requestTimeout: Math.max(config.requestTimeoutMs, config.uploadTimeoutMs),
    },
  });
}

export class S3OriginalStorageAdapter implements OriginalUploadPublisher {
  readonly config: ValidatedS3OriginalStorageConfig;
  private readonly client: S3CommandClient;
  private readonly ownsClient: boolean;

  constructor(
    config: S3OriginalStorageConfig,
    options?: S3OriginalStorageOptions,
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

  // Close the handle before returning so the caller can unlink its scratch file.
  async publishOriginal(
    tempFilePath: string,
    intent: ClaimedUploadIntent,
    options?: S3OperationOptions,
  ): Promise<PublishOriginalResult> {
    if (!isValidClaimedUploadIntent(intent)) {
      throw new Error("Invalid claimed upload intent");
    }
    if (options?.signal?.aborted) {
      throw new Error("S3 PutObject failed: aborted");
    }

    let handle: FileHandle | undefined;
    let body: ReadStream | undefined;
    try {
      const entry = await lstat(tempFilePath);
      if (entry.isSymbolicLink() || !entry.isFile()) {
        throw new Error("Staged upload file must be a regular non-symlink file");
      }
      handle = await open(tempFilePath, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0));
      const fileStat = await handle.stat();
      if (!fileStat.isFile() || fileStat.size !== intent.fileSizeBytes) {
        throw new Error("Staged upload file does not match expected size");
      }
      body = handle.createReadStream({ autoClose: false });
      body.on("error", () => {});

      const command = new PutObjectCommand({
        Bucket: this.config.bucket,
        Key: intent.storageKey,
        Body: body,
        ContentLength: intent.fileSizeBytes,
        ContentType: DEFAULT_CONTENT_TYPE,
        IfNoneMatch: "*",
        ExpectedBucketOwner: this.config.expectedBucketOwner,
        ChecksumAlgorithm: ChecksumAlgorithm.SHA256,
        ChecksumSHA256: sha256HexToBase64(intent.expectedSha256),
      });

      const outcome = await runWithTimeout(
        this.config.uploadTimeoutMs,
        options?.signal,
        (abortSignal) => this.client.send(command, { abortSignal }),
      );
      if (!outcome.ok) {
        throw formatPutFailure(outcome.error, outcome.timedOut, outcome.callerAborted);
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
        !matchesCanonicalSha256Base64(output.ChecksumSHA256, intent.expectedSha256)
      ) {
        throw new Error("S3 PutObject failed: checksum verification failed");
      }

      return { tempFileConsumed: false };
    } finally {
      await closeReadStreamAndHandle(body, handle);
    }
  }

  async verifyOriginal(
    intent: ClaimedUploadIntent,
    options?: S3OperationOptions,
  ): Promise<ObjectVerificationResult> {
    if (!isValidClaimedUploadIntent(intent)) {
      return { status: "unavailable", reason: "security_violation" };
    }
    if (options?.signal?.aborted) {
      return { status: "unavailable", reason: "io_error" };
    }

    const command = new HeadObjectCommand({
      Bucket: this.config.bucket,
      Key: intent.storageKey,
      ExpectedBucketOwner: this.config.expectedBucketOwner,
      ChecksumMode: ChecksumMode.ENABLED,
    });

    const outcome = await runWithTimeout(
      this.config.requestTimeoutMs,
      options?.signal,
      (abortSignal) => this.client.send(command, { abortSignal }),
    );
    if (!outcome.ok) {
      const { httpStatusCode, awsErrorCode } = extractErrorMetadata(outcome.error);
      if (
        !outcome.timedOut &&
        !outcome.callerAborted &&
        awsErrorCode !== "NoSuchBucket" &&
        (httpStatusCode === 404 ||
          awsErrorCode === "NotFound" ||
          awsErrorCode === "NoSuchKey")
      ) {
        return { status: "missing" };
      }
      return { status: "unavailable", reason: "io_error" };
    }

    const output = outcome.value;
    if (output.DeleteMarker === true) {
      return { status: "missing" };
    }
    if (
      output.ContentLength === undefined ||
      !Number.isSafeInteger(output.ContentLength) ||
      output.ContentLength !== intent.fileSizeBytes
    ) {
      return { status: "mismatch", reason: "size_mismatch" };
    }
    if (
      (output.ChecksumType !== undefined &&
        output.ChecksumType !== ChecksumType.FULL_OBJECT) ||
      typeof output.ChecksumSHA256 !== "string" ||
      output.ChecksumSHA256.length === 0
    ) {
      return { status: "unavailable", reason: "checksum_unavailable" };
    }
    if (!matchesCanonicalSha256Base64(output.ChecksumSHA256, intent.expectedSha256)) {
      return { status: "mismatch", reason: "checksum_mismatch" };
    }

    return {
      status: "matched",
      sizeBytes: output.ContentLength,
      sha256: intent.expectedSha256,
    };
  }

  close(): void {
    if (this.ownsClient) {
      this.client.destroy?.();
    }
  }
}
