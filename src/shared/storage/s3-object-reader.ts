import { Readable } from "node:stream";
import {
  GetObjectCommand,
  HeadObjectCommand,
  type GetObjectCommandInput,
  type GetObjectCommandOutput,
  type HeadObjectCommandOutput,
} from "@aws-sdk/client-s3";
import type {
  ObjectOpenResult,
  ObjectOpenStreamOptions,
  ObjectOpenStreamResult,
  ObjectStorageReader,
  PinnedObjectReader,
} from "./object-reader.js";
import {
  createDefaultS3Client,
  DEFAULT_S3_REQUEST_TIMEOUT_MS,
  extractErrorMetadata,
  runWithTimeout,
  validateS3OriginalStorageConfig,
  type ValidatedS3OriginalStorageConfig,
} from "./s3-original-storage.js";

const SAFE_OBJECT_KEY_SEGMENT_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]*$/;
const MAX_OBJECT_KEY_LENGTH = 1024;
// RFC 9110 §8.8.3 strong entity-tag (opaque non-empty quoted token, never W/).
const STRONG_ETAG_PATTERN = /^"[\x21\x23-\x7e]+"$/;
const UNSAFE_HEADER_VALUE_PATTERN = /[\x00-\x20\x7f]/;

export interface S3ObjectReaderConfig {
  bucket: string;
  region: string;
  expectedBucketOwner: string;
  requestTimeoutMs?: number | undefined;
}

export interface S3ObjectReadCommandClient {
  send(
    command: HeadObjectCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<HeadObjectCommandOutput>;
  send(
    command: GetObjectCommand,
    options?: { abortSignal?: AbortSignal },
  ): Promise<GetObjectCommandOutput>;
  destroy?(): void;
}

export interface S3ObjectReaderOptions {
  /** Optional minimal SDK client for offline tests or caller-managed lifecycle. */
  client?: S3ObjectReadCommandClient | undefined;
}

export function isValidMediaObjectKey(storageKey: string): boolean {
  if (
    typeof storageKey !== "string" ||
    storageKey.length === 0 ||
    storageKey.length > MAX_OBJECT_KEY_LENGTH ||
    !storageKey.startsWith("media/") ||
    storageKey.endsWith("/")
  ) {
    return false;
  }
  const segments = storageKey.split("/");
  return (
    segments.length >= 2 &&
    segments.every(
      (segment) =>
        segment !== "." &&
        segment !== ".." &&
        SAFE_OBJECT_KEY_SEGMENT_PATTERN.test(segment),
    )
  );
}

function normalizeMimeType(value: unknown): string | undefined {
  if (typeof value !== "string") return undefined;
  const normalized = value.trim().toLowerCase();
  return normalized.length > 0 ? normalized : undefined;
}

function isStrongETag(value: unknown): value is string {
  return typeof value === "string" && STRONG_ETAG_PATTERN.test(value);
}

function isValidVersionId(value: unknown): value is string {
  return (
    typeof value === "string" &&
    value.length > 0 &&
    !UNSAFE_HEADER_VALUE_PATTERN.test(value)
  );
}

function isMissingObjectError(
  error: unknown,
  timedOut: boolean,
  callerAborted: boolean,
): boolean {
  if (timedOut || callerAborted) return false;
  const { httpStatusCode, awsErrorCode } = extractErrorMetadata(error);
  return (
    awsErrorCode !== "NoSuchBucket" &&
    (httpStatusCode === 404 ||
      awsErrorCode === "NotFound" ||
      awsErrorCode === "NoSuchKey")
  );
}

function isPreconditionFailedError(
  error: unknown,
  timedOut: boolean,
  callerAborted: boolean,
): boolean {
  if (timedOut || callerAborted) return false;
  const { httpStatusCode, awsErrorCode } = extractErrorMetadata(error);
  return httpStatusCode === 412 || awsErrorCode === "PreconditionFailed";
}

function hasSupportedContentEncoding(value: unknown): boolean {
  if (value === undefined) return true;
  return normalizeMimeType(value) === "identity";
}

function destroyUpstreamBody(body: unknown): void {
  if (typeof body !== "object" || body === null) return;
  const maybeEmitter = body as {
    on?: (event: string, listener: (...args: unknown[]) => void) => unknown;
    destroy?: () => unknown;
  };
  if (typeof maybeEmitter.on === "function") {
    maybeEmitter.on("error", () => {});
  }
  if (typeof maybeEmitter.destroy === "function") {
    try {
      maybeEmitter.destroy();
    } catch {
      // Best-effort stream teardown on upstream failure or mismatch.
    }
  }
}

export class S3ObjectReader implements ObjectStorageReader {
  readonly config: ValidatedS3OriginalStorageConfig;
  private readonly client: S3ObjectReadCommandClient;
  private readonly ownsClient: boolean;

  constructor(config: S3ObjectReaderConfig, options?: S3ObjectReaderOptions) {
    const validatedTimeout =
      config && typeof config === "object" ? config.requestTimeoutMs : undefined;
    this.config = validateS3OriginalStorageConfig({
      ...(config ?? ({} as S3ObjectReaderConfig)),
      uploadTimeoutMs: validatedTimeout ?? DEFAULT_S3_REQUEST_TIMEOUT_MS,
    });
    if (options?.client) {
      this.client = options.client;
      this.ownsClient = false;
    } else {
      this.client = createDefaultS3Client(this.config);
      this.ownsClient = true;
    }
  }

  /**
   * Validates durable object metadata with HeadObject and pins its strong ETag
   * (plus optional VersionId) before any range headers are published. Never
   * issues GetObject and never treats ETag as a content checksum.
   */
  async openObject(input: {
    storageKey: string;
    expectedMimeType: string;
    expectedSizeBytes: number;
    signal?: AbortSignal | undefined;
  }): Promise<ObjectOpenResult> {
    if (!isValidMediaObjectKey(input.storageKey)) {
      return { status: "unavailable", reason: "security_violation" };
    }
    const expectedMimeType = normalizeMimeType(input.expectedMimeType);
    if (!expectedMimeType) {
      return { status: "unavailable", reason: "security_violation" };
    }
    if (
      !Number.isSafeInteger(input.expectedSizeBytes) ||
      input.expectedSizeBytes < 1
    ) {
      return { status: "mismatch", reason: "size_mismatch" };
    }
    if (input.signal?.aborted) {
      return { status: "unavailable", reason: "io_error" };
    }

    const headCommand = new HeadObjectCommand({
      Bucket: this.config.bucket,
      Key: input.storageKey,
      ExpectedBucketOwner: this.config.expectedBucketOwner,
    });

    const outcome = await runWithTimeout(
      this.config.requestTimeoutMs,
      input.signal,
      (abortSignal) => this.client.send(headCommand, { abortSignal }),
    );
    if (!outcome.ok) {
      if (
        isMissingObjectError(
          outcome.error,
          outcome.timedOut,
          outcome.callerAborted,
        )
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
      output.ContentLength !== input.expectedSizeBytes
    ) {
      return { status: "mismatch", reason: "size_mismatch" };
    }
    if (normalizeMimeType(output.ContentType) !== expectedMimeType) {
      return { status: "mismatch", reason: "content_type_mismatch" };
    }
    if (!hasSupportedContentEncoding(output.ContentEncoding)) {
      return { status: "unavailable", reason: "invalid_metadata" };
    }
    if (!isStrongETag(output.ETag)) {
      return { status: "unavailable", reason: "validator_unavailable" };
    }
    if (
      output.VersionId !== undefined &&
      !isValidVersionId(output.VersionId)
    ) {
      return { status: "unavailable", reason: "invalid_metadata" };
    }

    const pinnedETag = output.ETag;
    const pinnedVersionId = output.VersionId;
    const pinnedSizeBytes = output.ContentLength;
    const storageKey = input.storageKey;
    const config = this.config;
    const client = this.client;

    let opened = false;
    let closed = false;
    let activeController: AbortController | undefined;

    const pinned: PinnedObjectReader = {
      sizeBytes: pinnedSizeBytes,
      mimeType: expectedMimeType,

      async openStream(
        streamOptions: ObjectOpenStreamOptions,
      ): Promise<ObjectOpenStreamResult> {
        if (closed || opened) {
          return { status: "unavailable", reason: "io_error" };
        }
        opened = true;

        if (streamOptions.mode === "partial") {
          if (
            !Number.isSafeInteger(streamOptions.start) ||
            !Number.isSafeInteger(streamOptions.end) ||
            streamOptions.start < 0 ||
            streamOptions.end < streamOptions.start ||
            streamOptions.end >= pinnedSizeBytes
          ) {
            return { status: "unavailable", reason: "security_violation" };
          }
        }
        if (streamOptions.signal?.aborted) {
          return { status: "unavailable", reason: "io_error" };
        }

        const commandInput: GetObjectCommandInput = {
          Bucket: config.bucket,
          Key: storageKey,
          ExpectedBucketOwner: config.expectedBucketOwner,
          IfMatch: pinnedETag,
        };
        if (pinnedVersionId !== undefined) {
          commandInput.VersionId = pinnedVersionId;
        }
        if (streamOptions.mode === "partial") {
          commandInput.Range = `bytes=${streamOptions.start}-${streamOptions.end}`;
        }

        const streamController = new AbortController();
        activeController = streamController;
        const onCallerAbort = () =>
          streamController.abort(streamOptions.signal?.reason);
        if (streamOptions.signal?.aborted) {
          onCallerAbort();
        } else {
          streamOptions.signal?.addEventListener("abort", onCallerAbort, {
            once: true,
          });
        }

        const detachCallerAbort = () => {
          streamOptions.signal?.removeEventListener("abort", onCallerAbort);
        };
        const abortAndDetach = () => {
          if (!streamController.signal.aborted) {
            streamController.abort();
          }
          detachCallerAbort();
          if (activeController === streamController) {
            activeController = undefined;
          }
        };

        let abandoned = false;
        const getOutcome = await runWithTimeout(
          config.requestTimeoutMs,
          streamOptions.signal,
          (timeoutSignal) => {
            const onTimeoutAbort = () =>
              streamController.abort(timeoutSignal.reason);
            if (timeoutSignal.aborted) {
              onTimeoutAbort();
            } else {
              timeoutSignal.addEventListener("abort", onTimeoutAbort, {
                once: true,
              });
            }
            return client
              .send(new GetObjectCommand(commandInput), {
                abortSignal: streamController.signal,
              })
              .then((value) => {
                if (abandoned) {
                  destroyUpstreamBody(value.Body);
                }
                return value;
              })
              .finally(() => {
                timeoutSignal.removeEventListener("abort", onTimeoutAbort);
              });
          },
        );

        if (!getOutcome.ok) {
          abandoned = true;
          abortAndDetach();
          if (
            isMissingObjectError(
              getOutcome.error,
              getOutcome.timedOut,
              getOutcome.callerAborted,
            )
          ) {
            return { status: "missing" };
          }
          if (
            isPreconditionFailedError(
              getOutcome.error,
              getOutcome.timedOut,
              getOutcome.callerAborted,
            )
          ) {
            return { status: "mismatch", reason: "precondition_failed" };
          }
          return { status: "unavailable", reason: "io_error" };
        }

        const getOutput = getOutcome.value;
        const expectedStatus = streamOptions.mode === "partial" ? 206 : 200;
        const expectedLength =
          streamOptions.mode === "partial"
            ? streamOptions.end - streamOptions.start + 1
            : pinnedSizeBytes;
        const expectedContentRange =
          streamOptions.mode === "partial"
            ? `bytes ${streamOptions.start}-${streamOptions.end}/${pinnedSizeBytes}`
            : undefined;

        const rejectUpstream = (
          result: Extract<
            ObjectOpenStreamResult,
            { status: "mismatch" | "unavailable" }
          >,
        ): ObjectOpenStreamResult => {
          destroyUpstreamBody(getOutput.Body);
          abortAndDetach();
          return result;
        };

        if (closed || streamController.signal.aborted) {
          return rejectUpstream({ status: "unavailable", reason: "io_error" });
        }
        if (getOutput.DeleteMarker === true) {
          destroyUpstreamBody(getOutput.Body);
          abortAndDetach();
          return { status: "missing" };
        }
        if (getOutput.$metadata?.httpStatusCode !== expectedStatus) {
          return rejectUpstream({
            status: "mismatch",
            reason: "upstream_mismatch",
          });
        }
        if (getOutput.ContentRange !== expectedContentRange) {
          return rejectUpstream({
            status: "mismatch",
            reason: "upstream_mismatch",
          });
        }
        if (
          getOutput.ContentLength === undefined ||
          !Number.isSafeInteger(getOutput.ContentLength) ||
          getOutput.ContentLength !== expectedLength
        ) {
          return rejectUpstream({
            status: "mismatch",
            reason: "size_mismatch",
          });
        }
        if (normalizeMimeType(getOutput.ContentType) !== expectedMimeType) {
          return rejectUpstream({
            status: "mismatch",
            reason: "content_type_mismatch",
          });
        }
        if (!hasSupportedContentEncoding(getOutput.ContentEncoding)) {
          return rejectUpstream({
            status: "unavailable",
            reason: "invalid_metadata",
          });
        }
        if (!isStrongETag(getOutput.ETag) || getOutput.ETag !== pinnedETag) {
          return rejectUpstream({
            status: "mismatch",
            reason: "precondition_failed",
          });
        }
        if (
          pinnedVersionId !== undefined &&
          getOutput.VersionId !== pinnedVersionId
        ) {
          return rejectUpstream({
            status: "mismatch",
            reason: "precondition_failed",
          });
        }
        if (!(getOutput.Body instanceof Readable)) {
          return rejectUpstream({
            status: "unavailable",
            reason: "upstream_mismatch",
          });
        }

        const body = getOutput.Body;
        const onStreamClose = () => {
          detachCallerAbort();
          if (!body.readableEnded && !streamController.signal.aborted) {
            streamController.abort();
          }
          if (activeController === streamController) {
            activeController = undefined;
          }
        };
        body.once("close", onStreamClose);
        if (body.destroyed || body.closed) {
          onStreamClose();
        }
        return { status: "ok", stream: body };
      },

      close() {
        closed = true;
        activeController?.abort();
        activeController = undefined;
      },
    };

    return { status: "ok", object: pinned };
  }

  close(): void {
    if (this.ownsClient) {
      this.client.destroy?.();
    }
  }
}
