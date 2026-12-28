import { createHash } from "node:crypto";
import type { WriteStream } from "node:fs";
import { lstat } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { Transform, type Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { uuidv7 } from "uuidv7";
import { integerInRange, MAX_TIMER_MS } from "../config/media-processing.js";
import { safeCompareHashes } from "../shared/crypto.js";
import type { StorageService } from "../shared/storage/local-storage.service.js";
import type {
  ObjectStorageReader,
  PinnedObjectReader,
} from "../shared/storage/object-reader.js";
import { SHA256_HEX_PATTERN } from "../shared/storage/original-upload.js";
import { DEFAULT_S3_REQUEST_TIMEOUT_MS } from "../shared/storage/s3-original-storage.js";
import { RetryProcessingError } from "./job-lease.js";

export const DEFAULT_MAX_SOURCE_BYTES = 100 * 1024 * 1024;
const MAX_LEASE_RESERVE_MS = 10_000;

export function parseExpectedSizeBytes(raw: unknown): number {
  let value: number;
  if (typeof raw === "number") {
    value = raw;
  } else if (typeof raw === "string" && /^\d+$/.test(raw)) {
    value = Number(raw);
  } else {
    throw new Error("Invalid media asset file_size_bytes");
  }
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new Error("Invalid media asset file_size_bytes");
  }
  return value;
}

export function parseExpectedSha256(raw: unknown): string | null {
  if (raw === null || raw === undefined) return null;
  if (typeof raw !== "string" || !SHA256_HEX_PATTERN.test(raw)) {
    throw new Error("Invalid media asset upload_expected_sha256");
  }
  return raw;
}

/**
 * Bounds a single remote I/O operation strictly below both the total lease
 * duration and the currently remaining lease time, reserving headroom for
 * fenced DB completion and cleanup.
 */
export function computeRemoteIoTimeoutMs(input: {
  leaseDurationMs: number;
  remainingLeaseMs: number;
  configuredTimeoutMs?: number | undefined;
}): number {
  const leaseDurationMs = integerInRange(
    "leaseDurationMs",
    input.leaseDurationMs,
    1,
    MAX_TIMER_MS,
  );
  if (!Number.isFinite(input.remainingLeaseMs)) {
    throw new Error("remainingLeaseMs must be finite");
  }
  const configuredTimeoutMs =
    input.configuredTimeoutMs === undefined
      ? DEFAULT_S3_REQUEST_TIMEOUT_MS
      : integerInRange(
          "remoteIoTimeoutMs",
          input.configuredTimeoutMs,
          1,
          MAX_TIMER_MS,
        );

  const reserveMs = Math.min(
    MAX_LEASE_RESERVE_MS,
    Math.max(1, Math.floor(leaseDurationMs / 4)),
  );
  const maxFromRemaining = Math.floor(input.remainingLeaseMs - reserveMs);
  if (maxFromRemaining < 1) {
    throw new RetryProcessingError(
      "Insufficient remaining lease time for remote I/O",
    );
  }
  const maxFromLease = Math.max(1, Math.floor(leaseDurationMs / 2));
  return Math.min(configuredTimeoutMs, maxFromRemaining, maxFromLease);
}

/**
 * Runs a remote I/O operation with a hard local deadline and linked abort
 * signals. Lease/caller cancellation throws RetryProcessingError so ownership
 * uncertainty is redelivered without mutating another owner's row; a local
 * lease-budget timeout throws a regular Error so retries remain bounded.
 */
export async function runBoundedRemoteIo<T>(input: {
  timeoutMs: number;
  operationName: string;
  signals?: readonly (AbortSignal | undefined)[] | undefined;
  run: (signal: AbortSignal) => Promise<T>;
}): Promise<T> {
  const timeoutMs = integerInRange(
    "timeoutMs",
    input.timeoutMs,
    1,
    MAX_TIMER_MS,
  );
  const activeSignals = (input.signals ?? []).filter(
    (s): s is AbortSignal => s !== undefined,
  );
  for (const signal of activeSignals) {
    if (signal.aborted) {
      throw signal.reason instanceof RetryProcessingError
        ? signal.reason
        : new RetryProcessingError(
            `${input.operationName} aborted before start`,
          );
    }
  }

  const controller = new AbortController();
  let timedOut = false;
  let cancelledSignal: AbortSignal | undefined;
  const listeners: Array<{ signal: AbortSignal; handler: () => void }> = [];

  for (const signal of activeSignals) {
    const handler = () => {
      if (!cancelledSignal) cancelledSignal = signal;
      controller.abort(signal.reason);
    };
    signal.addEventListener("abort", handler, { once: true });
    listeners.push({ signal, handler });
  }

  const timer = setTimeout(() => {
    timedOut = true;
    controller.abort(
      new Error(`${input.operationName} timed out within lease budget`),
    );
  }, timeoutMs);
  timer.unref?.();

  let onAbortRace: (() => void) | undefined;
  const abortPromise = new Promise<never>((_resolve, reject) => {
    const rejectAbort = () => {
      if (cancelledSignal) {
        reject(
          cancelledSignal.reason instanceof RetryProcessingError
            ? cancelledSignal.reason
            : new RetryProcessingError(
                `${input.operationName} cancelled`,
              ),
        );
        return;
      }
      reject(new Error(`${input.operationName} timed out within lease budget`));
    };
    if (controller.signal.aborted) {
      rejectAbort();
      return;
    }
    onAbortRace = rejectAbort;
    controller.signal.addEventListener("abort", onAbortRace, { once: true });
  });
  abortPromise.catch(() => {});

  try {
    const workPromise = input.run(controller.signal);
    workPromise.catch(() => {});
    return await Promise.race([workPromise, abortPromise]);
  } catch (error) {
    if (cancelledSignal) {
      throw cancelledSignal.reason instanceof RetryProcessingError
        ? cancelledSignal.reason
        : new RetryProcessingError(`${input.operationName} cancelled`);
    }
    if (timedOut) {
      throw new Error(`${input.operationName} timed out within lease budget`);
    }
    throw error;
  } finally {
    clearTimeout(timer);
    for (const { signal, handler } of listeners) {
      signal.removeEventListener("abort", handler);
    }
    if (onAbortRace) {
      controller.signal.removeEventListener("abort", onAbortRace);
    }
  }
}

async function closeWriteStream(stream: WriteStream | undefined): Promise<void> {
  if (!stream) return;
  if (!stream.destroyed && !stream.closed) {
    stream.destroy();
  }
  if (!stream.closed) {
    await new Promise<void>((resolveClose) => {
      const done = () => resolveClose();
      stream.once("close", done);
      if (stream.closed) {
        stream.off("close", done);
        resolveClose();
      }
    });
  }
}

function destroyStreamSafely(stream: Readable | undefined): void {
  if (!stream) return;
  stream.on("error", () => {});
  if (!stream.destroyed) {
    try {
      stream.destroy();
    } catch {
      // Best-effort cleanup on failure/abort.
    }
  }
}

function normalizeMimeType(value: string): string {
  const normalized = value.trim().toLowerCase();
  if (!normalized) {
    throw new Error("Invalid media asset mime_type");
  }
  return normalized;
}

export interface MaterializeSourceInput {
  objectReader: ObjectStorageReader;
  storage: Pick<
    StorageService,
    "createTempWriteStream" | "unlinkFile" | "getTempDir"
  >;
  storageKey: string;
  expectedMimeType: string;
  expectedSizeBytes: number;
  expectedSha256?: string | null | undefined;
  maxSourceBytes: number;
  timeoutMs: number;
  signals?: readonly (AbortSignal | undefined)[] | undefined;
  tempPrefix: string;
}

export interface MaterializedSource {
  filePath: string;
  sizeBytes: number;
  sha256: string | null;
}

/**
 * Streams the exact DB-recorded source object into a contained, exclusively
 * created scratch file bounded by both expectedSizeBytes and maxSourceBytes.
 * Verifies expected SHA-256 when present and cleans up scratch/streams on all
 * failure and abort paths.
 */
export async function materializeSourceObject(
  input: MaterializeSourceInput,
): Promise<MaterializedSource> {
  const expectedSizeBytes = parseExpectedSizeBytes(input.expectedSizeBytes);
  const maxSourceBytes = integerInRange(
    "maxSourceBytes",
    input.maxSourceBytes,
    1,
    Number.MAX_SAFE_INTEGER,
  );
  if (expectedSizeBytes > maxSourceBytes) {
    throw new Error(
      `Source media object exceeds maximum allowed scratch size (${maxSourceBytes} bytes)`,
    );
  }
  const expectedMimeType = normalizeMimeType(input.expectedMimeType);
  const expectedSha256 = parseExpectedSha256(input.expectedSha256);
  if (!/^[a-zA-Z0-9_-]+$/.test(input.tempPrefix)) {
    throw new Error("Invalid temporary file prefix");
  }

  let pinned: PinnedObjectReader | undefined;
  let readStream: Readable | undefined;
  let writeStream: WriteStream | undefined;
  let tempFilePath: string | undefined;
  let handedOff = false;
  let abandoned = false;

  try {
    return await runBoundedRemoteIo({
      timeoutMs: input.timeoutMs,
      operationName: "Source materialization",
      signals: input.signals,
      run: async (ioSignal) => {
        const opened = await input.objectReader.openObject({
          storageKey: input.storageKey,
          expectedMimeType,
          expectedSizeBytes,
          signal: ioSignal,
        });
        if (abandoned || ioSignal.aborted) {
          if (opened.status === "ok") {
            await Promise.resolve(opened.object.close()).catch(() => {});
          }
          ioSignal.throwIfAborted();
        }
        if (opened.status !== "ok") {
          if (opened.status === "missing") {
            throw new Error("Source media object not found");
          }
          throw new Error(
            `Source media object ${opened.status}: ${opened.reason}`,
          );
        }

        pinned = opened.object;
        if (
          pinned.sizeBytes !== expectedSizeBytes ||
          normalizeMimeType(pinned.mimeType) !== expectedMimeType
        ) {
          throw new Error("Source media object metadata mismatch");
        }

        const streamResult = await pinned.openStream({
          mode: "full",
          signal: ioSignal,
        });
        if (abandoned || ioSignal.aborted) {
          if (streamResult.status === "ok") {
            destroyStreamSafely(streamResult.stream);
          }
          ioSignal.throwIfAborted();
        }
        if (streamResult.status !== "ok") {
          if (streamResult.status === "missing") {
            throw new Error("Source media object not found");
          }
          throw new Error(
            `Source media stream ${streamResult.status}: ${streamResult.reason}`,
          );
        }

        readStream = streamResult.stream;
        const tempFileName = `${input.tempPrefix}-${uuidv7()}.tmp`;
        const created = input.storage.createTempWriteStream(tempFileName);
        tempFilePath = created.tempFilePath;
        writeStream = created.writeStream;

        const expectedTempDir = resolve(input.storage.getTempDir());
        if (resolve(dirname(tempFilePath)) !== expectedTempDir) {
          throw new Error(
            "Security violation: materialized source path is outside temp directory",
          );
        }

        let bytesWritten = 0;
        const hash = expectedSha256 ? createHash("sha256") : undefined;
        const verifier = new Transform({
          transform(chunk: Buffer, _encoding, callback) {
            bytesWritten += chunk.length;
            if (
              bytesWritten > expectedSizeBytes ||
              bytesWritten > maxSourceBytes
            ) {
              callback(
                new Error("Source media object exceeded expected byte limit"),
              );
              return;
            }
            hash?.update(chunk);
            callback(null, chunk);
          },
        });

        await pipeline(readStream, verifier, writeStream, { signal: ioSignal });

        if (bytesWritten !== expectedSizeBytes) {
          throw new Error("Source media object size mismatch");
        }

        const fileStat = await lstat(tempFilePath);
        if (
          fileStat.isSymbolicLink() ||
          !fileStat.isFile() ||
          fileStat.size !== expectedSizeBytes
        ) {
          throw new Error("Materialized source file failed verification");
        }

        const actualSha256 = hash ? hash.digest("hex") : null;
        if (
          expectedSha256 !== null &&
          (actualSha256 === null ||
            !safeCompareHashes(actualSha256, expectedSha256))
        ) {
          throw new Error("Source media object checksum mismatch");
        }

        handedOff = true;
        return {
          filePath: tempFilePath,
          sizeBytes: bytesWritten,
          sha256: actualSha256,
        };
      },
    });
  } finally {
    abandoned = true;
    destroyStreamSafely(readStream);
    try {
      await pinned?.close();
    } catch {
      // Best-effort close on exit.
    }
    await closeWriteStream(writeStream).catch(() => {});
    if (!handedOff && tempFilePath) {
      await input.storage.unlinkFile(tempFilePath).catch(() => {});
    }
  }
}
