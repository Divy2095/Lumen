import { constants } from "node:fs";
import { lstat, open, type FileHandle } from "node:fs/promises";
import { Readable } from "node:stream";
import type { FastifyReply, FastifyRequest } from "fastify";
import type { StorageService } from "../../shared/storage/local-storage.service.js";
import type {
  ObjectOpenStreamOptions,
  ObjectStorageReader,
  PinnedObjectReader,
} from "../../shared/storage/object-reader.js";
import {
  UnconfiguredStorageDestinationError,
  type StorageRuntime,
} from "../../shared/storage/storage-runtime.js";

export function resolveDeliveryBackend(input: {
  storageRuntime?: StorageRuntime | undefined;
  storageDestinationId: string | null | undefined;
  fallbackStorage: Pick<StorageService, "resolvePath">;
  fallbackObjectReader?: ObjectStorageReader | undefined;
}): {
  storage: Pick<StorageService, "resolvePath">;
  objectReader?: ObjectStorageReader | undefined;
} {
  if (input.storageRuntime) {
    const dest = input.storageRuntime.resolveDestination(
      input.storageDestinationId ?? null,
    );
    if (dest.backend === "s3") {
      return {
        storage: input.fallbackStorage,
        objectReader: dest.objectReader,
      };
    }
    return { storage: dest.localStorage };
  }
  if (typeof input.storageDestinationId === "string") {
    throw new UnconfiguredStorageDestinationError(input.storageDestinationId);
  }
  return {
    storage: input.fallbackStorage,
    objectReader: input.fallbackObjectReader,
  };
}

export type ByteRangeResult =
  | { kind: "full" }
  | { kind: "partial"; start: number; end: number }
  | { kind: "unsatisfiable" };

const MAX_RANGE_HEADER_LENGTH = 256;
const OWS = /^[ \t]+|[ \t]+$/g;
const RANGE_SPECIFIER_PATTERN = /^([!#$%&'*+\-.^_`|~0-9A-Za-z]+)=(.+)$/;
const INT_RANGE_PATTERN = /^([0-9]+)-([0-9]*)$/;
const SUFFIX_RANGE_PATTERN = /^-([0-9]+)$/;

/**
 * Parses a single HTTP byte-range specifier per RFC 9110 §14.1.2.
 * Returns "full" when absent, unsupported, invalid, multi-range, or oversized.
 * Uses BigInt so numbers above Number.MAX_SAFE_INTEGER are compared exactly.
 */
export function parseByteRange(
  rangeHeader: string | string[] | undefined,
  fileSize: number,
): ByteRangeResult {
  if (
    !Number.isSafeInteger(fileSize) ||
    fileSize < 1 ||
    rangeHeader === undefined
  ) {
    return { kind: "full" };
  }
  if (Array.isArray(rangeHeader)) {
    if (rangeHeader.length !== 1) return { kind: "full" };
    rangeHeader = rangeHeader[0]!;
  }

  const trimmed = rangeHeader.replace(OWS, "");
  if (!trimmed || trimmed.length > MAX_RANGE_HEADER_LENGTH) {
    return { kind: "full" };
  }

  const specifier = RANGE_SPECIFIER_PATTERN.exec(trimmed);
  if (!specifier || specifier[1]!.toLowerCase() !== "bytes") {
    return { kind: "full" };
  }

  const rangeSet = specifier[2]!;
  // Multi-range requests are not supported; ignore Range and return 200.
  if (rangeSet.includes(",")) {
    return { kind: "full" };
  }

  const maxSize = BigInt(fileSize);

  const suffixMatch = SUFFIX_RANGE_PATTERN.exec(rangeSet);
  if (suffixMatch) {
    const suffixLength = BigInt(suffixMatch[1]!);
    if (suffixLength === 0n) return { kind: "unsatisfiable" };
    if (suffixLength >= maxSize) {
      return { kind: "partial", start: 0, end: fileSize - 1 };
    }
    return {
      kind: "partial",
      start: fileSize - Number(suffixLength),
      end: fileSize - 1,
    };
  }

  const intMatch = INT_RANGE_PATTERN.exec(rangeSet);
  if (!intMatch) return { kind: "full" };

  const first = BigInt(intMatch[1]!);
  const lastRaw = intMatch[2]!;

  if (lastRaw === "") {
    if (first >= maxSize) return { kind: "unsatisfiable" };
    return { kind: "partial", start: Number(first), end: fileSize - 1 };
  }

  const last = BigInt(lastRaw);
  // RFC 9110 §14.1.2: an int-range is invalid if last-pos < first-pos.
  if (last < first) return { kind: "full" };
  if (first >= maxSize) return { kind: "unsatisfiable" };

  const end = last >= maxSize ? fileSize - 1 : Number(last);
  return { kind: "partial", start: Number(first), end };
}

export interface DeliverRenditionOptions {
  request: FastifyRequest;
  reply: FastifyReply;
  storage: Pick<StorageService, "resolvePath">;
  objectReader?: ObjectStorageReader | undefined;
  storageKey: string | undefined;
  mimeType: string | undefined;
  fileSizeBytes: number | undefined;
  unavailable: () => FastifyReply;
}

export interface DeliverThumbnailOptions {
  request: FastifyRequest;
  reply: FastifyReply;
  storage: Pick<StorageService, "resolvePath">;
  objectReader?: ObjectStorageReader | undefined;
  storageKey: string | undefined;
  mimeType: string | undefined;
  fileSizeBytes: number | undefined;
  cacheControl?: string | undefined;
  unavailable: () => FastifyReply;
}

/**
 * Hardened local file opener used when no opt-in ObjectStorageReader is
 * injected. Preserves symlink refusal, O_NOFOLLOW, regular-file verification,
 * exact size checking, and strict handle cleanup.
 */
async function openLocalObject(
  storage: Pick<StorageService, "resolvePath">,
  storageKey: string,
  expectedMimeType: string,
  expectedSizeBytes: number,
): Promise<PinnedObjectReader | null> {
  const path = storage.resolvePath(storageKey);
  let file: FileHandle;
  try {
    // Avoid opening a directory or special file; check the handle again after opening.
    if (!(await lstat(path)).isFile()) return null;
    file = await open(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0));
  } catch (error) {
    if (
      ["ENOENT", "ENOTDIR", "ELOOP"].includes(
        (error as NodeJS.ErrnoException).code ?? "",
      )
    ) {
      return null;
    }
    throw error;
  }

  let handedOff = false;
  try {
    const stat = await file.stat();
    if (!stat.isFile() || stat.size !== expectedSizeBytes) {
      return null;
    }

    handedOff = true;
    return {
      sizeBytes: expectedSizeBytes,
      mimeType: expectedMimeType,
      async openStream(streamOptions: ObjectOpenStreamOptions) {
        const start =
          streamOptions.mode === "partial" ? streamOptions.start : 0;
        const end =
          streamOptions.mode === "partial"
            ? streamOptions.end
            : expectedSizeBytes - 1;
        return {
          status: "ok",
          stream: file.createReadStream({ start, end }),
        };
      },
      async close() {
        await file.close();
      },
    };
  } finally {
    if (!handedOff) await file.close();
  }
}

async function openDeliveryObject(input: {
  storage: Pick<StorageService, "resolvePath">;
  objectReader: ObjectStorageReader | undefined;
  storageKey: string;
  expectedMimeType: string;
  expectedSizeBytes: number;
  signal: AbortSignal;
}): Promise<PinnedObjectReader | null> {
  if (input.objectReader) {
    const opened = await input.objectReader.openObject({
      storageKey: input.storageKey,
      expectedMimeType: input.expectedMimeType,
      expectedSizeBytes: input.expectedSizeBytes,
      signal: input.signal,
    });
    return opened.status === "ok" ? opened.object : null;
  }
  return openLocalObject(
    input.storage,
    input.storageKey,
    input.expectedMimeType,
    input.expectedSizeBytes,
  );
}

/**
 * Validates and delivers an MP4 rendition with RFC 9110 single byte-range
 * support. Object type, exact byte length, and identity are pinned before
 * exposing Accept-Ranges, Content-Range, or file size. HEAD and 416 never
 * call openStream.
 */
export async function deliverRenditionFile(
  options: DeliverRenditionOptions,
): Promise<FastifyReply> {
  const {
    request,
    reply,
    storage,
    objectReader,
    storageKey,
    mimeType,
    fileSizeBytes,
    unavailable,
  } = options;

  if (
    mimeType !== "video/mp4" ||
    !storageKey ||
    fileSizeBytes === undefined ||
    !Number.isSafeInteger(fileSizeBytes) ||
    fileSizeBytes < 1
  ) {
    return unavailable();
  }

  const disconnectController = new AbortController();
  let activeStream: Readable | undefined;
  let disconnectAttached = false;
  const onDisconnect = () => {
    if (!reply.raw.writableFinished) {
      disconnectController.abort();
    }
    activeStream?.destroy();
  };
  const attachDisconnect = () => {
    if (!disconnectAttached) {
      disconnectAttached = true;
      reply.raw.once("close", onDisconnect);
    }
  };
  const detachDisconnect = () => {
    if (disconnectAttached) {
      disconnectAttached = false;
      reply.raw.removeListener("close", onDisconnect);
    }
  };

  if (objectReader) {
    attachDisconnect();
  }

  let object: PinnedObjectReader | null = null;
  let streaming = false;
  try {
    object = await openDeliveryObject({
      storage,
      objectReader,
      storageKey,
      expectedMimeType: "video/mp4",
      expectedSizeBytes: fileSizeBytes,
      signal: disconnectController.signal,
    });
    if (!object) {
      if (reply.raw.destroyed || reply.raw.writableEnded) return reply;
      return unavailable();
    }

    const isHead = request.method === "HEAD";
    // No validators (ETag / Last-Modified) are emitted, so any If-Range fails to match.
    const hasIfRange = request.headers["if-range"] !== undefined;
    const range: ByteRangeResult =
      isHead || hasIfRange
        ? { kind: "full" }
        : parseByteRange(request.headers.range, fileSizeBytes);

    if (range.kind === "unsatisfiable") {
      return reply
        .status(416)
        .header("Accept-Ranges", "bytes")
        .header("Content-Range", `bytes */${fileSizeBytes}`)
        .send({
          error: "range_not_satisfiable",
          message: "Requested byte range is not satisfiable",
        });
    }

    if (isHead) {
      // Fastify's headRouteOnSendHandler preserves Content-Length only when
      // given a stream payload (undefined payload resets Content-Length to 0).
      return reply
        .status(200)
        .type("video/mp4")
        .header("Accept-Ranges", "bytes")
        .header("Content-Length", String(fileSizeBytes))
        .send(Readable.from([]));
    }

    if (reply.raw.destroyed || reply.raw.writableEnded) {
      return reply;
    }

    attachDisconnect();
    const streamResult = await object.openStream(
      range.kind === "partial"
        ? {
            mode: "partial",
            start: range.start,
            end: range.end,
            signal: disconnectController.signal,
          }
        : {
            mode: "full",
            signal: disconnectController.signal,
          },
    );
    if (streamResult.status !== "ok") {
      if (reply.raw.destroyed || reply.raw.writableEnded) return reply;
      return unavailable();
    }

    const stream = streamResult.stream;
    activeStream = stream;
    stream.once("close", detachDisconnect);
    stream.on("error", (err) =>
      request.log.error({ err }, "Rendition streaming error"),
    );

    const status = range.kind === "partial" ? 206 : 200;
    const contentLength =
      range.kind === "partial"
        ? range.end - range.start + 1
        : fileSizeBytes;

    streaming = true;
    try {
      if (reply.raw.destroyed) {
        onDisconnect();
        return reply;
      }
      const response = reply
        .status(status)
        .type("video/mp4")
        .header("Accept-Ranges", "bytes")
        .header("Content-Length", String(contentLength));
      if (range.kind === "partial") {
        response.header(
          "Content-Range",
          `bytes ${range.start}-${range.end}/${fileSizeBytes}`,
        );
      }
      return response.send(stream);
    } catch (error) {
      onDisconnect();
      throw error;
    }
  } finally {
    if (!streaming) {
      detachDisconnect();
      await object?.close();
    }
  }
}

/**
 * Validates and delivers a JPEG thumbnail through the same pinned local or
 * opt-in object storage reader used for renditions. HEAD never calls openStream.
 */
export async function deliverThumbnailFile(
  options: DeliverThumbnailOptions,
): Promise<FastifyReply> {
  const {
    request,
    reply,
    storage,
    objectReader,
    storageKey,
    mimeType,
    fileSizeBytes,
    cacheControl,
    unavailable,
  } = options;

  if (
    mimeType !== "image/jpeg" ||
    !storageKey ||
    fileSizeBytes === undefined ||
    !Number.isSafeInteger(fileSizeBytes) ||
    fileSizeBytes < 1
  ) {
    return unavailable();
  }

  const disconnectController = new AbortController();
  let activeStream: Readable | undefined;
  let disconnectAttached = false;
  const onDisconnect = () => {
    if (!reply.raw.writableFinished) {
      disconnectController.abort();
    }
    activeStream?.destroy();
  };
  const attachDisconnect = () => {
    if (!disconnectAttached) {
      disconnectAttached = true;
      reply.raw.once("close", onDisconnect);
    }
  };
  const detachDisconnect = () => {
    if (disconnectAttached) {
      disconnectAttached = false;
      reply.raw.removeListener("close", onDisconnect);
    }
  };

  if (objectReader) {
    attachDisconnect();
  }

  let object: PinnedObjectReader | null = null;
  let streaming = false;
  try {
    object = await openDeliveryObject({
      storage,
      objectReader,
      storageKey,
      expectedMimeType: "image/jpeg",
      expectedSizeBytes: fileSizeBytes,
      signal: disconnectController.signal,
    });
    if (!object) {
      if (reply.raw.destroyed || reply.raw.writableEnded) return reply;
      return unavailable();
    }

    if (request.method === "HEAD") {
      const response = reply
        .status(200)
        .type("image/jpeg")
        .header("Content-Length", String(fileSizeBytes));
      if (cacheControl !== undefined) {
        response.header("Cache-Control", cacheControl);
      }
      return response.send(Readable.from([]));
    }

    if (reply.raw.destroyed || reply.raw.writableEnded) {
      return reply;
    }

    attachDisconnect();
    const streamResult = await object.openStream({
      mode: "full",
      signal: disconnectController.signal,
    });
    if (streamResult.status !== "ok") {
      if (reply.raw.destroyed || reply.raw.writableEnded) return reply;
      return unavailable();
    }

    const stream = streamResult.stream;
    activeStream = stream;
    stream.once("close", detachDisconnect);
    stream.on("error", (err) =>
      request.log.error({ err }, "Thumbnail streaming error"),
    );

    streaming = true;
    try {
      if (reply.raw.destroyed) {
        onDisconnect();
        return reply;
      }
      const response = reply
        .status(200)
        .type("image/jpeg")
        .header("Content-Length", String(fileSizeBytes));
      if (cacheControl !== undefined) {
        response.header("Cache-Control", cacheControl);
      }
      return response.send(stream);
    } catch (error) {
      onDisconnect();
      throw error;
    }
  } finally {
    if (!streaming) {
      detachDisconnect();
      await object?.close();
    }
  }
}
