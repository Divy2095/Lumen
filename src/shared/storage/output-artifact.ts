import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { lstat, open, type FileHandle } from "node:fs/promises";
import { SHA256_HEX_PATTERN, UUID_PATTERN } from "./original-upload.js";
import { isValidMediaObjectKey } from "./s3-object-reader.js";

export type OutputArtifactType = "thumbnail" | "rendition";
export type OutputArtifactContentType = "image/jpeg" | "video/mp4";

export interface OutputArtifactIntent {
  projectId: string;
  mediaAssetId: string;
  outputId: string;
  outputType: OutputArtifactType;
  storageKey: string;
  contentType: OutputArtifactContentType;
  fileSizeBytes: number;
  sha256: string;
}

export interface OutputArtifactPublishOptions {
  signal?: AbortSignal | undefined;
}

export interface OutputArtifactPublishResult {
  /**
   * True when the adapter takes responsibility for removing the staged file.
   * False when the caller owns cleanup after publication.
   */
  tempFileConsumed: boolean;
}

export interface OutputArtifactPublisher {
  /**
   * Create-only publication of a validated local output artifact to intent.storageKey.
   * Must not overwrite an existing object (e.g. S3 PutObject with IfNoneMatch: "*",
   * ChecksumSHA256, and ExpectedBucketOwner).
   *
   * Resolves only when this attempt confirmed creation. Any error (including
   * precondition failed or ambiguous transport failure) throws without deleting
   * durable objects.
   */
  publishOutput(
    tempFilePath: string,
    intent: OutputArtifactIntent,
    options?: OutputArtifactPublishOptions,
  ): Promise<OutputArtifactPublishResult>;
}

const RENDITION_PROFILE_SUFFIX_PATTERN = /^(?:360p|480p|720p|1080p)$/;

export function expectedThumbnailStorageKey(
  projectId: string,
  mediaAssetId: string,
  outputId: string,
): string {
  return `media/${projectId}/${mediaAssetId}/thumbnails/thumbnail_default_${outputId}.jpg`;
}

export function expectedRenditionStorageKey(
  projectId: string,
  mediaAssetId: string,
  profile: string,
  outputId: string,
): string {
  return `media/${projectId}/${mediaAssetId}/renditions/rendition_${profile}_${outputId}.mp4`;
}

export function isValidOutputArtifactIntent(
  intent: OutputArtifactIntent,
): boolean {
  if (!intent || typeof intent !== "object") return false;
  if (
    typeof intent.projectId !== "string" ||
    typeof intent.mediaAssetId !== "string" ||
    typeof intent.outputId !== "string" ||
    typeof intent.storageKey !== "string" ||
    typeof intent.sha256 !== "string" ||
    !UUID_PATTERN.test(intent.projectId) ||
    !UUID_PATTERN.test(intent.mediaAssetId) ||
    !UUID_PATTERN.test(intent.outputId) ||
    !Number.isSafeInteger(intent.fileSizeBytes) ||
    intent.fileSizeBytes <= 0 ||
    !SHA256_HEX_PATTERN.test(intent.sha256) ||
    !isValidMediaObjectKey(intent.storageKey)
  ) {
    return false;
  }

  if (intent.outputType === "thumbnail") {
    return (
      intent.contentType === "image/jpeg" &&
      intent.storageKey ===
        expectedThumbnailStorageKey(
          intent.projectId,
          intent.mediaAssetId,
          intent.outputId,
        )
    );
  }

  if (intent.outputType === "rendition") {
    if (intent.contentType !== "video/mp4") return false;
    const prefix = `media/${intent.projectId}/${intent.mediaAssetId}/renditions/rendition_`;
    const suffix = `_${intent.outputId}.mp4`;
    if (
      !intent.storageKey.startsWith(prefix) ||
      !intent.storageKey.endsWith(suffix)
    ) {
      return false;
    }
    const profile = intent.storageKey.slice(
      prefix.length,
      intent.storageKey.length - suffix.length,
    );
    return RENDITION_PROFILE_SUFFIX_PATTERN.test(profile);
  }

  return false;
}

/**
 * Computes the SHA-256 hex digest of a regular non-symlink local file while
 * confirming its exact byte length matches expectedSizeBytes.
 */
export async function computeFileSha256AndVerifySize(
  filePath: string,
  expectedSizeBytes: number,
): Promise<string> {
  if (!Number.isSafeInteger(expectedSizeBytes) || expectedSizeBytes <= 0) {
    throw new Error("Expected output size must be a positive safe integer");
  }
  const entry = await lstat(filePath);
  if (entry.isSymbolicLink() || !entry.isFile()) {
    throw new Error("Output artifact file must be a regular non-symlink file");
  }

  let handle: FileHandle | undefined;
  try {
    handle = await open(
      filePath,
      constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0),
    );
    const fileStat = await handle.stat();
    if (!fileStat.isFile() || fileStat.size !== expectedSizeBytes) {
      throw new Error("Output artifact file does not match expected size");
    }

    const hash = createHash("sha256");
    const buffer = Buffer.allocUnsafe(Math.min(64 * 1024, expectedSizeBytes));
    let totalBytes = 0;

    for (;;) {
      const { bytesRead } = await handle.read(buffer, 0, buffer.length, null);
      if (bytesRead === 0) break;
      totalBytes += bytesRead;
      if (totalBytes > expectedSizeBytes) {
        throw new Error("Output artifact file exceeded expected size");
      }
      hash.update(buffer.subarray(0, bytesRead));
    }

    if (totalBytes !== expectedSizeBytes) {
      throw new Error("Output artifact file does not match expected size");
    }

    return hash.digest("hex");
  } finally {
    await handle?.close();
  }
}
