import { createHash } from "node:crypto";
import { constants } from "node:fs";
import { lstat, open, type FileHandle } from "node:fs/promises";
import { basename, dirname } from "node:path";
import { Transform, type TransformCallback } from "node:stream";
import { safeCompareHashes } from "../../shared/crypto.js";
import type { StorageService } from "../../shared/storage/local-storage.service.js";
import {
  expectedClaimStorageKey,
  isValidClaimedUploadIntent,
  isValidStorageDestinationId,
  SHA256_HEX_PATTERN,
  UUID_PATTERN,
  type ClaimedUploadIntent,
  type ObjectVerificationResult,
  type OriginalUploadPublisher,
  type OriginalUploadVerifier,
  type PublishOriginalResult,
} from "../../shared/storage/original-upload.js";
import {
  InvalidStateTransitionError,
  UploadNotCommittedError,
  type MediaAssetPublic,
} from "./media.types.js";

export {
  expectedClaimStorageKey,
  isValidClaimedUploadIntent,
  isValidStorageDestinationId,
  SHA256_HEX_PATTERN,
  UUID_PATTERN,
  type ClaimedUploadIntent,
  type ObjectVerificationResult,
  type OriginalUploadPublisher,
  type OriginalUploadVerifier,
  type PublishOriginalResult,
};

export type RecordUploadIntentResult =
  | { recorded: true }
  | { recorded: false; reason: "claim_invalid_or_expired" };

export type ClaimedUploadState =
  | { kind: "not_found" }
  | { kind: "unclaimed" }
  | { kind: "stale_claim" }
  | { kind: "ready" }
  | { kind: "failed" }
  | { kind: "not_uploading" }
  | { kind: "missing_expected_checksum" }
  | { kind: "invalid_intent" }
  | {
      kind: "uploading";
      intent: ClaimedUploadIntent;
      claimActive: boolean;
    };

export type UploadRecoveryOutcome =
  | { outcome: "already_ready"; asset: MediaAssetPublic }
  | { outcome: "recovered"; asset: MediaAssetPublic }
  | { outcome: "not_found" }
  | { outcome: "unclaimed" }
  | { outcome: "stale_claim" }
  | { outcome: "already_failed" }
  | { outcome: "not_uploading" }
  | { outcome: "missing_expected_checksum" }
  | { outcome: "invalid_intent" }
  | { outcome: "expired_object_retained" }
  | { outcome: "expired_object_missing" }
  | { outcome: "expired_object_unavailable" }
  | { outcome: "expired_object_mismatch" }
  | { outcome: "object_missing" }
  | { outcome: "object_unavailable" }
  | { outcome: "object_mismatch" }
  | { outcome: "claim_changed_or_expired" }
  | { outcome: "commit_outcome_unknown" }
  | { outcome: "not_committed" };

export interface ClaimedUploadRecoveryTarget {
  projectId: string;
  assetId: string;
  claimId: string;
}

export interface ClaimedUploadRecoveryPort {
  getClaimedUploadIntent(
    projectId: string,
    assetId: string,
    claimId: string,
  ): Promise<ClaimedUploadState>;
  finalizeClaimedUpload(intent: ClaimedUploadIntent): Promise<MediaAssetPublic>;
  checkAssetStatus(assetId: string, claimId: string | null): Promise<string | null>;
  getMediaAsset(projectId: string, assetId: string): Promise<MediaAssetPublic | null>;
}

export interface Sha256Transform extends Transform {
  getDigest(): string;
}

export function createSha256Transform(): Sha256Transform {
  const hash = createHash("sha256");
  let digest: string | undefined;
  const transform = new Transform({
    transform(chunk: Buffer, _encoding: BufferEncoding, callback: TransformCallback) {
      hash.update(chunk);
      this.push(chunk);
      callback();
    },
  }) as Sha256Transform;
  transform.getDigest = () => {
    digest ??= hash.digest("hex");
    return digest;
  };
  return transform;
}

async function verifyFileAtPath(
  filePath: string,
  expectedSizeBytes: number,
  expectedSha256: string,
): Promise<ObjectVerificationResult> {
  if (
    !Number.isSafeInteger(expectedSizeBytes) ||
    expectedSizeBytes <= 0 ||
    !SHA256_HEX_PATTERN.test(expectedSha256)
  ) {
    return { status: "unavailable", reason: "security_violation" };
  }

  let handle: FileHandle | undefined;
  try {
    const entry = await lstat(filePath);
    if (entry.isSymbolicLink()) {
      return { status: "unavailable", reason: "symlink" };
    }
    if (!entry.isFile()) {
      return { status: "unavailable", reason: "not_regular_file" };
    }
    handle = await open(filePath, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0));
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code === "ENOENT") return { status: "missing" };
    if (code === "ELOOP") return { status: "unavailable", reason: "symlink" };
    return { status: "unavailable", reason: "io_error" };
  }

  try {
    const fileStat = await handle.stat();
    if (!fileStat.isFile()) {
      return { status: "unavailable", reason: "not_regular_file" };
    }
    if (fileStat.size !== expectedSizeBytes) {
      return { status: "mismatch", reason: "size_mismatch" };
    }

    const hash = createHash("sha256");
    let bytesRead = 0;
    const stream = handle.createReadStream();
    for await (const chunk of stream) {
      const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      bytesRead += buffer.length;
      if (bytesRead > expectedSizeBytes) {
        return { status: "mismatch", reason: "size_mismatch" };
      }
      hash.update(buffer);
    }

    if (bytesRead !== expectedSizeBytes) {
      return { status: "mismatch", reason: "size_mismatch" };
    }

    const actualSha256 = hash.digest("hex");
    if (!safeCompareHashes(actualSha256, expectedSha256)) {
      return { status: "mismatch", reason: "checksum_mismatch" };
    }

    return { status: "matched", sizeBytes: bytesRead, sha256: actualSha256 };
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    if (code === "ENOENT") return { status: "missing" };
    return { status: "unavailable", reason: "io_error" };
  } finally {
    await handle.close();
  }
}

export async function verifyLocalUploadObject(
  storage: Pick<StorageService, "resolvePath">,
  storageKey: string,
  expectedSizeBytes: number,
  expectedSha256: string,
): Promise<ObjectVerificationResult> {
  let filePath: string;
  try {
    filePath = storage.resolvePath(storageKey);
  } catch (err) {
    const message = err instanceof Error ? err.message : "";
    if (message.includes("symlink")) {
      return { status: "unavailable", reason: "symlink" };
    }
    return { status: "unavailable", reason: "security_violation" };
  }
  return verifyFileAtPath(filePath, expectedSizeBytes, expectedSha256);
}

export async function verifyLocalTempUploadFile(
  storage: Pick<StorageService, "getTempDir" | "resolvePath">,
  tempFilePath: string,
  expectedSizeBytes: number,
  expectedSha256: string,
): Promise<ObjectVerificationResult> {
  try {
    const tempDir = storage.getTempDir();
    if (dirname(tempFilePath) !== tempDir) {
      return { status: "unavailable", reason: "security_violation" };
    }
    const checkedPath = storage.resolvePath(`.tmp/${basename(tempFilePath)}`);
    if (checkedPath !== tempFilePath) {
      return { status: "unavailable", reason: "security_violation" };
    }
    return await verifyFileAtPath(checkedPath, expectedSizeBytes, expectedSha256);
  } catch (err) {
    const message = err instanceof Error ? err.message : "";
    if (message.includes("symlink")) {
      return { status: "unavailable", reason: "symlink" };
    }
    return { status: "unavailable", reason: "security_violation" };
  }
}

export function createLocalOriginalUploadVerifier(
  storage: Pick<StorageService, "resolvePath">,
): OriginalUploadVerifier {
  return {
    async verifyOriginal(intent) {
      if (!isValidClaimedUploadIntent(intent)) {
        return { status: "unavailable", reason: "security_violation" };
      }
      return verifyLocalUploadObject(
        storage,
        intent.storageKey,
        intent.fileSizeBytes,
        intent.expectedSha256,
      );
    },
  };
}

export function createLocalOriginalUploadPublisher(
  storage: Pick<StorageService, "commitFile" | "resolvePath" | "unlinkFile">,
): OriginalUploadPublisher {
  const verifier = createLocalOriginalUploadVerifier(storage);
  return {
    async publishOriginal(tempFilePath, intent) {
      if (!isValidClaimedUploadIntent(intent)) {
        throw new Error("Invalid claimed upload intent");
      }
      await storage.commitFile(tempFilePath, intent.storageKey);
      return { tempFileConsumed: true };
    },
    verifyOriginal(intent) {
      return verifier.verifyOriginal(intent);
    },
    async removeUncommittedOriginal(intent) {
      if (!isValidClaimedUploadIntent(intent)) {
        return false;
      }
      let filePath: string;
      try {
        filePath = storage.resolvePath(intent.storageKey);
      } catch {
        return false;
      }
      return storage.unlinkFile(filePath);
    },
  };
}

export async function verifyOriginalWithIntent(
  verifier: OriginalUploadVerifier,
  intent: ClaimedUploadIntent,
): Promise<ObjectVerificationResult> {
  if (!isValidClaimedUploadIntent(intent)) {
    return { status: "unavailable", reason: "security_violation" };
  }
  try {
    const result = await verifier.verifyOriginal(intent);
    if (result.status !== "matched") return result;
    if (result.sizeBytes !== intent.fileSizeBytes) {
      return { status: "mismatch", reason: "size_mismatch" };
    }
    if (
      !SHA256_HEX_PATTERN.test(result.sha256) ||
      !safeCompareHashes(result.sha256, intent.expectedSha256)
    ) {
      return { status: "mismatch", reason: "checksum_mismatch" };
    }
    return result;
  } catch {
    return { status: "unavailable", reason: "io_error" };
  }
}

export interface OriginalVerifierResolver {
  resolveDestination(destinationId: string | null | undefined): {
    originalPublisher: OriginalUploadVerifier;
  };
}

function isVerifierResolver(
  verifier: OriginalUploadVerifier | OriginalVerifierResolver,
): verifier is OriginalVerifierResolver {
  return (
    typeof (verifier as OriginalVerifierResolver).resolveDestination ===
    "function"
  );
}

/**
 * Repeatable, persisted-intent recovery for a claimed original upload.
 * Uses no in-memory state, never deletes objects, never transitions expired
 * claims to ready, and preserves legacy claims without a recorded checksum.
 */
export async function recoverClaimedUpload(
  mediaService: ClaimedUploadRecoveryPort,
  verifierOrResolver: OriginalUploadVerifier | OriginalVerifierResolver,
  target: ClaimedUploadRecoveryTarget,
): Promise<UploadRecoveryOutcome> {
  if (
    !UUID_PATTERN.test(target.projectId) ||
    !UUID_PATTERN.test(target.assetId) ||
    !UUID_PATTERN.test(target.claimId)
  ) {
    return { outcome: "invalid_intent" };
  }

  const state = await mediaService.getClaimedUploadIntent(
    target.projectId,
    target.assetId,
    target.claimId,
  );

  switch (state.kind) {
    case "not_found":
      return { outcome: "not_found" };
    case "unclaimed":
      return { outcome: "unclaimed" };
    case "stale_claim":
      return { outcome: "stale_claim" };
    case "failed":
      return { outcome: "already_failed" };
    case "not_uploading":
      return { outcome: "not_uploading" };
    case "missing_expected_checksum":
      return { outcome: "missing_expected_checksum" };
    case "invalid_intent":
      return { outcome: "invalid_intent" };
    case "ready": {
      const asset = await mediaService.getMediaAsset(
        target.projectId,
        target.assetId,
      );
      if (!asset) return { outcome: "commit_outcome_unknown" };
      return { outcome: "already_ready", asset };
    }
    case "uploading":
      break;
  }

  let verifier: OriginalUploadVerifier;
  if (isVerifierResolver(verifierOrResolver)) {
    try {
      verifier = verifierOrResolver.resolveDestination(
        state.intent.storageDestinationId ?? null,
      ).originalPublisher;
    } catch {
      return {
        outcome: state.claimActive
          ? "object_unavailable"
          : "expired_object_unavailable",
      };
    }
  } else {
    if (typeof state.intent.storageDestinationId === "string") {
      return {
        outcome: state.claimActive
          ? "object_unavailable"
          : "expired_object_unavailable",
      };
    }
    verifier = verifierOrResolver;
  }

  const verification = await verifyOriginalWithIntent(verifier, state.intent);

  if (!state.claimActive) {
    switch (verification.status) {
      case "matched":
        return { outcome: "expired_object_retained" };
      case "missing":
        return { outcome: "expired_object_missing" };
      case "unavailable":
        return { outcome: "expired_object_unavailable" };
      case "mismatch":
        return { outcome: "expired_object_mismatch" };
    }
  }

  if (verification.status !== "matched") {
    switch (verification.status) {
      case "missing":
        return { outcome: "object_missing" };
      case "unavailable":
        return { outcome: "object_unavailable" };
      case "mismatch":
        return { outcome: "object_mismatch" };
    }
  }

  try {
    const asset = await mediaService.finalizeClaimedUpload(state.intent);
    return { outcome: "recovered", asset };
  } catch (err) {
    if (err instanceof UploadNotCommittedError) {
      return { outcome: "not_committed" };
    }
    let confirmedStatus: string | null = null;
    try {
      confirmedStatus = await mediaService.checkAssetStatus(
        target.assetId,
        target.claimId,
      );
    } catch {
      return { outcome: "commit_outcome_unknown" };
    }
    if (confirmedStatus === "ready") {
      const asset = await mediaService.getMediaAsset(
        target.projectId,
        target.assetId,
      );
      if (!asset) return { outcome: "commit_outcome_unknown" };
      return { outcome: "already_ready", asset };
    }
    if (err instanceof InvalidStateTransitionError) {
      return { outcome: "claim_changed_or_expired" };
    }
    return { outcome: "commit_outcome_unknown" };
  }
}
