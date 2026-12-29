export const UUID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
export const SHA256_HEX_PATTERN = /^[0-9a-f]{64}$/;
export const STORAGE_DESTINATION_ID_PATTERN =
  /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

export function isValidStorageDestinationId(value: unknown): value is string {
  return (
    typeof value === "string" && STORAGE_DESTINATION_ID_PATTERN.test(value)
  );
}

export interface ClaimedUploadIntent {
  assetId: string;
  projectId: string;
  claimId: string;
  storageKey: string;
  storageDestinationId?: string | null | undefined;
  fileSizeBytes: number;
  expectedSha256: string;
}

export type ObjectVerificationResult =
  | { status: "matched"; sizeBytes: number; sha256: string }
  | { status: "missing" }
  | {
      status: "unavailable";
      reason:
        | "not_regular_file"
        | "symlink"
        | "io_error"
        | "security_violation"
        | "checksum_unavailable";
    }
  | { status: "mismatch"; reason: "size_mismatch" | "checksum_mismatch" };

export interface PublishOriginalResult {
  /**
   * True when the adapter takes responsibility for removing the staged file.
   * False when the caller owns cleanup after publication.
   */
  tempFileConsumed: boolean;
}

export interface OriginalUploadVerifier {
  /**
   * Verifies that the durable original at intent.storageKey exists and matches
   * intent.fileSizeBytes and intent.expectedSha256 (e.g. local file read or
   * S3 HeadObject with ChecksumMode: "ENABLED"). Must fail closed to "unavailable"
   * when checksum metadata is absent, unsupported, or unreadable.
   */
  verifyOriginal(intent: ClaimedUploadIntent): Promise<ObjectVerificationResult>;
}

export interface OriginalUploadPublisher extends OriginalUploadVerifier {
  /**
   * Create-only publication of a verified local scratch file to intent.storageKey.
   * Must not overwrite an existing object (e.g. local hard-link or S3 PutObject
   * with IfNoneMatch: "*" and ChecksumSHA256).
   *
   * Resolves only when this attempt confirmed creation. Any error (including
   * already-exists / precondition failed or ambiguous transport failure) throws so
   * the caller verifies the destination via verifyOriginal before adopting or failing closed.
   */
  publishOriginal(
    tempFilePath: string,
    intent: ClaimedUploadIntent,
  ): Promise<PublishOriginalResult>;

  /**
   * Optional rollback cleanup invoked ONLY after this attempt created the object,
   * PostgreSQL finalization failed before COMMIT, and markUploadFailed confirmed
   * a fenced transition to 'failed'. Adapters that do not delete durable objects
   * (e.g. immutable S3 publication) omit this method.
   */
  removeUncommittedOriginal?(intent: ClaimedUploadIntent): Promise<boolean>;
}

export function expectedClaimStorageKey(
  projectId: string,
  assetId: string,
  claimId: string,
): string {
  return `media/${projectId}/${assetId}/uploads/${claimId}/original.mp4`;
}

export function isValidClaimedUploadIntent(
  intent: ClaimedUploadIntent,
): boolean {
  if (
    !intent ||
    typeof intent !== "object" ||
    typeof intent.projectId !== "string" ||
    typeof intent.assetId !== "string" ||
    typeof intent.claimId !== "string" ||
    typeof intent.storageKey !== "string" ||
    typeof intent.expectedSha256 !== "string"
  ) {
    return false;
  }
  if (
    intent.storageDestinationId !== undefined &&
    intent.storageDestinationId !== null &&
    !isValidStorageDestinationId(intent.storageDestinationId)
  ) {
    return false;
  }
  return (
    UUID_PATTERN.test(intent.projectId) &&
    UUID_PATTERN.test(intent.assetId) &&
    UUID_PATTERN.test(intent.claimId) &&
    Number.isSafeInteger(intent.fileSizeBytes) &&
    intent.fileSizeBytes > 0 &&
    SHA256_HEX_PATTERN.test(intent.expectedSha256) &&
    intent.storageKey ===
      expectedClaimStorageKey(intent.projectId, intent.assetId, intent.claimId)
  );
}
