import type { Readable } from "node:stream";

export type ObjectReadFailureReason =
  | "io_error"
  | "security_violation"
  | "size_mismatch"
  | "content_type_mismatch"
  | "validator_unavailable"
  | "invalid_metadata"
  | "precondition_failed"
  | "upstream_mismatch";

export type ObjectOpenStreamOptions =
  | {
      mode: "full";
      signal?: AbortSignal | undefined;
    }
  | {
      mode: "partial";
      start: number;
      end: number;
      signal?: AbortSignal | undefined;
    };

export type ObjectOpenStreamResult =
  | { status: "ok"; stream: Readable }
  | { status: "missing" }
  | { status: "mismatch"; reason: ObjectReadFailureReason }
  | { status: "unavailable"; reason: ObjectReadFailureReason };

export interface PinnedObjectReader {
  readonly sizeBytes: number;
  readonly mimeType: string;
  openStream(
    options: ObjectOpenStreamOptions,
  ): Promise<ObjectOpenStreamResult>;
  close(): Promise<void> | void;
}

export type ObjectOpenResult =
  | { status: "ok"; object: PinnedObjectReader }
  | { status: "missing" }
  | { status: "mismatch"; reason: ObjectReadFailureReason }
  | { status: "unavailable"; reason: ObjectReadFailureReason };

export interface ObjectStorageReader {
  openObject(input: {
    storageKey: string;
    expectedMimeType: string;
    expectedSizeBytes: number;
    signal?: AbortSignal | undefined;
  }): Promise<ObjectOpenResult>;
}
