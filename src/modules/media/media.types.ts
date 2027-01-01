import type {
  TranscodingConfig,
  SkippedProfile,
  TranscodingProfileName,
} from "./transcoding-profiles.js";
import type { AssetOutputStatus } from "./output-status.js";
import type {
  ExportLifecyclePublic,
  ProcessingMode,
} from "./export-settlement.js";

export interface ProjectSettingsPublic {
  id: string;
  name: string;
  status: string;
  processing_mode: ProcessingMode;
}

export interface RegisterMediaInput {
  original_filename: string;
  mime_type: string;
  file_size_bytes: number;
  transcoding?: TranscodingConfig | undefined;
}

export interface RegisterMediaResponse {
  id: string;
  project_id: string;
  status: string;
  processing_mode?: ProcessingMode | undefined;
  original_filename: string;
  mime_type: string;
  file_size_bytes: number;
  uploaded_bytes: number;
  upload_token: string;
  upload_url: string;
  upload_expires_at: string;
  created_at: string;
  transcoding_config?: TranscodingConfig | null | undefined;
}

export interface ThumbnailInfo {
  status: "ready" | "processing" | "failed" | "not_found" | "expired";
  url?: string | undefined;
  output_id?: string | undefined;
  version?: number | undefined;
  confirmed_at?: string | null | undefined;
  mime_type?: string | undefined;
  width?: number | null | undefined;
  height?: number | null | undefined;
  file_size_bytes?: number | undefined;
  created_at?: string | undefined;
}

export interface TranscodingRenditionInfo {
  profile: TranscodingProfileName;
  status: string;
  target_width?: number | undefined;
  target_height?: number | undefined;
  width?: number | undefined;
  height?: number | undefined;
  file_size_bytes?: number | undefined;
  mime_type?: string | undefined;
  version?: number | undefined;
  output_id?: string | undefined;
  confirmed_at?: string | null | undefined;
  completed_at?: string | undefined;
  url?: string | undefined;
  job_id?: string | undefined;
}

export interface TranscodingStatusInfo {
  mode?: string | undefined;
  skipped: SkippedProfile[];
  renditions: TranscodingRenditionInfo[];
}

export interface MediaAssetPublic {
  id: string;
  project_id: string;
  status: string;
  processing_mode?: ProcessingMode | undefined;
  original_filename: string;
  mime_type: string;
  file_size_bytes: number;
  uploaded_bytes: number;
  created_at: string;
  updated_at: string;
  export?: ExportLifecyclePublic | undefined;
  thumbnail?: ThumbnailInfo | undefined;
  transcoding_config?: TranscodingConfig | null | undefined;
  transcoding?: TranscodingStatusInfo | undefined;
  skipped_profiles?: SkippedProfile[] | undefined;
  output_status?: AssetOutputStatus;
}

export interface UploadAsset {
  id: string;
  projectId: string;
  fileSizeBytes: number;
  storageKey: string;
  storageDestinationId?: string | null | undefined;
}

export type ClaimUploadResult<T extends UploadAsset = UploadAsset> =
  | { claimed: true; asset: T }
  | {
      claimed: false;
      reason:
        | "invalid_token"
        | "expired"
        | "already_uploaded"
        | "in_progress_or_consumed"
        | "processing_capacity_exceeded";
      activeCount?: number | undefined;
      limit?: number | undefined;
    };

export type ThumbnailDeliveryResult =
  | {
      status: "ready";
      storageKey: string;
      storageDestinationId: string | null;
      mimeType: string;
      fileSizeBytes: number;
      processingMode: ProcessingMode;
    }
  | { status: "expired" };

export interface RenditionDeliveryResult {
  status:
    | "ready"
    | "processing"
    | "failed"
    | "expired"
    | "not_found"
    | "asset_not_found"
    | "invalid_profile";
  processingMode?: ProcessingMode | undefined;
  storageKey?: string | undefined;
  storageDestinationId?: string | null | undefined;
  mimeType?: string | undefined;
  fileSizeBytes?: number | undefined;
  width?: number | undefined;
  height?: number | undefined;
  version?: number | undefined;
}

export type ConfirmExportOutputOutcome =
  | {
      status: "confirmed";
      result: {
        asset_id: string;
        output_id: string;
        version: number;
        output_type: "thumbnail" | "rendition";
        logical_key: string;
        confirmed_at: string;
        expires_at: string | null;
      };
    }
  | { status: "asset_not_found" }
  | { status: "invalid_processing_mode" }
  | { status: "output_not_found" }
  | { status: "export_expired" };

export class InvalidStateTransitionError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "InvalidStateTransitionError";
  }
}

/** The upload finalizer failed before sending COMMIT. */
export class UploadNotCommittedError extends Error {}

/** The upload claim COMMIT outcome is uncertain; never retry blindly or open a writer. */
export class UploadClaimOutcomeUnknownError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "UploadClaimOutcomeUnknownError";
  }
}
