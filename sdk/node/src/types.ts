import type { Readable } from "node:stream";

export type RenditionProfile = "360p" | "480p" | "720p" | "1080p";
export type ProcessingMode = "hosted" | "export";
export type ExportState = "pending" | "available" | "expired";

export interface ProjectSettings {
  id: string;
  name: string;
  status: string;
  processing_mode: ProcessingMode;
}

export interface MediaExportInfo {
  state: ExportState;
  settled_at: string | null;
  expires_at: string | null;
  expired_at: string | null;
  original_deleted_at: string | null;
  outputs_deleted_at: string | null;
}

export interface RegisterMediaInput {
  original_filename: string;
  mime_type: "video/mp4";
  file_size_bytes: number;
  transcoding?: { enabled?: boolean; profiles?: readonly RenditionProfile[] };
}

export type OutputStatus =
  | { state: "pending" }
  | { state: "unknown" }
  | {
      state: "ready";
      url: string;
      output_id?: string;
      version?: number;
      confirmed_at?: string | null;
    }
  | {
      state: "expired";
      reason: string;
      output_id?: string;
      version?: number;
      confirmed_at?: string | null;
    }
  | { state: "failed" | "skipped"; reason: string };

export type TerminalOutputStatus = Exclude<OutputStatus, { state: "pending" }>;

export interface MediaAsset {
  id: string;
  project_id: string;
  status: "uploading" | "ready" | "failed" | "deleting" | "deleted";
  processing_mode?: ProcessingMode;
  original_filename: string;
  mime_type: string;
  file_size_bytes: number;
  uploaded_bytes: number;
  created_at: string;
  updated_at?: string;
  export?: MediaExportInfo;
  output_status?: {
    thumbnail: OutputStatus;
    renditions: Array<OutputStatus & { profile: RenditionProfile }>;
  };
}

export interface MediaRegistration extends MediaAsset {
  upload_token: string;
  upload_url: string;
  upload_expires_at: string;
}

export interface ConfirmExportOutputInput {
  output_id: string;
  version: number;
}

export interface ConfirmExportOutputResult {
  asset_id: string;
  output_id: string;
  version: number;
  output_type: "thumbnail" | "rendition";
  logical_key: string;
  confirmed_at: string;
  expires_at: string | null;
}

export type MediaUpload = string | { stream: Readable; byteLength: number };
export type MediaOutput = { kind: "thumbnail" } | { kind: "rendition"; profile: RenditionProfile };
export interface RequestOptions { signal?: AbortSignal }
export interface WaitOptions extends RequestOptions { timeoutMs?: number; pollIntervalMs?: number }
