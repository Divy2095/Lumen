import type { Readable } from "node:stream";

export type RenditionProfile = "360p" | "480p" | "720p" | "1080p";

export interface RegisterMediaInput {
  original_filename: string;
  mime_type: "video/mp4";
  file_size_bytes: number;
  transcoding?: { enabled?: boolean; profiles?: readonly RenditionProfile[] };
}

export type OutputStatus =
  | { state: "pending" }
  | { state: "unknown" }
  | { state: "ready"; url: string }
  | { state: "failed" | "skipped"; reason: string };

export type TerminalOutputStatus = Exclude<OutputStatus, { state: "pending" }>;

export interface MediaAsset {
  id: string;
  project_id: string;
  status: "uploading" | "ready" | "failed" | "deleting" | "deleted";
  original_filename: string;
  mime_type: string;
  file_size_bytes: number;
  uploaded_bytes: number;
  created_at: string;
  updated_at?: string;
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

export type MediaUpload = string | { stream: Readable; byteLength: number };
export type MediaOutput = { kind: "thumbnail" } | { kind: "rendition"; profile: RenditionProfile };
export interface RequestOptions { signal?: AbortSignal }
export interface WaitOptions extends RequestOptions { timeoutMs?: number; pollIntervalMs?: number }
