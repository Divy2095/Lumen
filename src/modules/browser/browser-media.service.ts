import type { Pool } from "pg";
import {
  ORDERED_PROFILE_NAMES,
  validateTranscodingConfig,
  type SkipReasonCode,
  type TranscodingProfileName,
} from "../media/transcoding-profiles.js";

export type ProcessingState =
  | "queued"
  | "processing"
  | "completed"
  | "failed"
  | "cancelled";
export interface BrowserJobState {
  operation: "extract_metadata" | "generate_thumbnail" | "transcode";
  status: ProcessingState;
}

interface RenditionOutput {
  logical_key: string;
  width: number | null;
  height: number | null;
  file_size_bytes: string;
  version: number;
  duration_seconds: unknown;
  video_codec: unknown;
  audio_codec: unknown;
}

interface BrowserAssetRow {
  id: string;
  status: "uploading" | "ready" | "failed" | "deleting" | "deleted";
  original_filename: string;
  mime_type: string;
  file_size_bytes: string;
  uploaded_bytes: string;
  created_at: Date;
  updated_at: Date;
  duration_seconds: string | null;
  width: number | null;
  height: number | null;
  video_codec: string | null;
  audio_codec: string | null;
  bitrate: string | null;
  frame_rate: string | null;
  transcoding_config: unknown;
  eligible_profiles: unknown;
  skipped_profiles: unknown;
  jobs: (BrowserJobState & { profile: string | null })[];
  has_thumbnail: boolean;
  rendition_outputs: RenditionOutput[];
}

const numeric = (value: string | number | null) =>
  value === null ? null : Number(value);

type Resolution =
  | "not_requested"
  | "awaiting_upload"
  | "awaiting_metadata"
  | "resolved"
  | "blocked"
  | "unavailable";
type ProfileOutcome =
  | Exclude<ProcessingState, "completed">
  | "ready"
  | "skipped"
  | "pending"
  | "blocked"
  | "unavailable";

function transcodingStatus(
  asset: BrowserAssetRow,
  metadataState: ProcessingState | undefined,
) {
  const config = validateTranscodingConfig(asset.transcoding_config ?? undefined);
  const mode = !config.valid
    ? null
    : config.config?.enabled === false
      ? "disabled"
      : config.config?.profiles
        ? "client_selected"
        : "automatic";
  const requested =
    mode === "automatic"
      ? ORDERED_PROFILE_NAMES
      : mode === "client_selected"
        ? config.config?.profiles ?? []
        : [];
  const jobs = new Map(
    asset.jobs
      .filter((job) => job.operation === "transcode")
      .map((job) => [job.profile, job.status]),
  );
  const outputs = new Map(
    asset.rendition_outputs.map((output) => [output.logical_key, output]),
  );
  const eligible = new Set(
    Array.isArray(asset.eligible_profiles)
      ? asset.eligible_profiles.map((entry) => entry?.profile)
      : [],
  );
  const skipped = new Map<TranscodingProfileName, SkipReasonCode>();
  if (Array.isArray(asset.skipped_profiles)) {
    for (const entry of asset.skipped_profiles) {
      if (
        ORDERED_PROFILE_NAMES.includes(entry?.profile) &&
        (entry.reason === "SOURCE_ALREADY_WITHIN_PROFILE" ||
          entry.reason === "SOURCE_RESOLUTION_TOO_LOW")
      ) {
        skipped.set(entry.profile, entry.reason);
      }
    }
  }
  let resolution: Resolution = "unavailable";
  if (config.valid) {
    if (requested.length === 0) resolution = "not_requested";
    else if (asset.status === "uploading") resolution = "awaiting_upload";
    else if (
      asset.status !== "ready" ||
      metadataState === "failed" ||
      metadataState === "cancelled"
    ) {
      resolution = "blocked";
    } else if (metadataState === "queued" || metadataState === "processing") {
      resolution = "awaiting_metadata";
    } else if (
      metadataState === "completed" &&
      requested.every((profile) => eligible.has(profile) !== skipped.has(profile))
    ) {
      resolution = "resolved";
    }
  }

  return {
    mode,
    requested_profiles: requested,
    resolution,
    profiles: requested.map((profile) => {
      const job_status = jobs.get(profile) ?? null;
      const output = outputs.get(`rendition_${profile}`);
      const recordedBytes = Number(output?.file_size_bytes);
      const current_output =
        job_status && output && Number.isSafeInteger(recordedBytes) && recordedBytes > 0
          ? {
              url: `/v1/browser/media/${asset.id}/renditions/${profile}`,
              mime_type: "video/mp4",
              width: output.width,
              height: output.height,
              file_size_bytes: recordedBytes,
              version: output.version,
              duration_seconds:
                typeof output.duration_seconds === "number" &&
                Number.isFinite(output.duration_seconds) &&
                output.duration_seconds > 0
                  ? output.duration_seconds
                  : null,
              video_codec:
                typeof output.video_codec === "string" ? output.video_codec : null,
              audio_codec:
                typeof output.audio_codec === "string" ? output.audio_codec : null,
            }
          : null;
      const skip_reason =
        metadataState === "completed" &&
        !job_status &&
        !output &&
        !eligible.has(profile)
          ? skipped.get(profile) ?? null
          : null;
      let outcome: ProfileOutcome = "unavailable";
      if (current_output) outcome = "ready";
      else if (job_status && job_status !== "completed") outcome = job_status;
      else if (!job_status) {
        if (skip_reason) outcome = "skipped";
        else if (
          resolution === "awaiting_upload" ||
          resolution === "awaiting_metadata"
        ) {
          outcome = "pending";
        } else if (resolution === "blocked") outcome = "blocked";
      }
      return { profile, outcome, job_status, skip_reason, current_output };
    }),
  };
}

export class BrowserMediaService {
  constructor(private readonly db: Pick<Pool, "query">) {}

  async getStatus(projectId: string, assetId: string) {
    // One statement keeps the asset, resolution, jobs and outputs on the same PostgreSQL snapshot.
    const assets = await this.db.query<BrowserAssetRow>(
      `SELECT id, status, original_filename, mime_type, file_size_bytes, uploaded_bytes,
              created_at, updated_at, duration_seconds, width, height, video_codec,
              audio_codec, bitrate, frame_rate, transcoding_config,
              a.metadata->'transcoding'->'eligible' AS eligible_profiles,
              CASE WHEN jsonb_typeof(a.metadata->'transcoding'->'skipped') = 'array'
                THEN a.metadata->'transcoding'->'skipped'
                ELSE a.metadata->'skipped_profiles'
              END AS skipped_profiles,
              COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                  'operation', j.operation, 'status', j.status,
                  'profile', j.parameters->>'profile'
                ) ORDER BY j.created_at, j.id)
                FROM processing_jobs j WHERE j.media_asset_id = a.id AND j.project_id = a.project_id
              ), '[]'::jsonb) AS jobs,
              EXISTS (
                SELECT 1 FROM media_outputs o
                WHERE o.media_asset_id = a.id AND o.output_type = 'thumbnail' AND o.is_current
              ) AS has_thumbnail,
              COALESCE((
                SELECT jsonb_agg(jsonb_build_object(
                  'logical_key', o.logical_key, 'width', o.width, 'height', o.height,
                  'file_size_bytes', o.file_size_bytes::text, 'version', o.version,
                  'duration_seconds', o.metadata->'duration_seconds',
                  'video_codec', o.metadata->'video_codec', 'audio_codec', o.metadata->'audio_codec'
                ))
                FROM media_outputs o
                WHERE o.media_asset_id = a.id AND o.output_type = 'rendition'
                  AND o.mime_type = 'video/mp4' AND o.is_current
              ), '[]'::jsonb) AS rendition_outputs
       FROM media_assets a WHERE id = $1 AND project_id = $2`,
      [assetId, projectId],
    );
    const asset = assets.rows[0];
    if (!asset) return null;

    const thumbnailJob = asset.jobs.findLast(
      (job) => job.operation === "generate_thumbnail",
    );
    const metadataJob = asset.jobs.findLast(
      (job) => job.operation === "extract_metadata",
    );
    const thumbnailStatus = asset.has_thumbnail
      ? "ready"
      : thumbnailJob && thumbnailJob.status !== "completed"
        ? thumbnailJob.status
        : "not_found";

    return {
      id: asset.id,
      status: asset.status,
      original_filename: asset.original_filename,
      mime_type: asset.mime_type,
      file_size_bytes: Number(asset.file_size_bytes),
      uploaded_bytes: Number(asset.uploaded_bytes),
      created_at: asset.created_at.toISOString(),
      updated_at: asset.updated_at.toISOString(),
      technical: {
        duration_seconds: numeric(asset.duration_seconds),
        width: asset.width,
        height: asset.height,
        video_codec: asset.video_codec,
        audio_codec: asset.audio_codec,
        bitrate: numeric(asset.bitrate),
        frame_rate: numeric(asset.frame_rate),
      },
      thumbnail: asset.has_thumbnail
        ? {
            status: thumbnailStatus,
            url: `/v1/browser/media/${asset.id}/thumbnail`,
          }
        : { status: thumbnailStatus },
      processing: asset.jobs.map((job) => ({
        operation: job.operation,
        status: job.status,
      })),
      transcoding: transcodingStatus(asset, metadataJob?.status),
    };
  }
}
