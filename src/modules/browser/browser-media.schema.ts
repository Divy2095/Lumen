import { ORDERED_PROFILE_NAMES } from "../media/transcoding-profiles.js";

const text = { type: "string" };
const number = { type: "number" };
const nullableNumber = { type: ["number", "null"] };
const nullableText = { type: ["string", "null"] };
const base = {
  id: text,
  status: {
    type: "string",
    enum: ["uploading", "ready", "failed", "deleting", "deleted"],
  },
  original_filename: text,
  mime_type: text,
  file_size_bytes: number,
  uploaded_bytes: number,
  created_at: text,
};
const jobStates = ["queued", "processing", "completed", "failed", "cancelled"];
const profileName = { type: "string", enum: ORDERED_PROFILE_NAMES };
const renditionOutputProperties = {
  url: nullableText,
  output_id: text,
  confirmed_at: nullableText,
  mime_type: { type: "string", enum: ["video/mp4"] },
  width: nullableNumber,
  height: nullableNumber,
  file_size_bytes: { type: "integer", minimum: 1 },
  version: { type: "integer", minimum: 1 },
  duration_seconds: nullableNumber,
  video_codec: nullableText,
  audio_codec: nullableText,
};
const requiredRenditionOutputProperties = [
  "url",
  "mime_type",
  "width",
  "height",
  "file_size_bytes",
  "version",
  "duration_seconds",
  "video_codec",
  "audio_codec",
];

export const browserErrorResponses = {
  "4xx": {
    type: "object",
    additionalProperties: false,
    required: ["error", "message"],
    properties: { error: text, message: text },
  },
  "5xx": {
    type: "object",
    additionalProperties: false,
    required: ["error", "message"],
    properties: { error: text, message: text },
  },
};

export const browserRegistrationResponse = {
  type: "object",
  additionalProperties: false,
  required: [
    ...Object.keys(base),
    "upload_token",
    "upload_url",
    "upload_expires_at",
  ],
  properties: {
    ...base,
    processing_mode: { type: "string", enum: ["hosted", "export"] },
    upload_token: text,
    upload_url: text,
    upload_expires_at: text,
  },
};

export const browserStatusResponse = {
  type: "object",
  additionalProperties: false,
  required: [
    ...Object.keys(base),
    "updated_at",
    "technical",
    "thumbnail",
    "processing",
    "transcoding",
  ],
  properties: {
    ...base,
    processing_mode: { type: "string", enum: ["hosted", "export"] },
    export: {
      type: "object",
      additionalProperties: false,
      required: [
        "state",
        "settled_at",
        "expires_at",
        "expired_at",
        "original_deleted_at",
        "outputs_deleted_at",
      ],
      properties: {
        state: { type: "string", enum: ["pending", "available", "expired"] },
        settled_at: nullableText,
        expires_at: nullableText,
        expired_at: nullableText,
        original_deleted_at: nullableText,
        outputs_deleted_at: nullableText,
      },
    },
    updated_at: text,
    technical: {
      type: "object",
      additionalProperties: false,
      required: [
        "duration_seconds",
        "width",
        "height",
        "video_codec",
        "audio_codec",
        "bitrate",
        "frame_rate",
      ],
      properties: {
        duration_seconds: nullableNumber,
        width: nullableNumber,
        height: nullableNumber,
        video_codec: nullableText,
        audio_codec: nullableText,
        bitrate: nullableNumber,
        frame_rate: nullableNumber,
      },
    },
    thumbnail: {
      type: "object",
      additionalProperties: false,
      required: ["status"],
      properties: {
        status: { type: "string", enum: ["ready", "not_found", "expired", ...jobStates] },
        url: text,
        output_id: text,
        version: { type: "integer", minimum: 1 },
        confirmed_at: nullableText,
      },
    },
    processing: {
      type: "array",
      items: {
        type: "object",
        additionalProperties: false,
        required: ["operation", "status"],
        properties: {
          operation: {
            type: "string",
            enum: ["extract_metadata", "generate_thumbnail", "transcode"],
          },
          status: { type: "string", enum: jobStates },
        },
      },
    },
    transcoding: {
      type: "object",
      additionalProperties: false,
      required: ["mode", "requested_profiles", "resolution", "profiles"],
      properties: {
        mode: {
          type: ["string", "null"],
          enum: ["automatic", "client_selected", "disabled", null],
        },
        requested_profiles: { type: "array", items: profileName },
        resolution: {
          type: "string",
          enum: [
            "not_requested",
            "awaiting_upload",
            "awaiting_metadata",
            "resolved",
            "blocked",
            "unavailable",
          ],
        },
        profiles: {
          type: "array",
          items: {
            type: "object",
            additionalProperties: false,
            required: [
              "profile",
              "outcome",
              "job_status",
              "skip_reason",
              "current_output",
            ],
            properties: {
              profile: profileName,
              outcome: {
                type: "string",
                enum: [
                  "pending",
                  "skipped",
                  "blocked",
                  "queued",
                  "processing",
                  "failed",
                  "cancelled",
                  "ready",
                  "expired",
                  "unavailable",
                ],
              },
              job_status: { type: ["string", "null"], enum: [...jobStates, null] },
              skip_reason: {
                type: ["string", "null"],
                enum: [
                  "SOURCE_ALREADY_WITHIN_PROFILE",
                  "SOURCE_RESOLUTION_TOO_LOW",
                  null,
                ],
              },
              current_output: {
                type: ["object", "null"],
                additionalProperties: false,
                required: requiredRenditionOutputProperties,
                properties: renditionOutputProperties,
              },
            },
          },
        },
      },
    },
  },
};

export const browserAssetParams = {
  type: "object",
  required: ["id"],
  additionalProperties: false,
  properties: {
    id: {
      type: "string",
      pattern:
        "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$",
    },
  },
};

export const browserRenditionParams = {
  ...browserAssetParams,
  required: ["id", "profile"],
  properties: { ...browserAssetParams.properties, profile: profileName },
};
