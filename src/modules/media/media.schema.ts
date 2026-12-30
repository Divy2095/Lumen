import { getStorageConfig } from "../../config/storage.js";

const UUID_REGEX =
  "^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$";

export function registrationBodySchema() {
  return {
    type: "object",
    required: ["original_filename", "mime_type", "file_size_bytes"],
    additionalProperties: false,
    properties: {
      original_filename: { type: "string", minLength: 1, maxLength: 255 },
      mime_type: { type: "string", enum: ["video/mp4"] },
      file_size_bytes: {
        type: "integer",
        minimum: 1,
        maximum: getStorageConfig().maxUploadSizeBytes,
      },
      transcoding: { type: "object", additionalProperties: true },
    },
  };
}

export const assetIdParamsSchema = {
  type: "object",
  required: ["id"],
  additionalProperties: false,
  properties: {
    id: { type: "string", pattern: UUID_REGEX },
  },
} as const;

export const confirmExportOutputBodySchema = {
  type: "object",
  required: ["output_id", "version"],
  additionalProperties: false,
  properties: {
    output_id: { type: "string", pattern: UUID_REGEX },
    version: { type: "integer", minimum: 1, maximum: 2_147_483_647 },
  },
} as const;
