import assert from "node:assert/strict";
import { it } from "node:test";
import { describeAssetOutputs } from "./output-status.js";

it("distinguishes ready, failed, skipped, and incomplete historical output records", () => {
  const asset = {
    id: "asset",
    status: "ready",
    transcodingConfig: null,
    jobs: [
      { operation: "generate_thumbnail", profile: null, status: "cancelled" },
      { operation: "transcode", profile: "480p", status: "completed" },
      { operation: "transcode", profile: "720p", status: "completed" },
    ],
    currentOutputs: ["rendition_360p", "rendition_480p"],
    skipped: [{ profile: "1080p", reason: "SOURCE_ALREADY_WITHIN_PROFILE" }],
  };
  assert.deepEqual(describeAssetOutputs(asset), {
    thumbnail: { state: "failed", reason: "processing_cancelled" },
    renditions: [
      { profile: "360p", state: "unknown" },
      { profile: "480p", state: "ready", url: "/v1/media/asset/renditions/480p" },
      { profile: "720p", state: "unknown" },
      { profile: "1080p", state: "skipped", reason: "SOURCE_ALREADY_WITHIN_PROFILE" },
    ],
  });
  assert.deepEqual(describeAssetOutputs({ ...asset, transcodingConfig: { enabled: false } }).renditions, []);
});

it("reports requested outputs before upload and maps upstream metadata failure to renditions only", () => {
  const asset = {
    id: "asset", status: "uploading", transcodingConfig: { profiles: ["720p"] },
    jobs: [], currentOutputs: [], skipped: [],
  };
  assert.deepEqual(describeAssetOutputs(asset), {
    thumbnail: { state: "pending" }, renditions: [{ profile: "720p", state: "pending" }],
  });
  assert.deepEqual(describeAssetOutputs({ ...asset, status: "ready", jobs: [
    { operation: "extract_metadata", profile: null, status: "failed" },
    { operation: "generate_thumbnail", profile: null, status: "queued" },
  ] }), {
    thumbnail: { state: "pending" }, renditions: [{ profile: "720p", state: "failed", reason: "metadata_failed" }],
  });
});

it("enriches export-mode outputs with identities and marks ready outputs expired while preserving failed and skipped", () => {
  const outputMetadata = new Map([
    ["thumbnail", { outputId: "out-thumb", version: 1, confirmedAt: "2026-01-01T01:00:00.000Z" }],
    ["rendition_360p", { outputId: "out-360", version: 2, confirmedAt: null }],
  ]);
  const base = {
    id: "asset",
    status: "ready",
    transcodingConfig: { profiles: ["360p", "480p", "720p"] },
    jobs: [
      { operation: "extract_metadata", profile: null, status: "completed" },
      { operation: "generate_thumbnail", profile: null, status: "completed" },
      { operation: "transcode", profile: "360p", status: "completed" },
      { operation: "transcode", profile: "480p", status: "failed" },
    ],
    currentOutputs: ["thumbnail", "rendition_360p"],
    skipped: [{ profile: "720p", reason: "SOURCE_ALREADY_WITHIN_PROFILE" }],
    processingMode: "export" as const,
    outputMetadata,
  };
  assert.deepEqual(describeAssetOutputs({ ...base, exportExpired: false }), {
    thumbnail: {
      state: "ready",
      url: "/v1/media/asset/thumbnail",
      output_id: "out-thumb",
      version: 1,
      confirmed_at: "2026-01-01T01:00:00.000Z",
    },
    renditions: [
      {
        profile: "360p",
        state: "ready",
        url: "/v1/media/asset/renditions/360p",
        output_id: "out-360",
        version: 2,
        confirmed_at: null,
      },
      { profile: "480p", state: "failed", reason: "processing_failed" },
      { profile: "720p", state: "skipped", reason: "SOURCE_ALREADY_WITHIN_PROFILE" },
    ],
  });
  assert.deepEqual(describeAssetOutputs({ ...base, exportExpired: true }), {
    thumbnail: {
      state: "expired",
      reason: "export_expired",
      output_id: "out-thumb",
      version: 1,
      confirmed_at: "2026-01-01T01:00:00.000Z",
    },
    renditions: [
      {
        profile: "360p",
        state: "expired",
        reason: "export_expired",
        output_id: "out-360",
        version: 2,
        confirmed_at: null,
      },
      { profile: "480p", state: "failed", reason: "processing_failed" },
      { profile: "720p", state: "skipped", reason: "SOURCE_ALREADY_WITHIN_PROFILE" },
    ],
  });
});
