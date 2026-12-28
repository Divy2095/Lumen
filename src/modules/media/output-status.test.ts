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
