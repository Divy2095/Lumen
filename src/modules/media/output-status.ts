import { ORDERED_PROFILE_NAMES, validateTranscodingConfig, type TranscodingProfileName } from "./transcoding-profiles.js";

type Reason = "upload_failed" | "asset_unavailable" | "processing_failed" |
  "processing_cancelled" | "metadata_failed" | "metadata_cancelled" |
  "SOURCE_ALREADY_WITHIN_PROFILE" | "SOURCE_RESOLUTION_TOO_LOW";

export type OutputStatus =
  | { state: "pending" | "unknown" }
  | { state: "ready"; url: string }
  | { state: "failed" | "skipped"; reason: Reason };

export interface AssetOutputStatus {
  thumbnail: OutputStatus;
  renditions: Array<OutputStatus & { profile: TranscodingProfileName }>;
}

export interface OutputJob {
  operation: string;
  profile: string | null;
  status: string;
}

function jobOutcome(status: string | undefined): OutputStatus {
  switch (status) {
    case "queued":
    case "processing": return { state: "pending" };
    case "failed": return { state: "failed", reason: "processing_failed" };
    case "cancelled": return { state: "failed", reason: "processing_cancelled" };
    default: return { state: "unknown" };
  }
}

export function describeAssetOutputs(asset: {
  id: string;
  status: string;
  transcodingConfig: unknown;
  jobs: OutputJob[];
  currentOutputs: string[];
  skipped: unknown;
}): AssetOutputStatus {
  const config = validateTranscodingConfig(asset.transcodingConfig ?? undefined);
  const profiles = !config.valid || config.config?.enabled === false
    ? [] : config.config?.profiles ?? ORDERED_PROFILE_NAMES;
  const root = `/v1/media/${asset.id}`;
  const outputs = new Set(asset.currentOutputs);
  const jobs = new Map(asset.jobs.map(job => [
    job.operation === "transcode" ? `rendition_${job.profile}` : job.operation,
    job.status,
  ]));

  function recordedOutcome(key: string, url: string): OutputStatus | undefined {
    switch (asset.status) {
      case "uploading": return { state: "pending" };
      case "failed": return { state: "failed", reason: "upload_failed" };
      case "deleting":
      case "deleted": return { state: "failed", reason: "asset_unavailable" };
    }
    const jobState = jobs.get(key === "thumbnail" ? "generate_thumbnail" : key);
    if (outputs.has(key)) {
      // Rendition delivery also requires a job for this profile.
      return key === "thumbnail" || jobState ? { state: "ready", url } : { state: "unknown" };
    }
    if (jobState) return jobOutcome(jobState);
  }

  const skipped = new Map<string, Reason>();
  if (Array.isArray(asset.skipped)) {
    for (const entry of asset.skipped) {
      if (typeof entry?.profile === "string" &&
        (entry.reason === "SOURCE_ALREADY_WITHIN_PROFILE" || entry.reason === "SOURCE_RESOLUTION_TOO_LOW")) {
        skipped.set(entry.profile, entry.reason);
      }
    }
  }

  const metadata = jobs.get("extract_metadata");
  function renditionOutcome(profile: TranscodingProfileName): OutputStatus {
    const recorded = recordedOutcome(`rendition_${profile}`, `${root}/renditions/${profile}`);
    if (recorded) return recorded;
    const reason = skipped.get(profile);
    if (reason) return { state: "skipped", reason };
    if (metadata === "failed") return { state: "failed", reason: "metadata_failed" };
    if (metadata === "cancelled") return { state: "failed", reason: "metadata_cancelled" };
    return jobOutcome(metadata);
  }

  return {
    thumbnail: recordedOutcome("thumbnail", `${root}/thumbnail`) ?? { state: "unknown" },
    renditions: profiles.map(profile => ({ profile, ...renditionOutcome(profile) })),
  };
}
