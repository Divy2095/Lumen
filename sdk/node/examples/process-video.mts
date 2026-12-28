import { stat } from "node:fs/promises";
import { basename } from "node:path";
import { LumenClient, LumenError, type MediaOutput, type RegisterMediaInput } from "@lumen-media/node";

const [videoPath, thumbnailPath = "thumbnail.jpg"] = process.argv.slice(2);
const { LUMEN_ORIGIN, LUMEN_API_KEY } = process.env;
if (!videoPath || !LUMEN_ORIGIN || !LUMEN_API_KEY) {
  throw new Error("Set LUMEN_ORIGIN and LUMEN_API_KEY, then pass the path to an MP4.");
}

const client = new LumenClient({ baseUrl: LUMEN_ORIGIN, apiKey: LUMEN_API_KEY });
try {
  const input: RegisterMediaInput = {
    original_filename: basename(videoPath),
    mime_type: "video/mp4",
    file_size_bytes: (await stat(videoPath)).size,
    transcoding: { profiles: ["360p"] },
  };
  const registration = await client.registerMedia(input, { signal: AbortSignal.timeout(10_000) });
  console.log(`Asset ID: ${registration.id}`);
  await client.uploadMedia(registration, videoPath, { signal: AbortSignal.timeout(120_000) });

  const target: MediaOutput = { kind: "thumbnail" };
  const thumbnail = await client.waitForOutput(registration.id, target, { timeoutMs: 180_000 });
  if (thumbnail.state !== "ready") throw new Error(`Thumbnail state: ${thumbnail.state}`);
  await client.downloadThumbnail(registration.id, thumbnailPath, { signal: AbortSignal.timeout(30_000) });
  console.log(`Saved ${thumbnailPath}`);
} catch (error) {
  if (error instanceof LumenError) {
    console.error(`${error.code}: ${error.message}`);
    process.exitCode = 1;
  } else {
    throw error;
  }
}
