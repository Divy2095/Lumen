import { lstat, opendir } from "node:fs/promises";
import { basename, join } from "node:path";
import { defaultStorageService } from "./local-storage.service.js";

const uuid = "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}";
const patterns = [
  ["claim_upload", new RegExp(`^${uuid}\\.${uuid}\\.upload\\.tmp$`, "i")],
  ["legacy_upload", new RegExp(`^${uuid}\\.upload\\.tmp$`, "i")],
  ["thumbnail", new RegExp(`^thumb-${uuid}\\.tmp$`, "i")],
  ["rendition", new RegExp(`^transcode_(?:360p|480p|720p|1080p)-${uuid}\\.tmp$`, "i")],
] as const;

interface InventoryFile {
  filename: string | null;
  classification: typeof patterns[number][0] | "unrecognized";
  ownership: "possible" | "unknown";
  size_bytes: number;
  modified_at: string;
  age_ms: number;
}

function isMissing(error: unknown): boolean {
  return typeof error === "object" && error !== null && "code" in error && error.code === "ENOENT";
}

export async function inventoryTempFiles(
  limit = 100,
  storage: Pick<typeof defaultStorageService, "getTempDir"> = defaultStorageService,
) {
  if (!Number.isInteger(limit) || limit < 1 || limit > 1_000) {
    throw new RangeError("Temporary inventory limit must be between 1 and 1000");
  }
  // Deliberately avoid init(), which can create storage directories.
  const path = storage.getTempDir();
  const initial = await lstat(path).catch((error: unknown) => {
    if (isMissing(error)) return null;
    throw error;
  });
  const report = {
    status: initial ? "available" : "missing",
    as_of: new Date().toISOString(),
    inspected_entries: 0,
    skipped_entries: 0,
    limit_reached: false,
    files: [] as InventoryFile[],
  };
  if (!initial) return report;
  if (!initial.isDirectory()) throw new Error("Invalid temporary directory");

  const verifyDirectory = async () => {
    if (storage.getTempDir() !== path) throw new Error("Temporary directory changed");
    const current = await lstat(path);
    if (!current.isDirectory() || current.dev !== initial.dev || current.ino !== initial.ino) {
      throw new Error("Temporary directory changed");
    }
  };

  const asOf = Date.parse(report.as_of);
  const directory = await opendir(path, { bufferSize: 1, recursive: false });
  try {
    await verifyDirectory();
    while (report.inspected_entries < limit) {
      const entry = await directory.read();
      if (!entry) break;
      report.inspected_entries++;
      // Do not resolve symlinks, descend into directories, or open any file contents.
      if (!entry.isFile() || entry.name !== basename(entry.name) || /[\\\uFFFD]/u.test(entry.name)) {
        report.skipped_entries++;
        continue;
      }

      await verifyDirectory();
      const info = await lstat(join(path, entry.name)).catch((error: unknown) => {
        if (isMissing(error)) return null;
        throw error;
      });
      if (!info?.isFile()) {
        report.skipped_entries++;
        continue;
      }
      const classification = patterns.find(([, pattern]) => pattern.exec(entry.name)?.[0] === entry.name)?.[0];
      report.files.push({
        filename: classification ? entry.name : null,
        classification: classification ?? "unrecognized",
        ownership: classification ? "possible" : "unknown",
        size_bytes: info.size,
        modified_at: info.mtime.toISOString(),
        age_ms: Math.max(0, asOf - info.mtime.getTime()),
      });
    }
    await verifyDirectory();
  } finally {
    await directory.close();
  }
  report.limit_reached = report.inspected_entries === limit;
  return report;
}
