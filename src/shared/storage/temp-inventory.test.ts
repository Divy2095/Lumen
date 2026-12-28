import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { lstat, mkdir, mkdtemp, readFile, readdir, rm, symlink, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { it, type TestContext } from "node:test";
import { promisify } from "node:util";
import { LocalStorageService } from "./local-storage.service.js";
import { inventoryTempFiles } from "./temp-inventory.js";

const asset = "01900000-0000-7000-8000-000000000001";
const claim = "01900000-0000-7000-8000-000000000002";
const run = promisify(execFile);

async function fixture(t: TestContext) {
  const dir = await mkdtemp(join(tmpdir(), "lumen-temp-inventory-"));
  t.after(() => rm(dir, { force: true, recursive: true }));
  const root = join(dir, "storage");
  const temp = join(root, ".tmp");
  return { dir, root, temp, storage: new LocalStorageService(root) };
}

it("lists metadata and possible attribution without altering files or reporting arbitrary filenames", async (t) => {
  const f = await fixture(t);
  await mkdir(f.temp, { recursive: true });
  const expected = [
    [`${asset}.${claim}.upload.tmp`, "claim_upload"],
    [`${asset}.upload.tmp`, "legacy_upload"],
    [`thumb-${claim}.tmp`, "thumbnail"],
    [`transcode_720p-${claim}.tmp`, "rendition"],
    ["private-user-filename.tmp", "unrecognized"],
  ] as const;
  const modified = new Date("2000-01-01T00:00:00Z");
  for (const [filename] of expected) {
    await writeFile(join(f.temp, filename), "data");
    await utimes(join(f.temp, filename), modified, modified);
  }
  const report = await inventoryTempFiles(100, f.storage);
  assert.equal(report.status, "available");
  assert.equal(report.inspected_entries, expected.length);
  assert.equal(report.skipped_entries, 0);
  assert.equal(report.limit_reached, false);
  for (const [filename, category] of expected) {
    assert.deepEqual(report.files.find(file => file.classification === category), {
      filename: category === "unrecognized" ? null : filename,
      classification: category,
      ownership: category === "unrecognized" ? "unknown" : "possible",
      size_bytes: 4,
      modified_at: modified.toISOString(),
      age_ms: Date.parse(report.as_of) - modified.getTime(),
    });
    assert.equal(await readFile(join(f.temp, filename), "utf8"), "data");
    assert.equal((await lstat(join(f.temp, filename))).mtimeMs, modified.getTime());
  }
  assert.doesNotMatch(JSON.stringify(report), /private-user-filename/);
  assert.deepEqual((await readdir(f.temp)).sort(), expected.map(([name]) => name).sort());
});

it("reports absent storage without creating it and rejects a non-directory .tmp", async (t) => {
  const f = await fixture(t);
  assert.equal((await inventoryTempFiles(1, f.storage)).status, "missing");
  assert.deepEqual(await readdir(f.dir), []);
  await mkdir(f.root);
  await writeFile(f.temp, "keep");
  await assert.rejects(inventoryTempFiles(1, f.storage), /Invalid temporary directory/);
  assert.equal(await readFile(f.temp, "utf8"), "keep");
});

it("rejects a symlinked .tmp and skips symlinks and nested directories", async (t) => {
  const f = await fixture(t);
  await mkdir(f.root);
  const outside = join(f.dir, "outside");
  await mkdir(outside);
  const name = `thumb-${claim}.tmp`;
  await writeFile(join(outside, name), "outside");
  await symlink(outside, f.temp, "dir");
  await assert.rejects(inventoryTempFiles(20, f.storage), /symlink/);

  // Use a separate root for testing entry-level guards.
  const nestedRoot = join(f.dir, "nested-storage");
  const temp = join(nestedRoot, ".tmp");
  await mkdir(join(temp, "subdir"), { recursive: true });
  await writeFile(join(temp, "subdir", name), "nested");
  await symlink(join(outside, name), join(temp, name), "file");
  const report = await inventoryTempFiles(20, new LocalStorageService(nestedRoot));
  assert.deepEqual(report.files, []);
  assert.equal(report.inspected_entries, 2);
  assert.equal(report.skipped_entries, 2);
  assert.equal(await readFile(join(outside, name), "utf8"), "outside");
});

it("enforces the entry budget and refuses an invalid limit before resolving storage", async (t) => {
  const f = await fixture(t);
  await mkdir(f.temp, { recursive: true });
  for (let i = 0; i < 5; i++) await mkdir(join(f.temp, `nested-${i}`));
  const report = await inventoryTempFiles(2, f.storage);
  assert.equal(report.inspected_entries, 2);
  assert.equal(report.skipped_entries, 2);
  assert.equal(report.limit_reached, true);
  for (const limit of [0, 1.1, NaN, 1001]) {
    await assert.rejects(inventoryTempFiles(limit, {
      getTempDir: () => assert.fail("invalid limit must fail before resolving storage"),
    }), RangeError);
  }
});

it("the manual CLI works without a database and sanitizes storage errors", async (t) => {
  const f = await fixture(t);
  const options = {
    env: { ...process.env, STORAGE_BASE_DIR: f.root, PGHOST: "invalid.invalid", PGPASSWORD: "" },
    timeout: 10_000,
  };
  const args = ["--import", "tsx", "src/scripts/list-temp-files.ts"];
  const { stdout } = await run(process.execPath, [...args, "--limit", "1"], options);
  assert.equal(JSON.parse(stdout).status, "missing");
  await mkdir(f.root);
  await writeFile(f.temp, "file");
  await assert.rejects(run(process.execPath, args, options), {
    code: 1,
    stdout: "",
    stderr: "Unable to inspect the configured temporary directory safely.\n",
  });
  await assert.rejects(run(process.execPath, [...args, "--limit", "1001"], options), {
    code: 1,
    stdout: "",
    stderr: "Usage: npm run storage:temp:list -- [--limit <1-1000>]\n",
  });
});
