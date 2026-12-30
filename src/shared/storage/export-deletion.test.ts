import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { it } from "node:test";
import { DeleteObjectCommand } from "@aws-sdk/client-s3";
import {
  createLocalExportObjectDeleter,
  isValidScopedExportTarget,
  S3ExportObjectDeleter,
  type S3DeleteCommandClient,
} from "./export-deletion.js";
import { LocalStorageService } from "./local-storage.service.js";
import { createStorageRuntime } from "./storage-runtime.js";

const projectId = randomUUID();
const assetId = randomUUID();
const claimId = randomUUID();
const outputId = randomUUID();

const originalKey = `media/${projectId}/${assetId}/uploads/${claimId}/original.mp4`;
const thumbKey = `media/${projectId}/${assetId}/thumbnails/thumbnail_default_${outputId}.jpg`;
const renditionKey = `media/${projectId}/${assetId}/renditions/rendition_360p_${outputId}.mp4`;

it("validates exact scoped export keys and rejects prefixes, traversals, and cross-asset keys", () => {
  assert.equal(
    isValidScopedExportTarget({
      kind: "original",
      projectId,
      assetId,
      claimId,
      storageKey: originalKey,
    }),
    true,
  );
  assert.equal(
    isValidScopedExportTarget({
      kind: "output",
      projectId,
      assetId,
      outputId,
      outputType: "thumbnail",
      logicalKey: "thumbnail_default",
      storageKey: thumbKey,
    }),
    true,
  );
  assert.equal(
    isValidScopedExportTarget({
      kind: "output",
      projectId,
      assetId,
      outputId,
      outputType: "rendition",
      logicalKey: "rendition_360p",
      storageKey: renditionKey,
    }),
    true,
  );

  for (const invalid of [
    {
      kind: "original" as const,
      projectId,
      assetId,
      claimId,
      storageKey: `media/${projectId}/${assetId}/`,
    },
    {
      kind: "original" as const,
      projectId,
      assetId,
      claimId,
      storageKey: `media/${projectId}/${assetId}/uploads/${randomUUID()}/original.mp4`,
    },
    {
      kind: "output" as const,
      projectId,
      assetId,
      outputId,
      outputType: "rendition" as const,
      logicalKey: "rendition_720p",
      storageKey: renditionKey,
    },
    {
      kind: "output" as const,
      projectId,
      assetId,
      outputId,
      outputType: "thumbnail" as const,
      logicalKey: "thumbnail_default",
      storageKey: `media/${randomUUID()}/${assetId}/thumbnails/thumbnail_default_${outputId}.jpg`,
    },
    {
      kind: "original" as const,
      projectId,
      assetId,
      claimId,
      storageKey: `media/${projectId}/${assetId}/../secret.mp4`,
    },
  ]) {
    assert.equal(isValidScopedExportTarget(invalid), false);
  }
});

it("local export deletion treats ENOENT as absent success and rejects symlinks, directories, and I/O failures", async () => {
  const dir = await mkdtemp(join(tmpdir(), "lumen-export-del-"));
  try {
    const storage = new LocalStorageService(dir);
    await storage.init();
    const deleter = createLocalExportObjectDeleter(storage);

    // 1. Existing file deletes cleanly
    const fullOriginal = storage.resolvePath(originalKey);
    await mkdir(join(fullOriginal, ".."), { recursive: true });
    await writeFile(fullOriginal, "original-bytes");
    assert.deepEqual(
      await deleter.deleteObject({
        kind: "original",
        projectId,
        assetId,
        claimId,
        storageKey: originalKey,
      }),
      { status: "deleted", alreadyAbsent: false },
    );

    // 2. Absent file (ENOENT) succeeds idempotently with alreadyAbsent: true
    assert.deepEqual(
      await deleter.deleteObject({
        kind: "original",
        projectId,
        assetId,
        claimId,
        storageKey: originalKey,
      }),
      { status: "deleted", alreadyAbsent: true },
    );

    // 3. Symlink fails closed (not deleted, non-retryable security failure)
    const outside = join(dir, "outside.jpg");
    await writeFile(outside, "keep-me");
    const fullThumb = storage.resolvePath(thumbKey);
    await mkdir(join(fullThumb, ".."), { recursive: true });
    await symlink(outside, fullThumb);
    const symlinkRes = await deleter.deleteObject({
      kind: "output",
      projectId,
      assetId,
      outputId,
      outputType: "thumbnail",
      logicalKey: "thumbnail_default",
      storageKey: thumbKey,
    });
    assert.equal(symlinkRes.status, "failed");
    assert.equal(symlinkRes.retryable, false);
    assert.equal(symlinkRes.reason, "symlink");

    // 4. Directory fails closed as not_regular_file
    const fullRendition = storage.resolvePath(renditionKey);
    await mkdir(fullRendition, { recursive: true });
    const dirRes = await deleter.deleteObject({
      kind: "output",
      projectId,
      assetId,
      outputId,
      outputType: "rendition",
      logicalKey: "rendition_360p",
      storageKey: renditionKey,
    });
    assert.deepEqual(dirRes, {
      status: "failed",
      retryable: false,
      reason: "not_regular_file",
    });

    // 5. Aborted signal returns retryable io_error without deleting
    const controller = new AbortController();
    controller.abort();
    const aborted = await deleter.deleteObject(
      {
        kind: "original",
        projectId,
        assetId,
        claimId,
        storageKey: originalKey,
      },
      { signal: controller.signal },
    );
    assert.equal(aborted.status, "failed");
    assert.equal(aborted.retryable, true);
    assert.equal(aborted.reason, "io_error");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

it("S3 export deletion issues single exact-key DeleteObject with ExpectedBucketOwner and treats errors as retryable", async () => {
  const sent: DeleteObjectCommand[] = [];
  let mode: "ok" | "error" | "hang" = "ok";
  const client: S3DeleteCommandClient = {
    async send(command, options) {
      assert.ok(command instanceof DeleteObjectCommand);
      sent.push(command);
      if (mode === "error") {
        const err = new Error("ServiceUnavailable") as Error & {
          $metadata?: { httpStatusCode?: number };
        };
        err.name = "ServiceUnavailable";
        err.$metadata = { httpStatusCode: 503 };
        throw err;
      }
      if (mode === "hang") {
        await new Promise((_resolve, reject) => {
          options?.abortSignal?.addEventListener(
            "abort",
            () => reject(new Error("aborted")),
            { once: true },
          );
        });
      }
      return { $metadata: { httpStatusCode: 204 } };
    },
  };

  const deleter = new S3ExportObjectDeleter(
    {
      bucket: "lumen-export-test",
      region: "us-east-1",
      expectedBucketOwner: "123456789012",
      requestTimeoutMs: 50,
    },
    { client },
  );

  // Valid key sends DeleteObject with exact Bucket, Key, ExpectedBucketOwner
  const ok = await deleter.deleteObject({
    kind: "output",
    projectId,
    assetId,
    outputId,
    outputType: "rendition",
    logicalKey: "rendition_360p",
    storageKey: renditionKey,
  });
  assert.deepEqual(ok, { status: "deleted", alreadyAbsent: false });
  assert.equal(sent.length, 1);
  assert.deepEqual(sent[0]!.input, {
    Bucket: "lumen-export-test",
    Key: renditionKey,
    ExpectedBucketOwner: "123456789012",
  });

  // Unscoped/prefix key never touches S3 client
  const bad = await deleter.deleteObject({
    kind: "original",
    projectId,
    assetId,
    claimId,
    storageKey: `media/${projectId}/${assetId}/uploads/`,
  });
  assert.deepEqual(bad, {
    status: "failed",
    retryable: false,
    reason: "security_violation",
  });
  assert.equal(sent.length, 1);

  // 503 maps to retryable io_error
  mode = "error";
  const failed = await deleter.deleteObject({
    kind: "original",
    projectId,
    assetId,
    claimId,
    storageKey: originalKey,
  });
  assert.equal(failed.status, "failed");
  assert.equal(failed.retryable, true);
  assert.equal(failed.reason, "io_error");

  // Timeout maps to retryable io_error
  mode = "hang";
  const timedOut = await deleter.deleteObject({
    kind: "original",
    projectId,
    assetId,
    claimId,
    storageKey: originalKey,
  });
  assert.deepEqual(timedOut, {
    status: "failed",
    retryable: true,
    reason: "io_error",
    code: "TimeoutError",
  });
});

it("StorageRuntime wires exportObjectDeleter for both local and S3 destinations", async () => {
  const dir = await mkdtemp(join(tmpdir(), "lumen-rt-del-"));
  const sent: string[] = [];
  const runtime = createStorageRuntime({
    env: {
      STORAGE_BACKEND: "local",
      STORAGE_DEFAULT_DESTINATION_ID: "local-main",
      STORAGE_DESTINATIONS: JSON.stringify({
        "local-main": { backend: "local", baseDir: dir },
        "s3-main": {
          backend: "s3",
          bucket: "lumen-export-rt",
          region: "us-east-1",
          expectedBucketOwner: "123456789012",
        },
      }),
    },
    createClient: () =>
      ({
        async send(command: unknown) {
          if (command instanceof DeleteObjectCommand) {
            sent.push(String(command.input.Key));
            return { $metadata: { httpStatusCode: 204 } };
          }
          throw new Error("unexpected command");
        },
        destroy() {},
      }) as never,
  });
  try {
    const s3Dest = runtime.resolveDestination("s3-main");
    const res = await s3Dest.exportObjectDeleter.deleteObject({
      kind: "original",
      projectId,
      assetId,
      claimId,
      storageKey: originalKey,
    });
    assert.deepEqual(res, { status: "deleted", alreadyAbsent: false });
    assert.deepEqual(sent, [originalKey]);

    const localDest = runtime.resolveDestination("local-main");
    const localRes = await localDest.exportObjectDeleter.deleteObject({
      kind: "original",
      projectId,
      assetId,
      claimId,
      storageKey: originalKey,
    });
    assert.deepEqual(localRes, { status: "deleted", alreadyAbsent: true });
  } finally {
    runtime.close();
    await rm(dir, { recursive: true, force: true });
  }
});
