import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, readdir, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { it } from "node:test";
import {
  ChecksumAlgorithm,
  ChecksumType,
  PutObjectCommand,
  type PutObjectCommandOutput,
} from "@aws-sdk/client-s3";
import { LocalStorageService } from "./local-storage.service.js";
import {
  computeFileSha256AndVerifySize,
  expectedRenditionStorageKey,
  expectedThumbnailStorageKey,
  isValidOutputArtifactIntent,
  type OutputArtifactIntent,
} from "./output-artifact.js";
import { sha256HexToBase64 } from "./s3-original-storage.js";
import {
  S3OutputStorageAdapter,
  type S3OutputCommandClient,
} from "./s3-output-storage.js";

const projectId = randomUUID();
const assetId = randomUUID();
const thumbOutputId = randomUUID();
const renditionOutputId = randomUUID();
const jpegBytes = Buffer.from([0xff, 0xd8, 0xff, 0xe0, 0x00, 0x02, 0xff, 0xd9]);
const mp4Bytes = Buffer.from("000000106674797069736f6d00000000", "hex");
const jpegSha256Hex = createHash("sha256").update(jpegBytes).digest("hex");
const jpegSha256Base64 = sha256HexToBase64(jpegSha256Hex);
const mp4Sha256Hex = createHash("sha256").update(mp4Bytes).digest("hex");
const mp4Sha256Base64 = sha256HexToBase64(mp4Sha256Hex);
const otherSha256Base64 = sha256HexToBase64(
  createHash("sha256").update(Buffer.from("wrong")).digest("hex"),
);

const validConfig = {
  bucket: "lumen-outputs-private",
  region: "us-east-1",
  expectedBucketOwner: "123456789012",
  requestTimeoutMs: 500,
  uploadTimeoutMs: 500,
};

function makeThumbIntent(
  overrides: Partial<OutputArtifactIntent> = {},
): OutputArtifactIntent {
  return {
    projectId,
    mediaAssetId: assetId,
    outputId: thumbOutputId,
    outputType: "thumbnail",
    storageKey: expectedThumbnailStorageKey(projectId, assetId, thumbOutputId),
    contentType: "image/jpeg",
    fileSizeBytes: jpegBytes.length,
    sha256: jpegSha256Hex,
    ...overrides,
  };
}

function makeRenditionIntent(
  overrides: Partial<OutputArtifactIntent> = {},
): OutputArtifactIntent {
  return {
    projectId,
    mediaAssetId: assetId,
    outputId: renditionOutputId,
    outputType: "rendition",
    storageKey: expectedRenditionStorageKey(
      projectId,
      assetId,
      "360p",
      renditionOutputId,
    ),
    contentType: "video/mp4",
    fileSizeBytes: mp4Bytes.length,
    sha256: mp4Sha256Hex,
    ...overrides,
  };
}

function createFakeClient(
  handler: (
    command: PutObjectCommand,
    options?: { abortSignal?: AbortSignal },
  ) => Promise<PutObjectCommandOutput>,
) {
  const calls: Array<{
    command: PutObjectCommand;
    abortSignal: AbortSignal | undefined;
  }> = [];
  let destroyed = false;

  const client: S3OutputCommandClient = {
    send(command, options) {
      calls.push({ command, abortSignal: options?.abortSignal });
      return handler(command, options);
    },
    destroy() {
      destroyed = true;
    },
  };

  return { client, calls, isDestroyed: () => destroyed };
}

function makeHttpError(
  name: string,
  httpStatusCode?: number,
  extra?: Record<string, unknown>,
) {
  const err = new Error(`raw secret error detail: ${name}`) as Error &
    Record<string, unknown>;
  err.name = name;
  if (httpStatusCode !== undefined) err.$metadata = { httpStatusCode };
  if (extra) Object.assign(err, extra);
  return err;
}

function nonCanonicalSha256Base64(validBase64: string): string {
  const alphabet =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  const lastIndex = alphabet.indexOf(validBase64[42]!);
  return `${validBase64.slice(0, 42)}${alphabet[lastIndex ^ 1]}=`;
}

async function createStagedFile(
  t: { after(fn: () => Promise<void>): void },
  content: Buffer,
  name = "artifact.tmp",
) {
  const directory = await mkdtemp(join(tmpdir(), "lumen-s3-out-"));
  const storage = new LocalStorageService(directory);
  await storage.init();
  const filePath = join(storage.getTempDir(), name);
  await writeFile(filePath, content);
  t.after(async () => {
    await rm(directory, { recursive: true, force: true });
  });
  return { directory, storage, filePath };
}

it("validates output artifact intents strictly for thumbnails and renditions", () => {
  assert.equal(isValidOutputArtifactIntent(makeThumbIntent()), true);
  for (const profile of ["360p", "480p", "720p", "1080p"]) {
    assert.equal(
      isValidOutputArtifactIntent(
        makeRenditionIntent({
          storageKey: expectedRenditionStorageKey(
            projectId,
            assetId,
            profile,
            renditionOutputId,
          ),
        }),
      ),
      true,
    );
  }

  assert.equal(
    isValidOutputArtifactIntent(makeThumbIntent({ projectId: "not-a-uuid" })),
    false,
  );
  assert.equal(
    isValidOutputArtifactIntent(
      makeThumbIntent({ contentType: "video/mp4" }),
    ),
    false,
  );
  assert.equal(
    isValidOutputArtifactIntent(
      makeRenditionIntent({ contentType: "image/jpeg" }),
    ),
    false,
  );
  assert.equal(
    isValidOutputArtifactIntent(
      makeRenditionIntent({
        storageKey: expectedRenditionStorageKey(
          projectId,
          assetId,
          "4k",
          renditionOutputId,
        ),
      }),
    ),
    false,
  );
  assert.equal(
    isValidOutputArtifactIntent(
      makeThumbIntent({
        storageKey: `media/${projectId}/${assetId}/thumbnails/other_${thumbOutputId}.jpg`,
      }),
    ),
    false,
  );
  assert.equal(
    isValidOutputArtifactIntent(
      makeRenditionIntent({ fileSizeBytes: 0 }),
    ),
    false,
  );
  assert.equal(
    isValidOutputArtifactIntent(
      makeRenditionIntent({ sha256: mp4Sha256Hex.toUpperCase() }),
    ),
    false,
  );
});

it("computes SHA-256 and rejects size mismatches and symlinks", async (t) => {
  const { filePath, storage } = await createStagedFile(t, mp4Bytes);
  assert.equal(
    await computeFileSha256AndVerifySize(filePath, mp4Bytes.length),
    mp4Sha256Hex,
  );
  await assert.rejects(
    computeFileSha256AndVerifySize(filePath, mp4Bytes.length + 1),
    /expected size/,
  );
  await assert.rejects(
    computeFileSha256AndVerifySize(filePath, 0),
    /positive safe integer/,
  );
  await assert.rejects(
    computeFileSha256AndVerifySize(storage.getTempDir(), mp4Bytes.length),
    /regular non-symlink/,
  );

  const linkPath = join(storage.getTempDir(), "link.tmp");
  try {
    await symlink(filePath, linkPath);
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "EPERM") return;
    throw err;
  }
  await assert.rejects(
    computeFileSha256AndVerifySize(linkPath, mp4Bytes.length),
    /regular non-symlink/,
  );
});

it("publishes thumbnail create-only with exact headers, checksum, owner, and releases handle", async (t) => {
  const { filePath, storage } = await createStagedFile(t, jpegBytes, "thumb.tmp");
  let capturedBody: Buffer | undefined;
  const fake = createFakeClient(async (command) => {
    assert.ok(command instanceof PutObjectCommand);
    const chunks: Buffer[] = [];
    for await (const chunk of command.input.Body as AsyncIterable<Buffer>) {
      chunks.push(Buffer.from(chunk));
    }
    capturedBody = Buffer.concat(chunks);
    return {
      $metadata: {},
      ChecksumSHA256: jpegSha256Base64,
      ChecksumType: ChecksumType.FULL_OBJECT,
    };
  });

  const adapter = new S3OutputStorageAdapter(validConfig, { client: fake.client });
  const intent = makeThumbIntent();
  const result = await adapter.publishOutput(filePath, intent);
  assert.deepEqual(result, { tempFileConsumed: false });
  assert.equal(fake.calls.length, 1);
  assert.deepEqual(capturedBody, jpegBytes);

  const input = fake.calls[0]!.command.input;
  assert.equal(input.Bucket, validConfig.bucket);
  assert.equal(input.Key, intent.storageKey);
  assert.equal(input.ContentLength, jpegBytes.length);
  assert.equal(input.ContentType, "image/jpeg");
  assert.equal(input.IfNoneMatch, "*");
  assert.equal(input.ExpectedBucketOwner, validConfig.expectedBucketOwner);
  assert.equal(input.ChecksumAlgorithm, ChecksumAlgorithm.SHA256);
  assert.equal(input.ChecksumSHA256, jpegSha256Base64);
  assert.equal(input.ACL, undefined);

  assert.equal(await storage.unlinkFile(filePath), true);
  assert.deepEqual(await readdir(storage.getTempDir()), []);

  adapter.close();
  assert.equal(fake.isDestroyed(), false);
});

it("publishes rendition and accepts omitted ChecksumType when canonical SHA-256 matches", async (t) => {
  const { filePath } = await createStagedFile(t, mp4Bytes, "rendition.tmp");
  const fake = createFakeClient(async (command) => {
    for await (const _chunk of command.input.Body as AsyncIterable<Buffer>) {
      // Drain stream.
    }
    return { $metadata: {}, ChecksumSHA256: mp4Sha256Base64 };
  });

  const adapter = new S3OutputStorageAdapter(validConfig, { client: fake.client });
  const intent = makeRenditionIntent();
  await adapter.publishOutput(filePath, intent);
  assert.equal(fake.calls[0]!.command.input.ContentType, "video/mp4");
  assert.equal(fake.calls[0]!.command.input.IfNoneMatch, "*");
  assert.equal(fake.calls[0]!.command.input.ChecksumSHA256, mp4Sha256Base64);
});

it("rejects mismatched, missing, composite, and non-canonical response checksums", async (t) => {
  const { filePath } = await createStagedFile(t, mp4Bytes);
  const cases: Array<[PutObjectCommandOutput, RegExp]> = [
    [
      { $metadata: {}, ChecksumSHA256: otherSha256Base64 },
      /checksum verification failed/,
    ],
    [{ $metadata: {} }, /checksum verification failed/],
    [
      {
        $metadata: {},
        ChecksumSHA256: mp4Sha256Base64,
        ChecksumType: ChecksumType.COMPOSITE,
      },
      /unsupported checksum type/,
    ],
    [
      {
        $metadata: {},
        ChecksumSHA256: nonCanonicalSha256Base64(mp4Sha256Base64),
      },
      /checksum verification failed/,
    ],
  ];

  for (const [response, expected] of cases) {
    const fake = createFakeClient(async () => response);
    const adapter = new S3OutputStorageAdapter(validConfig, {
      client: fake.client,
    });
    await assert.rejects(
      adapter.publishOutput(filePath, makeRenditionIntent()),
      expected,
    );
    assert.equal(fake.calls.length, 1);
  }
});

it("sanitizes precondition and ambiguous transport errors without retrying", async (t) => {
  const { filePath, storage } = await createStagedFile(t, mp4Bytes);
  for (const error of [
    makeHttpError("PreconditionFailed", 412),
    makeHttpError("ServiceUnavailable", 503),
  ]) {
    const fake = createFakeClient(async () => {
      throw error;
    });
    const adapter = new S3OutputStorageAdapter(validConfig, {
      client: fake.client,
    });
    await assert.rejects(
      adapter.publishOutput(filePath, makeRenditionIntent()),
      (err: Error) => {
        assert.match(err.message, /S3 PutObject failed \(HTTP/);
        assert.doesNotMatch(err.message, /raw secret error detail/);
        return true;
      },
    );
    assert.equal(fake.calls.length, 1);
  }
  assert.equal(await storage.unlinkFile(filePath), true);
});

it("enforces upload timeout and caller abort signal", async (t) => {
  const { filePath, storage } = await createStagedFile(t, mp4Bytes);
  const fakeTimeout = createFakeClient(
    () => new Promise<PutObjectCommandOutput>(() => {}),
  );
  const adapterTimeout = new S3OutputStorageAdapter(
    { ...validConfig, uploadTimeoutMs: 40 },
    { client: fakeTimeout.client },
  );
  await assert.rejects(
    adapterTimeout.publishOutput(filePath, makeRenditionIntent()),
    /timed out/,
  );

  const preAborted = new AbortController();
  preAborted.abort();
  const fakeAbort = createFakeClient(async () => ({
    $metadata: {},
    ChecksumSHA256: mp4Sha256Base64,
  }));
  const adapterAbort = new S3OutputStorageAdapter(validConfig, {
    client: fakeAbort.client,
  });
  await assert.rejects(
    adapterAbort.publishOutput(filePath, makeRenditionIntent(), {
      signal: preAborted.signal,
    }),
    /aborted/,
  );
  assert.equal(fakeAbort.calls.length, 0);
  assert.equal(await storage.unlinkFile(filePath), true);
});
