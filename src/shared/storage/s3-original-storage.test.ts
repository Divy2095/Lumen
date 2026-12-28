import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readdir, rm, symlink, writeFile } from "node:fs/promises";
import http from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { it } from "node:test";
import {
  ChecksumAlgorithm,
  ChecksumMode,
  ChecksumType,
  HeadObjectCommand,
  PutObjectCommand,
  S3Client,
  type HeadObjectCommandOutput,
  type PutObjectCommandOutput,
} from "@aws-sdk/client-s3";
import { LocalStorageService } from "./local-storage.service.js";
import {
  expectedClaimStorageKey,
  isValidClaimedUploadIntent,
  type ClaimedUploadIntent,
  type OriginalUploadPublisher,
} from "./original-upload.js";
import {
  S3OriginalStorageAdapter,
  sha256HexToBase64,
  validateS3OriginalStorageConfig,
  type S3CommandClient,
} from "./s3-original-storage.js";

const projectId = "01900000-0000-7000-8000-000000000002";
const assetId = "01900000-0000-7000-8000-000000000001";
const claimId = "01900000-0000-7000-8000-000000000003";
const payload = Buffer.from("000000106674797069736f6d00000000", "hex");
const payloadSha256Hex = createHash("sha256").update(payload).digest("hex");
const payloadSha256Base64 = sha256HexToBase64(payloadSha256Hex);
const otherSha256Hex = createHash("sha256")
  .update(Buffer.from("different-payload"))
  .digest("hex");
const otherSha256Base64 = sha256HexToBase64(otherSha256Hex);
const payloadMd5Hex = createHash("md5").update(payload).digest("hex");

const validConfig = {
  bucket: "lumen-originals-private",
  region: "us-east-1",
  expectedBucketOwner: "123456789012",
  requestTimeoutMs: 500,
  uploadTimeoutMs: 500,
};

const validIntent: ClaimedUploadIntent = {
  projectId,
  assetId,
  claimId,
  storageKey: expectedClaimStorageKey(projectId, assetId, claimId),
  fileSizeBytes: payload.length,
  expectedSha256: payloadSha256Hex,
};

function createFakeClient(
  handler: (
    command: PutObjectCommand | HeadObjectCommand,
    options?: { abortSignal?: AbortSignal },
  ) => Promise<PutObjectCommandOutput | HeadObjectCommandOutput>,
) {
  const calls: Array<{
    command: PutObjectCommand | HeadObjectCommand;
    abortSignal: AbortSignal | undefined;
  }> = [];
  let destroyed = false;

  const client: S3CommandClient = {
    send: ((
      command: PutObjectCommand | HeadObjectCommand,
      options?: { abortSignal?: AbortSignal },
    ) => {
      calls.push({ command, abortSignal: options?.abortSignal });
      return handler(command, options);
    }) as S3CommandClient["send"],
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
  const err = new Error(`raw internal secret detail: ${name}`) as Error &
    Record<string, unknown>;
  err.name = name;
  if (httpStatusCode !== undefined) err.$metadata = { httpStatusCode };
  if (extra) Object.assign(err, extra);
  return err;
}

async function createStagedFile(t: { after(fn: () => Promise<void>): void }, content = payload) {
  const directory = await mkdtemp(join(tmpdir(), "lumen-s3-staged-"));
  const storage = new LocalStorageService(directory);
  await storage.init();
  const { writeStream, tempFilePath } = storage.createTempWriteStream(`${assetId}.${claimId}.upload.tmp`);
  await new Promise<void>((resolve, reject) => {
    writeStream.once("error", reject);
    writeStream.end(content, (err?: Error | null) => (err ? reject(err) : resolve()));
  });
  t.after(async () => {
    await rm(directory, { recursive: true, force: true });
  });
  return { directory, storage, tempFilePath };
}

function nonCanonicalSha256Base64(): string {
  const alphabet =
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  const lastIndex = alphabet.indexOf(payloadSha256Base64[42]!);
  assert.ok(lastIndex >= 0);
  const candidate =
    payloadSha256Base64.slice(0, 42) + alphabet[lastIndex ^ 1] + "=";
  assert.deepEqual(
    Buffer.from(candidate, "base64"),
    Buffer.from(payloadSha256Base64, "base64"),
  );
  return candidate;
}

it("validates general-purpose bucket, region, expectedBucketOwner, and timeouts", () => {
  const input = { ...validConfig };
  const validated = validateS3OriginalStorageConfig(input);
  input.bucket = "mutated-bucket";
  assert.equal(validated.bucket, "lumen-originals-private");
  assert.equal(validated.requestTimeoutMs, 500);
  assert.equal(validated.uploadTimeoutMs, 500);

  const defaults = validateS3OriginalStorageConfig({
    bucket: "lumen.media-1",
    region: "ap-south-1",
    expectedBucketOwner: "000000000001",
  });
  assert.equal(defaults.requestTimeoutMs, 30_000);
  assert.equal(defaults.uploadTimeoutMs, 120_000);

  const requestOnly = validateS3OriginalStorageConfig({
    bucket: "lumen-media",
    region: "us-gov-west-1",
    expectedBucketOwner: "123456789012",
    requestTimeoutMs: 250,
  });
  assert.equal(requestOnly.uploadTimeoutMs, 250);

  for (const bucket of [
    "", "ab", "a".repeat(64), "Uppercase-Bucket", "bucket--name..dots",
    "192.168.1.1", "my-dir--x-s3", "my-ol--ol-s3", "my-table--table-s3",
    "my-alias-s3alias", "xn--bucket", "arn:aws:s3:::lumen-bucket",
    "lumen-bucket ", "-leading-hyphen", "trailing-hyphen-", "under_score",
  ]) {
    assert.throws(() => validateS3OriginalStorageConfig({ ...validConfig, bucket }), /bucket/);
  }

  for (const region of ["", "US-EAST-1", "us-east", "global", "us-east-1 ", "../us-east-1"]) {
    assert.throws(() => validateS3OriginalStorageConfig({ ...validConfig, region }), /region/);
  }

  for (const expectedBucketOwner of ["", "12345678901", "1234567890123", "12345678901a", " 123456789012"]) {
    assert.throws(() => validateS3OriginalStorageConfig({ ...validConfig, expectedBucketOwner }), /expectedBucketOwner/);
  }

  for (const timeout of [0, -1, 1.5, Number.NaN, Number.POSITIVE_INFINITY, 15 * 60 * 1000 + 1]) {
    assert.throws(() => validateS3OriginalStorageConfig({ ...validConfig, requestTimeoutMs: timeout }), /requestTimeoutMs/);
    assert.throws(() => validateS3OriginalStorageConfig({ ...validConfig, uploadTimeoutMs: timeout }), /uploadTimeoutMs/);
  }
});

it("reuses shared claim intent validation without accepting malformed runtime values", () => {
  assert.equal(isValidClaimedUploadIntent(validIntent), true);
  const invalidIntents: ClaimedUploadIntent[] = [
    { ...validIntent, projectId: "01900000-0000-7000-8000-0000000000AB" },
    { ...validIntent, assetId: "not-a-uuid" },
    { ...validIntent, claimId: "" },
    { ...validIntent, storageKey: `media/${projectId}/${assetId}/original.mp4` },
    { ...validIntent, storageKey: `media/${projectId}/${assetId}/uploads/${assetId}/original.mp4` },
    { ...validIntent, storageKey: `/${validIntent.storageKey}` },
    { ...validIntent, fileSizeBytes: 0 },
    { ...validIntent, fileSizeBytes: 1.5 },
    { ...validIntent, expectedSha256: payloadSha256Hex.toUpperCase() },
    { ...validIntent, expectedSha256: payloadSha256Base64 },
  ];
  for (const intent of invalidIntents) {
    assert.equal(isValidClaimedUploadIntent(intent), false);
  }
  assert.equal(isValidClaimedUploadIntent(null as unknown as ClaimedUploadIntent), false);
});

it("publishOriginal satisfies OriginalUploadPublisher with a local staged file and closes fd before unlink", async (t) => {
  const { storage, tempFilePath } = await createStagedFile(t);
  let capturedBody: Buffer | undefined;
  const fake = createFakeClient(async (command) => {
    assert.ok(command instanceof PutObjectCommand);
    assert.equal(command.input.Bucket, validConfig.bucket);
    assert.equal(command.input.Key, validIntent.storageKey);
    assert.equal(command.input.ContentLength, payload.length);
    assert.equal(command.input.ContentType, "video/mp4");
    assert.equal(command.input.IfNoneMatch, "*");
    assert.equal(command.input.ExpectedBucketOwner, validConfig.expectedBucketOwner);
    assert.equal(command.input.ChecksumAlgorithm, ChecksumAlgorithm.SHA256);
    assert.equal(command.input.ChecksumSHA256, payloadSha256Base64);
    assert.equal("ACL" in command.input, false);

    const chunks: Buffer[] = [];
    for await (const chunk of command.input.Body as AsyncIterable<Buffer>) {
      chunks.push(Buffer.from(chunk));
    }
    capturedBody = Buffer.concat(chunks);
    return {
      ChecksumSHA256: payloadSha256Base64,
      ChecksumType: ChecksumType.FULL_OBJECT,
      $metadata: { httpStatusCode: 200 },
    };
  });

  const adapter = new S3OriginalStorageAdapter(validConfig, { client: fake.client });
  const publisher: OriginalUploadPublisher = adapter;
  assert.equal(publisher.removeUncommittedOriginal, undefined);

  const published = await publisher.publishOriginal(tempFilePath, validIntent);
  assert.deepEqual(published, { tempFileConsumed: false });
  assert.deepEqual(capturedBody, payload);
  assert.equal(fake.calls.length, 1);
  assert.ok(fake.calls[0]?.abortSignal instanceof AbortSignal);

  // Stream/handle must be closed so caller can immediately unlink its scratch file.
  assert.equal(await storage.unlinkFile(tempFilePath), true);
  assert.deepEqual(await readdir(storage.getTempDir()), []);

  // Injected clients are not destroyed by close().
  adapter.close();
  assert.equal(fake.isDestroyed(), false);
});

it("publishOriginal rejects invalid intent, symlink, wrong size, and pre-abort without sending", async (t) => {
  const { directory, storage, tempFilePath } = await createStagedFile(t);
  const linkPath = join(directory, "link.mp4");
  await symlink(tempFilePath, linkPath);

  const fake = createFakeClient(async () => {
    throw new Error("must not be called");
  });
  const adapter = new S3OriginalStorageAdapter(validConfig, { client: fake.client });

  await assert.rejects(
    adapter.publishOriginal(tempFilePath, { ...validIntent, storageKey: "media/wrong/key.mp4" }),
    /Invalid claimed upload intent/,
  );
  await assert.rejects(
    adapter.publishOriginal(linkPath, validIntent),
    /regular non-symlink file/,
  );
  await assert.rejects(
    adapter.publishOriginal(tempFilePath, { ...validIntent, fileSizeBytes: payload.length + 1 }),
    /expected size/,
  );

  const aborted = new AbortController();
  aborted.abort();
  await assert.rejects(
    adapter.publishOriginal(tempFilePath, validIntent, { signal: aborted.signal }),
    /aborted/,
  );

  assert.equal(fake.calls.length, 0);
  assert.equal(await storage.unlinkFile(tempFilePath), true);
});

it("publishOriginal fails closed on bad checksum responses and SDK errors without retrying or leaking", async (t) => {
  const { storage, tempFilePath } = await createStagedFile(t);
  const badResponses: Array<{ output: PutObjectCommandOutput; pattern: RegExp }> = [
    { output: { ETag: `"${payloadMd5Hex}"`, $metadata: { httpStatusCode: 200 } }, pattern: /checksum verification failed/ },
    { output: { ChecksumSHA256: otherSha256Base64, ChecksumType: ChecksumType.FULL_OBJECT, $metadata: { httpStatusCode: 200 } }, pattern: /checksum verification failed/ },
    { output: { ChecksumSHA256: nonCanonicalSha256Base64(), $metadata: { httpStatusCode: 200 } }, pattern: /checksum verification failed/ },
    { output: { ChecksumSHA256: payloadSha256Base64, ChecksumType: ChecksumType.COMPOSITE, $metadata: { httpStatusCode: 200 } }, pattern: /unsupported checksum type/ },
  ];

  for (const { output, pattern } of badResponses) {
    const fake = createFakeClient(async () => output);
    const adapter = new S3OriginalStorageAdapter(validConfig, { client: fake.client });
    await assert.rejects(adapter.publishOriginal(tempFilePath, validIntent), pattern);
    assert.equal(fake.calls.length, 1);
  }

  const errorCases = [
    { err: makeHttpError("PreconditionFailed", 412), pattern: /HTTP 412, PreconditionFailed/ },
    { err: makeHttpError("AccessDenied", 403), pattern: /HTTP 403, AccessDenied/ },
    { err: makeHttpError("InternalError", 500), pattern: /HTTP 500, InternalError/ },
    { err: new Error("sensitive-token-abc"), pattern: /^S3 PutObject failed$/ },
  ];
  for (const { err, pattern } of errorCases) {
    const fake = createFakeClient(async () => { throw err; });
    const adapter = new S3OriginalStorageAdapter(validConfig, { client: fake.client });
    await assert.rejects(adapter.publishOriginal(tempFilePath, validIntent), (thrown: unknown) => {
      assert.ok(thrown instanceof Error);
      assert.match(thrown.message, pattern);
      assert.equal(thrown.message.includes("raw internal secret"), false);
      assert.equal(thrown.message.includes("sensitive-token-abc"), false);
      return true;
    });
    assert.equal(fake.calls.length, 1);
  }

  // File descriptor must remain closed after errors so caller scratch unlink succeeds.
  assert.equal(await storage.unlinkFile(tempFilePath), true);
});

it("publishOriginal and verifyOriginal enforce caller abort and adapter timeout on hung transports", async (t) => {
  const { storage, tempFilePath } = await createStagedFile(t);

  const callerAbort = new AbortController();
  let sawAbort = false;
  const abortAdapter = new S3OriginalStorageAdapter(validConfig, {
    client: createFakeClient(async (_cmd, opts) => {
      opts?.abortSignal?.addEventListener("abort", () => { sawAbort = true; });
      return new Promise(() => {});
    }).client,
  });
  setTimeout(() => callerAbort.abort(), 15);
  await assert.rejects(
    abortAdapter.publishOriginal(tempFilePath, validIntent, { signal: callerAbort.signal }),
    /aborted/,
  );
  assert.equal(sawAbort, true);

  let sawTimeout = false;
  const timeoutAdapter = new S3OriginalStorageAdapter(
    { ...validConfig, requestTimeoutMs: 30, uploadTimeoutMs: 30 },
    {
      client: createFakeClient(async (_cmd, opts) => {
        opts?.abortSignal?.addEventListener("abort", () => { sawTimeout = true; });
        return new Promise(() => {});
      }).client,
    },
  );
  await assert.rejects(timeoutAdapter.publishOriginal(tempFilePath, validIntent), /timed out/);
  assert.equal(sawTimeout, true);
  assert.equal(await storage.unlinkFile(tempFilePath), true);

  assert.deepEqual(await timeoutAdapter.verifyOriginal(validIntent), {
    status: "unavailable",
    reason: "io_error",
  });
});

it("verifyOriginal maps HeadObject directly to ObjectVerificationResult and fails closed", async () => {
  const matchFake = createFakeClient(async (command) => {
    assert.ok(command instanceof HeadObjectCommand);
    assert.equal(command.input.Bucket, validConfig.bucket);
    assert.equal(command.input.Key, validIntent.storageKey);
    assert.equal(command.input.ExpectedBucketOwner, validConfig.expectedBucketOwner);
    assert.equal(command.input.ChecksumMode, ChecksumMode.ENABLED);
    return {
      ContentLength: payload.length,
      ChecksumSHA256: payloadSha256Base64,
      ChecksumType: ChecksumType.FULL_OBJECT,
      ETag: `"wrong-etag-must-be-ignored"`,
      $metadata: { httpStatusCode: 200 },
    };
  });
  assert.deepEqual(
    await new S3OriginalStorageAdapter(validConfig, { client: matchFake.client }).verifyOriginal(validIntent),
    { status: "matched", sizeBytes: payload.length, sha256: payloadSha256Hex },
  );

  // Invalid intent does not call SDK.
  const neverCalled = createFakeClient(async () => { throw new Error("must not be called"); });
  assert.deepEqual(
    await new S3OriginalStorageAdapter(validConfig, { client: neverCalled.client }).verifyOriginal({
      ...validIntent,
      storageKey: `media/${projectId}/${assetId}/original.mp4`,
    }),
    { status: "unavailable", reason: "security_violation" },
  );
  assert.equal(neverCalled.calls.length, 0);

  // Missing outcomes: 404, NotFound, NoSuchKey, DeleteMarker.
  for (const err of [makeHttpError("NotFound", 404), makeHttpError("NoSuchKey", 404), makeHttpError("Error", 404)]) {
    assert.deepEqual(
      await new S3OriginalStorageAdapter(validConfig, {
        client: createFakeClient(async () => { throw err; }).client,
      }).verifyOriginal(validIntent),
      { status: "missing" },
    );
  }
  assert.deepEqual(
    await new S3OriginalStorageAdapter(validConfig, {
      client: createFakeClient(async () => ({ DeleteMarker: true, $metadata: { httpStatusCode: 200 } })).client,
    }).verifyOriginal(validIntent),
    { status: "missing" },
  );

  // Unavailable outcomes: NoSuchBucket (even 404), 403, auth, timeout, network, 5xx, unknown.
  for (const err of [
    makeHttpError("NoSuchBucket", 404),
    makeHttpError("Forbidden", 403),
    makeHttpError("CredentialsProviderError"),
    makeHttpError("RequestTimeout", 408),
    makeHttpError("Error", undefined, { code: "ETIMEDOUT" }),
    makeHttpError("InternalError", 500),
    new Error("opaque failure"),
  ]) {
    assert.deepEqual(
      await new S3OriginalStorageAdapter(validConfig, {
        client: createFakeClient(async () => { throw err; }).client,
      }).verifyOriginal(validIntent),
      { status: "unavailable", reason: "io_error" },
    );
  }

  // Absent or unsupported checksum -> checksum_unavailable; wrong size or digest -> mismatch.
  const outputs: Array<{ output: HeadObjectCommandOutput; expected: unknown }> = [
    {
      output: { ContentLength: payload.length, ETag: `"${payloadMd5Hex}"`, ChecksumCRC32: "AAAAAA==", $metadata: { httpStatusCode: 200 } },
      expected: { status: "unavailable", reason: "checksum_unavailable" },
    },
    {
      output: { ContentLength: payload.length, ChecksumSHA256: payloadSha256Base64, ChecksumType: ChecksumType.COMPOSITE, $metadata: { httpStatusCode: 200 } },
      expected: { status: "unavailable", reason: "checksum_unavailable" },
    },
    {
      output: { ContentLength: payload.length + 1, ChecksumSHA256: payloadSha256Base64, $metadata: { httpStatusCode: 200 } },
      expected: { status: "mismatch", reason: "size_mismatch" },
    },
    {
      output: { ContentLength: payload.length, ChecksumSHA256: otherSha256Base64, $metadata: { httpStatusCode: 200 } },
      expected: { status: "mismatch", reason: "checksum_mismatch" },
    },
    {
      output: { ContentLength: payload.length, ChecksumSHA256: nonCanonicalSha256Base64(), $metadata: { httpStatusCode: 200 } },
      expected: { status: "mismatch", reason: "checksum_mismatch" },
    },
  ];
  for (const { output, expected } of outputs) {
    assert.deepEqual(
      await new S3OriginalStorageAdapter(validConfig, {
        client: createFakeClient(async () => output).client,
      }).verifyOriginal(validIntent),
      expected,
    );
  }
});

it("constructs default AWS SDK client cleanly without contacting AWS and closes it safely", () => {
  const adapter = new S3OriginalStorageAdapter(validConfig);
  assert.deepEqual(adapter.config, validConfig);
  adapter.close();
});

it("verifies real AWS SDK v3 wire behavior with a local staged file and zero retries", async (t) => {
  const { storage, tempFilePath } = await createStagedFile(t);
  const seen: Array<{
    method: string | undefined;
    url: string | undefined;
    headers: http.IncomingHttpHeaders;
    body: Buffer;
  }> = [];
  let mode: "ok" | "put-500" | "head-404" | "head-403" | "head-etag-only" = "ok";

  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      seen.push({ method: req.method, url: req.url, headers: req.headers, body: Buffer.concat(chunks) });
      if (req.method === "PUT") {
        if (mode === "put-500") {
          res.writeHead(500, { "content-type": "application/xml" });
          res.end("<Error><Code>InternalError</Code><Message>boom</Message></Error>");
          return;
        }
        res.writeHead(200, {
          "x-amz-checksum-sha256": payloadSha256Base64,
          "x-amz-checksum-type": "FULL_OBJECT",
          etag: `"${payloadMd5Hex}"`,
        });
        res.end();
        return;
      }
      if (req.method === "HEAD") {
        if (mode === "head-404") return res.writeHead(404).end();
        if (mode === "head-403") return res.writeHead(403).end();
        if (mode === "head-etag-only") {
          return res.writeHead(200, { "content-length": String(payload.length), etag: `"${payloadMd5Hex}"` }).end();
        }
        return res.writeHead(200, {
          "content-length": String(payload.length),
          "x-amz-checksum-sha256": payloadSha256Base64,
          "x-amz-checksum-type": "FULL_OBJECT",
          etag: `"${payloadMd5Hex}"`,
        }).end();
      }
      res.writeHead(405).end();
    });
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address && typeof address === "object");

  const sdkClient = new S3Client({
    region: validConfig.region,
    endpoint: `http://127.0.0.1:${address.port}`,
    forcePathStyle: true,
    credentials: { accessKeyId: "test-access-key", secretAccessKey: "test-secret-key" },
    maxAttempts: 1,
    requestChecksumCalculation: "WHEN_REQUIRED",
    responseChecksumValidation: "WHEN_REQUIRED",
    followRegionRedirects: false,
  });

  t.after(async () => {
    sdkClient.destroy();
    await new Promise<void>((resolve, reject) =>
      server.close((err) => (err ? reject(err) : resolve())),
    );
  });

  const publisher: OriginalUploadPublisher = new S3OriginalStorageAdapter(validConfig, { client: sdkClient });

  const published = await publisher.publishOriginal(tempFilePath, validIntent);
  assert.deepEqual(published, { tempFileConsumed: false });
  assert.equal(seen.length, 1);
  assert.equal(seen[0]?.method, "PUT");
  assert.equal(seen[0]?.url, `/${validConfig.bucket}/${validIntent.storageKey}?x-id=PutObject`);
  assert.equal(seen[0]?.headers["if-none-match"], "*");
  assert.equal(seen[0]?.headers["content-length"], String(payload.length));
  assert.equal(seen[0]?.headers["content-type"], "video/mp4");
  assert.equal(seen[0]?.headers["x-amz-expected-bucket-owner"], validConfig.expectedBucketOwner);
  assert.equal(seen[0]?.headers["x-amz-sdk-checksum-algorithm"], "SHA256");
  assert.equal(seen[0]?.headers["x-amz-checksum-sha256"], payloadSha256Base64);
  assert.equal(seen[0]?.headers["x-amz-acl"], undefined);
  assert.equal(seen[0]?.headers["amz-sdk-request"], "attempt=1; max=1");
  assert.deepEqual(seen[0]?.body, payload);

  assert.deepEqual(await publisher.verifyOriginal(validIntent), {
    status: "matched",
    sizeBytes: payload.length,
    sha256: payloadSha256Hex,
  });
  assert.equal(seen.length, 2);
  assert.equal(seen[1]?.method, "HEAD");
  assert.equal(seen[1]?.headers["x-amz-checksum-mode"], "ENABLED");
  assert.equal(seen[1]?.headers["x-amz-expected-bucket-owner"], validConfig.expectedBucketOwner);
  assert.equal(seen[1]?.headers["amz-sdk-request"], "attempt=1; max=1");

  // PUT 500 does not retry and never issues DELETE.
  mode = "put-500";
  const countBefore500 = seen.length;
  await assert.rejects(publisher.publishOriginal(tempFilePath, validIntent), /HTTP 500, InternalError/);
  assert.equal(seen.length, countBefore500 + 1);
  assert.equal(seen.some((req) => req.method === "DELETE"), false);

  // Caller unlinks staged file cleanly after both success and failure.
  assert.equal(await storage.unlinkFile(tempFilePath), true);
  assert.deepEqual(await readdir(storage.getTempDir()), []);

  // HEAD 404 -> missing, 403 -> unavailable(io_error), ETag-only -> unavailable(checksum_unavailable).
  mode = "head-404";
  assert.deepEqual(await publisher.verifyOriginal(validIntent), { status: "missing" });
  mode = "head-403";
  assert.deepEqual(await publisher.verifyOriginal(validIntent), { status: "unavailable", reason: "io_error" });
  mode = "head-etag-only";
  assert.deepEqual(await publisher.verifyOriginal(validIntent), { status: "unavailable", reason: "checksum_unavailable" });
});
