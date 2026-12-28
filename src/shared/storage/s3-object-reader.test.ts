import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import http from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable } from "node:stream";
import { it } from "node:test";
import {
  GetObjectCommand,
  HeadObjectCommand,
  S3Client,
  type GetObjectCommandOutput,
  type HeadObjectCommandOutput,
} from "@aws-sdk/client-s3";
import fp from "fastify-plugin";
import type { Pool } from "pg";
import { buildApp } from "../../app.js";
import { browserMediaRoutes } from "../../modules/browser/browser-media.route.js";
import {
  browserOrigin,
  browserToken,
  testClerkService,
} from "../../modules/browser/browser-test-fixtures.js";
import { mediaRoutes } from "../../modules/media/media.route.js";
import { authenticatePlugin } from "../../plugins/authenticate.js";
import { hashSha256 } from "../crypto.js";
import {
  isValidMediaObjectKey,
  S3ObjectReader,
  type S3ObjectReadCommandClient,
} from "./s3-object-reader.js";

const validConfig = {
  bucket: "lumen-delivery-private",
  region: "us-east-1",
  expectedBucketOwner: "123456789012",
  requestTimeoutMs: 500,
};

const projectId = randomUUID();
const assetId = randomUUID();
const renditionKey = `media/${projectId}/${assetId}/renditions/rendition_360p_${randomUUID()}.mp4`;
const thumbnailKey = `media/${projectId}/${assetId}/thumbnails/thumbnail_default_${randomUUID()}.jpg`;
const mp4Bytes = Buffer.from("0123456789abcdefghijklmnopqrstuvwxyz");
const jpegBytes = Buffer.from([0xff, 0xd8, 0xff, 0xe0, 0x00, 0x02, 0xff, 0xd9]);
const strongETag = '"etag-rendition-v1"';
const thumbETag = '"etag-thumb-v1"';

function makeHttpError(
  name: string,
  httpStatusCode?: number,
  extra?: Record<string, unknown>,
) {
  const err = new Error(`secret-internal-detail-${name}`) as Error &
    Record<string, unknown>;
  err.name = name;
  if (httpStatusCode !== undefined) err.$metadata = { httpStatusCode };
  if (extra) Object.assign(err, extra);
  return err;
}

function createFakeClient(
  handler: (
    command: HeadObjectCommand | GetObjectCommand,
    options?: { abortSignal?: AbortSignal },
  ) => Promise<HeadObjectCommandOutput | GetObjectCommandOutput>,
) {
  const calls: Array<{
    command: HeadObjectCommand | GetObjectCommand;
    abortSignal: AbortSignal | undefined;
  }> = [];
  let destroyed = false;

  const client: S3ObjectReadCommandClient = {
    send: ((
      command: HeadObjectCommand | GetObjectCommand,
      options?: { abortSignal?: AbortSignal },
    ) => {
      calls.push({ command, abortSignal: options?.abortSignal });
      return handler(command, options);
    }) as S3ObjectReadCommandClient["send"],
    destroy() {
      destroyed = true;
    },
  };

  return { client, calls, isDestroyed: () => destroyed };
}

function createTrackedBody(bytes: Buffer) {
  const body = Readable.from([bytes]);
  let destroyed = false;
  const origDestroy = body.destroy.bind(body);
  body.destroy = (err?: Error) => {
    destroyed = true;
    return origDestroy(err);
  };
  return { body, isDestroyed: () => destroyed };
}

async function createRouteApp(objectReader: S3ObjectReader) {
  const storageDir = await mkdtemp(join(tmpdir(), "lumen-s3-read-app-"));
  const previous = {
    storage: process.env.STORAGE_BASE_DIR,
    cors: process.env.CORS_ALLOWED_ORIGINS,
  };
  process.env.STORAGE_BASE_DIR = storageDir;
  process.env.CORS_ALLOWED_ORIGINS = browserOrigin;

  const db = {
    query: async (sql: string, values: unknown[] = []) => {
      if (sql.includes("account_identities")) {
        return { rows: [{ account_id: "linked-account" }] };
      }
      if (sql.includes("FROM projects")) {
        return { rows: [{ id: projectId, name: "Pilot" }] };
      }
      if (sql.includes("FROM api_keys")) {
        return {
          rows:
            values[0] === hashSha256("owner-key")
              ? [
                  {
                    project_id: projectId,
                    account_id: "linked-account",
                    project_name: "Pilot",
                    project_status: "active",
                    api_key_id: randomUUID(),
                  },
                ]
              : [],
        };
      }
      if (sql.includes("UPDATE api_keys")) return { rowCount: 1, rows: [] };
      if (sql.includes("SELECT id FROM media_assets")) {
        return {
          rows:
            values[0] === assetId && values[1] === projectId
              ? [{ id: assetId }]
              : [],
        };
      }
      if (sql.includes("LEFT JOIN media_outputs")) {
        return {
          rows: [
            {
              job_status: "completed",
              storage_key: renditionKey,
              mime_type: "video/mp4",
              file_size_bytes: String(mp4Bytes.length),
              width: 480,
              height: 360,
              version: 1,
            },
          ],
        };
      }
      if (sql.includes("JOIN media_assets ma")) {
        return {
          rows:
            values[0] === assetId && values[1] === projectId
              ? [
                  {
                    storage_key: thumbnailKey,
                    mime_type: "image/jpeg",
                    file_size_bytes: String(jpegBytes.length),
                  },
                ]
              : [],
        };
      }
      throw new Error(`Unexpected SQL: ${sql}`);
    },
  } as unknown as Pool;

  const app = buildApp({
    skipDatabase: true,
    clerkService: testClerkService(),
    logger: false,
  });
  app.register(
    fp(
      async (instance) => {
        instance.decorate("db", db);
      },
      { name: "database" },
    ),
  );
  app.register(authenticatePlugin);
  app.register(mediaRoutes, { objectReader });
  app.register(browserMediaRoutes, { objectReader });
  await app.ready();

  return {
    app,
    async close() {
      await app.close();
      if (previous.storage === undefined) delete process.env.STORAGE_BASE_DIR;
      else process.env.STORAGE_BASE_DIR = previous.storage;
      if (previous.cors === undefined) delete process.env.CORS_ALLOWED_ORIGINS;
      else process.env.CORS_ALLOWED_ORIGINS = previous.cors;
      await rm(storageDir, { recursive: true, force: true });
    },
  };
}

it("reuses S3 config validation, constructs default client safely, and rejects invalid keys without SDK calls", async () => {
  assert.throws(
    () => new S3ObjectReader({ ...validConfig, bucket: "Invalid_Bucket" }),
    /bucket/,
  );
  assert.throws(
    () => new S3ObjectReader({ ...validConfig, requestTimeoutMs: 0 }),
    /requestTimeoutMs/,
  );
  const defaultReader = new S3ObjectReader({
    bucket: validConfig.bucket,
    region: validConfig.region,
    expectedBucketOwner: validConfig.expectedBucketOwner,
  });
  assert.equal(defaultReader.config.requestTimeoutMs, 30_000);
  assert.equal(defaultReader.config.uploadTimeoutMs, 30_000);
  defaultReader.close();

  const fake = createFakeClient(async () => {
    throw new Error("must not be called");
  });
  const reader = new S3ObjectReader(validConfig, { client: fake.client });
  for (const badKey of [
    "",
    "rendition.mp4",
    ".tmp/file.mp4",
    "/media/a.mp4",
    "media/a.mp4/",
    "media//a.mp4",
    "media/../secret.mp4",
    "media/./a.mp4",
    "media/a\\b.mp4",
    "media/a?versionId=1",
    "media/a#frag",
    "https://bucket.s3.amazonaws.com/media/a.mp4",
  ]) {
    assert.equal(isValidMediaObjectKey(badKey), false, badKey);
    assert.deepEqual(
      await reader.openObject({
        storageKey: badKey,
        expectedMimeType: "video/mp4",
        expectedSizeBytes: mp4Bytes.length,
      }),
      { status: "unavailable", reason: "security_violation" },
    );
  }
  assert.equal(fake.calls.length, 0);
  reader.close();
  assert.equal(fake.isDestroyed(), false);
});

it("maps HeadObject errors and inconsistent metadata fail-closed", async () => {
  for (const err of [
    makeHttpError("NotFound", 404),
    makeHttpError("NoSuchKey", 404),
    makeHttpError("Error", 404),
  ]) {
    const reader = new S3ObjectReader(validConfig, {
      client: createFakeClient(async () => {
        throw err;
      }).client,
    });
    assert.deepEqual(
      await reader.openObject({
        storageKey: renditionKey,
        expectedMimeType: "video/mp4",
        expectedSizeBytes: mp4Bytes.length,
      }),
      { status: "missing" },
    );
  }

  for (const err of [
    makeHttpError("Forbidden", 403),
    makeHttpError("AccessDenied", 403),
    makeHttpError("NoSuchBucket", 404),
    makeHttpError("InternalError", 500),
  ]) {
    const reader = new S3ObjectReader(validConfig, {
      client: createFakeClient(async () => {
        throw err;
      }).client,
    });
    assert.deepEqual(
      await reader.openObject({
        storageKey: renditionKey,
        expectedMimeType: "video/mp4",
        expectedSizeBytes: mp4Bytes.length,
      }),
      { status: "unavailable", reason: "io_error" },
    );
  }

  const headCases: Array<{
    output: HeadObjectCommandOutput;
    expected: unknown;
  }> = [
    {
      output: { DeleteMarker: true, $metadata: { httpStatusCode: 200 } },
      expected: { status: "missing" },
    },
    {
      output: {
        ContentLength: mp4Bytes.length + 1,
        ContentType: "video/mp4",
        ETag: strongETag,
        $metadata: { httpStatusCode: 200 },
      },
      expected: { status: "mismatch", reason: "size_mismatch" },
    },
    {
      output: {
        ContentLength: mp4Bytes.length,
        ContentType: "application/octet-stream",
        ETag: strongETag,
        $metadata: { httpStatusCode: 200 },
      },
      expected: { status: "mismatch", reason: "content_type_mismatch" },
    },
    {
      output: {
        ContentLength: mp4Bytes.length,
        ETag: strongETag,
        $metadata: { httpStatusCode: 200 },
      },
      expected: { status: "mismatch", reason: "content_type_mismatch" },
    },
    {
      output: {
        ContentLength: mp4Bytes.length,
        ContentType: "video/mp4",
        ETag: `W/${strongETag}`,
        $metadata: { httpStatusCode: 200 },
      },
      expected: { status: "unavailable", reason: "validator_unavailable" },
    },
    {
      output: {
        ContentLength: mp4Bytes.length,
        ContentType: "video/mp4",
        $metadata: { httpStatusCode: 200 },
      },
      expected: { status: "unavailable", reason: "validator_unavailable" },
    },
    {
      output: {
        ContentLength: mp4Bytes.length,
        ContentType: "video/mp4",
        ETag: strongETag,
        ContentEncoding: "gzip",
        $metadata: { httpStatusCode: 200 },
      },
      expected: { status: "unavailable", reason: "invalid_metadata" },
    },
    {
      output: {
        ContentLength: mp4Bytes.length,
        ContentType: "video/mp4",
        ETag: strongETag,
        VersionId: "bad version\r\n",
        $metadata: { httpStatusCode: 200 },
      },
      expected: { status: "unavailable", reason: "invalid_metadata" },
    },
  ];

  for (const { output, expected } of headCases) {
    const reader = new S3ObjectReader(validConfig, {
      client: createFakeClient(async () => output).client,
    });
    assert.deepEqual(
      await reader.openObject({
        storageKey: renditionKey,
        expectedMimeType: "video/mp4",
        expectedSizeBytes: mp4Bytes.length,
      }),
      expected,
    );
  }
});

it("destroys upstream body and aborts signal on conditional/range/metadata mismatch and late timeout resolution", async () => {
  const mismatchOutputs: Array<{
    output: GetObjectCommandOutput;
    expected: unknown;
  }> = [
    {
      output: {
        ContentLength: 10,
        ContentRange: `bytes 5-14/${mp4Bytes.length}`,
        ContentType: "video/mp4",
        ETag: strongETag,
        $metadata: { httpStatusCode: 200 },
      },
      expected: { status: "mismatch", reason: "upstream_mismatch" },
    },
    {
      output: {
        ContentLength: 10,
        ContentRange: `bytes 4-13/${mp4Bytes.length}`,
        ContentType: "video/mp4",
        ETag: strongETag,
        $metadata: { httpStatusCode: 206 },
      },
      expected: { status: "mismatch", reason: "upstream_mismatch" },
    },
    {
      output: {
        ContentLength: 9,
        ContentRange: `bytes 5-14/${mp4Bytes.length}`,
        ContentType: "video/mp4",
        ETag: strongETag,
        $metadata: { httpStatusCode: 206 },
      },
      expected: { status: "mismatch", reason: "size_mismatch" },
    },
    {
      output: {
        ContentLength: 10,
        ContentRange: `bytes 5-14/${mp4Bytes.length}`,
        ContentType: "video/mp4",
        ETag: '"different-etag"',
        $metadata: { httpStatusCode: 206 },
      },
      expected: { status: "mismatch", reason: "precondition_failed" },
    },
    {
      output: {
        ContentLength: 10,
        ContentRange: `bytes 5-14/${mp4Bytes.length}`,
        ContentType: "video/mp4",
        ETag: strongETag,
        VersionId: "v2",
        $metadata: { httpStatusCode: 206 },
      },
      expected: { status: "mismatch", reason: "precondition_failed" },
    },
    {
      output: {
        ContentLength: 10,
        ContentRange: `bytes 5-14/${mp4Bytes.length}`,
        ContentType: "text/html",
        ETag: strongETag,
        $metadata: { httpStatusCode: 206 },
      },
      expected: { status: "mismatch", reason: "content_type_mismatch" },
    },
  ];

  for (const { output, expected } of mismatchOutputs) {
    const tracked = createTrackedBody(mp4Bytes.subarray(5, 15));
    let getSignal: AbortSignal | undefined;
    const reader = new S3ObjectReader(validConfig, {
      client: createFakeClient(async (cmd, opts) => {
        if (cmd instanceof HeadObjectCommand) {
          return {
            ContentLength: mp4Bytes.length,
            ContentType: "video/mp4",
            ETag: strongETag,
            VersionId: "v1",
            $metadata: { httpStatusCode: 200 },
          };
        }
        getSignal = opts?.abortSignal;
        return { ...output, Body: tracked.body as GetObjectCommandOutput["Body"] };
      }).client,
    });

    const opened = await reader.openObject({
      storageKey: renditionKey,
      expectedMimeType: "video/mp4",
      expectedSizeBytes: mp4Bytes.length,
    });
    assert.equal(opened.status, "ok");
    const result = await opened.object.openStream({
      mode: "partial",
      start: 5,
      end: 14,
    });
    assert.deepEqual(result, expected);
    assert.equal(tracked.isDestroyed(), true);
    assert.equal(getSignal?.aborted, true);
    await opened.object.close();
  }

  // Slow GET resolving after timeout must still destroy its late body stream.
  const lateBody = createTrackedBody(mp4Bytes);
  let resolveLate!: (value: GetObjectCommandOutput) => void;
  const timeoutReader = new S3ObjectReader(
    { ...validConfig, requestTimeoutMs: 25 },
    {
      client: createFakeClient(async (cmd) => {
        if (cmd instanceof HeadObjectCommand) {
          return {
            ContentLength: mp4Bytes.length,
            ContentType: "video/mp4",
            ETag: strongETag,
            $metadata: { httpStatusCode: 200 },
          };
        }
        return new Promise<GetObjectCommandOutput>((resolve) => {
          resolveLate = resolve;
        });
      }).client,
    },
  );
  const opened = await timeoutReader.openObject({
    storageKey: renditionKey,
    expectedMimeType: "video/mp4",
    expectedSizeBytes: mp4Bytes.length,
  });
  assert.equal(opened.status, "ok");
  assert.deepEqual(await opened.object.openStream({ mode: "full" }), {
    status: "unavailable",
    reason: "io_error",
  });
  resolveLate({
    ContentLength: mp4Bytes.length,
    ContentType: "video/mp4",
    ETag: strongETag,
    Body: lateBody.body as NonNullable<GetObjectCommandOutput["Body"]>,
    $metadata: { httpStatusCode: 200 },
  });
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(lateBody.isDestroyed(), true);
});

it("proves AWS SDK v3 wire behavior for nonzero range, full read, HEAD/416, conditional mismatch, thumbnails, and disconnect", { timeout: 10000 }, async (t) => {
  type WireReq = {
    method: string | undefined;
    url: string | undefined;
    headers: http.IncomingHttpHeaders;
  };
  const seen: WireReq[] = [];
  let mode:
    | "ok"
    | "get-412"
    | "get-ignore-range"
    | "head-403"
    | "slow-stream" = "ok";
  let upstreamClosed: (() => void) | undefined;
  let sawUpstreamAbort = false;

  const server = http.createServer((req, res) => {
    seen.push({ method: req.method, url: req.url, headers: req.headers });
    const parsed = new URL(req.url ?? "/", "http://127.0.0.1");
    const isThumb = parsed.pathname.endsWith(".jpg");
    const bytes = isThumb ? jpegBytes : mp4Bytes;
    const contentType = isThumb ? "image/jpeg" : "video/mp4";
    const etag = isThumb ? thumbETag : strongETag;
    const versionId = isThumb ? "tv1" : "rv1";

    if (req.method === "HEAD") {
      if (mode === "head-403") {
        res.writeHead(403).end();
        return;
      }
      res
        .writeHead(200, {
          "content-length": String(bytes.length),
          "content-type": contentType,
          etag,
          "x-amz-version-id": versionId,
        })
        .end();
      return;
    }

    if (req.method === "GET") {
      if (mode === "get-412") {
        res.writeHead(412, { "content-type": "application/xml" });
        res.end("<Error><Code>PreconditionFailed</Code><Message>changed</Message></Error>");
        return;
      }
      if (mode === "slow-stream") {
        res.writeHead(206, {
          "content-length": "20",
          "content-range": `bytes 0-19/${bytes.length}`,
          "content-type": contentType,
          etag,
          "x-amz-version-id": versionId,
        });
        res.write(bytes.subarray(0, 4));
        req.once("close", () => {
          sawUpstreamAbort = true;
          upstreamClosed?.();
        });
        return;
      }
      const range = req.headers.range;
      if (range && mode !== "get-ignore-range") {
        const match = /^bytes=(\d+)-(\d+)$/.exec(range);
        assert.ok(match, `unexpected Range header: ${range}`);
        const start = Number(match[1]);
        const end = Number(match[2]);
        const slice = bytes.subarray(start, end + 1);
        res
          .writeHead(206, {
            "content-length": String(slice.length),
            "content-range": `bytes ${start}-${end}/${bytes.length}`,
            "content-type": contentType,
            etag,
            "x-amz-version-id": versionId,
          })
          .end(slice);
        return;
      }
      res
        .writeHead(200, {
          "content-length": String(bytes.length),
          "content-type": contentType,
          etag,
          "x-amz-version-id": versionId,
        })
        .end(bytes);
      return;
    }

    res.writeHead(405).end();
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  assert.ok(address && typeof address === "object");

  const sdkClient = new S3Client({
    region: validConfig.region,
    endpoint: `http://127.0.0.1:${address.port}`,
    forcePathStyle: true,
    credentials: {
      accessKeyId: "test-access-key",
      secretAccessKey: "test-secret-key",
    },
    maxAttempts: 1,
    requestChecksumCalculation: "WHEN_REQUIRED",
    responseChecksumValidation: "WHEN_REQUIRED",
    followRegionRedirects: false,
  });

  const reader = new S3ObjectReader(validConfig, { client: sdkClient });
  const { app, close } = await createRouteApp(reader);
  t.after(async () => {
    await close();
    sdkClient.destroy();
    await new Promise<void>((resolve, reject) =>
      server.close((err) => (err ? reject(err) : resolve())),
    );
  });

  const apiHeaders = { authorization: "Bearer owner-key", origin: browserOrigin };
  const browserHeaders = {
    authorization: `Bearer ${await browserToken()}`,
    origin: browserOrigin,
  };
  const apiRenditionUrl = `/v1/media/${assetId}/renditions/360p`;
  const browserRenditionUrl = `/v1/browser/media/${assetId}/renditions/360p`;
  const apiThumbUrl = `/v1/media/${assetId}/thumbnail`;
  const browserThumbUrl = `/v1/browser/media/${assetId}/thumbnail`;

  // 1. Nonzero byte-range via API rendition route: HEAD + conditional GET with Range & VersionId.
  const partial = await app.inject({
    url: apiRenditionUrl,
    headers: { ...apiHeaders, range: "bytes=5-14" },
  });
  assert.equal(partial.statusCode, 206);
  assert.equal(partial.headers["content-type"], "video/mp4");
  assert.equal(partial.headers["cache-control"], "no-store");
  assert.equal(partial.headers["accept-ranges"], "bytes");
  assert.equal(partial.headers["content-range"], `bytes 5-14/${mp4Bytes.length}`);
  assert.equal(partial.headers["content-length"], "10");
  assert.equal(partial.headers["access-control-allow-origin"], browserOrigin);
  assert.equal(partial.headers["etag"], undefined);
  assert.equal(partial.headers["last-modified"], undefined);
  assert.deepEqual(partial.rawPayload, mp4Bytes.subarray(5, 15));
  assert.equal(seen.length, 2);
  assert.equal(seen[0]?.method, "HEAD");
  assert.equal(seen[0]?.headers["x-amz-expected-bucket-owner"], validConfig.expectedBucketOwner);
  assert.equal(seen[1]?.method, "GET");
  assert.match(seen[1]?.url ?? "", /versionId=rv1/);
  assert.equal(seen[1]?.headers["if-match"], strongETag);
  assert.equal(seen[1]?.headers["range"], "bytes=5-14");
  assert.equal(seen[1]?.headers["x-amz-expected-bucket-owner"], validConfig.expectedBucketOwner);
  assert.equal(seen[1]?.headers["amz-sdk-request"], "attempt=1; max=1");

  // 2. Full read via browser rendition route: HEAD + conditional GET with NO Range header.
  seen.length = 0;
  const full = await app.inject({
    url: browserRenditionUrl,
    headers: browserHeaders,
  });
  assert.equal(full.statusCode, 200);
  assert.equal(full.headers["content-type"], "video/mp4");
  assert.equal(full.headers["cache-control"], "no-store");
  assert.equal(full.headers["accept-ranges"], "bytes");
  assert.equal(full.headers["content-range"], undefined);
  assert.equal(full.headers["content-length"], String(mp4Bytes.length));
  assert.equal(full.headers["etag"], undefined);
  assert.deepEqual(full.rawPayload, mp4Bytes);
  assert.deepEqual(
    seen.map((r) => r.method),
    ["HEAD", "GET"],
  );
  assert.equal(seen[1]?.headers["if-match"], strongETag);
  assert.equal(seen[1]?.headers["range"], undefined);
  assert.match(seen[1]?.url ?? "", /versionId=rv1/);

  // 3. HEAD and 416 must NOT issue a GET request.
  seen.length = 0;
  const head = await app.inject({
    method: "HEAD",
    url: apiRenditionUrl,
    headers: { ...apiHeaders, range: "bytes=5-14" },
  });
  assert.equal(head.statusCode, 200);
  assert.equal(head.headers["accept-ranges"], "bytes");
  assert.equal(head.headers["content-length"], String(mp4Bytes.length));
  assert.deepEqual(
    seen.map((r) => r.method),
    ["HEAD"],
  );

  seen.length = 0;
  const unsatisfiable = await app.inject({
    url: browserRenditionUrl,
    headers: { ...browserHeaders, range: `bytes=${mp4Bytes.length}-` },
  });
  assert.equal(unsatisfiable.statusCode, 416);
  assert.equal(unsatisfiable.headers["content-range"], `bytes */${mp4Bytes.length}`);
  assert.deepEqual(
    seen.map((r) => r.method),
    ["HEAD"],
  );

  // 4. Both thumbnail routes reuse the same reader, keep distinct Cache-Control, and HEAD sends no GET.
  seen.length = 0;
  const apiThumb = await app.inject({ url: apiThumbUrl, headers: apiHeaders });
  assert.equal(apiThumb.statusCode, 200);
  assert.equal(apiThumb.headers["content-type"], "image/jpeg");
  assert.equal(apiThumb.headers["cache-control"], "private, max-age=86400");
  assert.equal(apiThumb.headers["content-length"], String(jpegBytes.length));
  assert.deepEqual(apiThumb.rawPayload, jpegBytes);
  assert.deepEqual(
    seen.map((r) => r.method),
    ["HEAD", "GET"],
  );
  assert.equal(seen[1]?.headers["if-match"], thumbETag);
  assert.equal(seen[1]?.headers["range"], undefined);

  seen.length = 0;
  const browserThumb = await app.inject({
    url: browserThumbUrl,
    headers: browserHeaders,
  });
  assert.equal(browserThumb.statusCode, 200);
  assert.equal(browserThumb.headers["content-type"], "image/jpeg");
  assert.equal(browserThumb.headers["cache-control"], "no-store");
  assert.deepEqual(browserThumb.rawPayload, jpegBytes);
  assert.deepEqual(
    seen.map((r) => r.method),
    ["HEAD", "GET"],
  );

  seen.length = 0;
  const thumbHead = await app.inject({
    method: "HEAD",
    url: browserThumbUrl,
    headers: browserHeaders,
  });
  assert.equal(thumbHead.statusCode, 200);
  assert.equal(thumbHead.headers["content-length"], String(jpegBytes.length));
  assert.deepEqual(
    seen.map((r) => r.method),
    ["HEAD"],
  );

  // 5. Conditional mismatch (412) and upstream 200 ignoring Range emit no range/size/bucket URLs.
  for (const nextMode of ["get-412", "get-ignore-range", "head-403"] as const) {
    mode = nextMode;
    seen.length = 0;
    const failed = await app.inject({
      url: apiRenditionUrl,
      headers: { ...apiHeaders, range: "bytes=5-14" },
    });
    assert.equal(failed.statusCode, 404, nextMode);
    assert.equal(failed.json().error, "rendition_not_found");
    assert.equal(failed.headers["cache-control"], "no-store");
    assert.equal(failed.headers["accept-ranges"], undefined);
    assert.equal(failed.headers["content-range"], undefined);
    assert.doesNotMatch(failed.payload, /lumen-delivery-private|127\.0\.0\.1|etag|PreconditionFailed/);
    assert.equal(seen.filter((r) => r.method === "GET").length, nextMode === "head-403" ? 0 : 1);
  }

  // 6. Downstream disconnect mid-stream aborts upstream GET socket.
  mode = "slow-stream";
  const aborted = new Promise<void>((resolve) => {
    upstreamClosed = resolve;
  });
  const origin = await app.listen({ host: "127.0.0.1", port: 0 });
  await new Promise<void>((resolve, reject) => {
    const req = http.get(
      `${origin}${apiRenditionUrl}`,
      { headers: { ...apiHeaders, range: "bytes=0-19" } },
      (res) => {
        assert.equal(res.statusCode, 206);
        assert.equal(res.headers["content-range"], `bytes 0-19/${mp4Bytes.length}`);
        res.once("error", reject);
        res.once("data", () => {
          res.destroy();
          resolve();
        });
      },
    );
    req.once("error", reject);
    t.signal.addEventListener("abort", () => req.destroy(), { once: true });
  });
  await aborted;
  assert.equal(sawUpstreamAbort, true);
});
