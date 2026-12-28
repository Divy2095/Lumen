import { it } from "node:test";
import assert from "node:assert/strict";
import fp from "fastify-plugin";
import { mkdtemp, mkdir, open, writeFile, rm, symlink, type FileHandle } from "node:fs/promises";
import { once, type EventEmitter } from "node:events";
import { get, request as httpRequest } from "node:http";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { randomUUID } from "node:crypto";
import { buildApp } from "../../app.js";
import { authenticatePlugin } from "../../plugins/authenticate.js";
import { hashSha256 } from "../../shared/crypto.js";
import { mediaRoutes } from "./media.route.js";
import { parseByteRange } from "./rendition-delivery.js";

async function fixture(
  options: {
    status?: string;
    missingFile?: boolean;
    fileBytes?: Buffer;
    persistedSize?: number;
    storageKey?: string;
    directory?: boolean;
    symlink?: boolean;
    corsOrigin?: string;
  } = {},
) {
  const status = options.status ?? "completed";
  const directory = await mkdtemp(join(tmpdir(), "lumen-rendition-http-"));
  const previous = {
    storage: process.env.STORAGE_BASE_DIR,
    cors: process.env.CORS_ALLOWED_ORIGINS,
  };
  process.env.STORAGE_BASE_DIR = directory;
  if (options.corsOrigin !== undefined) {
    process.env.CORS_ALLOWED_ORIGINS = options.corsOrigin;
  } else {
    delete process.env.CORS_ALLOWED_ORIGINS;
  }
  const id = randomUUID();
  const project = randomUUID();
  const bytes = options.fileBytes ?? Buffer.from("complete MP4 fixture bytes");
  const storageKey = options.storageKey ?? "media/rendition.mp4";
  const persistedSize = options.persistedSize ?? bytes.length;
  await mkdir(join(directory, "media"));
  if (options.directory) {
    await mkdir(join(directory, "media/rendition.mp4"));
  } else if (options.symlink) {
    await writeFile(join(directory, "media/target.mp4"), bytes);
    await symlink(
      join(directory, "media/target.mp4"),
      join(directory, "media/rendition.mp4"),
    );
  } else if (!options.missingFile) {
    await writeFile(join(directory, "media/rendition.mp4"), bytes);
  }
  const calls: string[] = [];
  const db = {
    query: async (sql: string, values?: unknown[]) => {
      calls.push(sql);
      if (sql.includes("FROM api_keys")) {
        if (
          ![hashSha256("owner-key"), hashSha256("other-key")].includes(
            String(values?.[0]),
          )
        )
          return { rows: [] };
        return {
          rows: [
            {
              project_id:
                values?.[0] === hashSha256("owner-key")
                  ? project
                  : randomUUID(),
              account_id: randomUUID(),
              project_name: "HTTP test",
              project_status: "active",
              api_key_id: randomUUID(),
            },
          ],
        };
      }
      if (sql.includes("UPDATE api_keys")) return { rowCount: 1, rows: [] };
      if (sql.includes("SELECT id FROM media_assets"))
        return {
          rows: values?.[0] === id && values?.[1] === project ? [{ id }] : [],
        };
      if (sql.includes("LEFT JOIN media_outputs")) {
        assert.deepEqual(values, [id, "rendition_360p", "360p", project]);
        return {
          rows: [
            {
              job_status: status,
              storage_key: status === "completed" ? storageKey : null,
              mime_type: "video/mp4",
              file_size_bytes:
                status === "completed" ? String(persistedSize) : null,
              width: 480,
              height: 360,
              version: 1,
            },
          ],
        };
      }
      throw new Error("Unexpected database query in HTTP regression");
    },
  };
  const app = buildApp({ skipDatabase: true });
  app.register(
    fp(
      async (server) => {
        server.decorate("db", db as never);
      },
      { name: "database" },
    ),
  );
  app.register(authenticatePlugin);
  app.register(mediaRoutes);
  await app.ready();
  return {
    app,
    calls,
    bytes,
    directory,
    url: `/v1/media/${id}/renditions/360p`,
    close: async () => {
      await app.close();
      if (previous.storage === undefined) delete process.env.STORAGE_BASE_DIR;
      else process.env.STORAGE_BASE_DIR = previous.storage;
      if (previous.cors === undefined) delete process.env.CORS_ALLOWED_ORIGINS;
      else process.env.CORS_ALLOWED_ORIGINS = previous.cors;
      await rm(directory, { recursive: true, force: true });
    },
  };
}

it("parses RFC 9110 single byte ranges and guards oversized values", () => {
  assert.deepEqual(parseByteRange(undefined, 10), { kind: "full" });
  assert.deepEqual(parseByteRange("", 10), { kind: "full" });
  assert.deepEqual(parseByteRange(" \t ", 10), { kind: "full" });
  assert.deepEqual(parseByteRange(["bytes=0-1", "bytes=2-3"], 10), { kind: "full" });
  assert.deepEqual(parseByteRange(["bytes=0-1"], 10), { kind: "partial", start: 0, end: 1 });
  assert.deepEqual(parseByteRange("bytes=0-0", 1), { kind: "partial", start: 0, end: 0 });
  assert.deepEqual(parseByteRange("BYTES=00-03", 10), { kind: "partial", start: 0, end: 3 });
  assert.deepEqual(parseByteRange(" \tbytes=5-999\t ", 10), { kind: "partial", start: 5, end: 9 });
  assert.deepEqual(parseByteRange("bytes=5-", 10), { kind: "partial", start: 5, end: 9 });
  assert.deepEqual(parseByteRange("bytes=9-", 10), { kind: "partial", start: 9, end: 9 });
  assert.deepEqual(parseByteRange("bytes=-3", 10), { kind: "partial", start: 7, end: 9 });
  assert.deepEqual(parseByteRange("bytes=-10", 10), { kind: "partial", start: 0, end: 9 });
  assert.deepEqual(parseByteRange("bytes=-999", 10), { kind: "partial", start: 0, end: 9 });

  // Unsatisfiable valid single byte ranges
  assert.deepEqual(parseByteRange("bytes=10-", 10), { kind: "unsatisfiable" });
  assert.deepEqual(parseByteRange("bytes=10-12", 10), { kind: "unsatisfiable" });
  assert.deepEqual(parseByteRange("bytes=-0", 10), { kind: "unsatisfiable" });
  assert.deepEqual(parseByteRange("bytes=-00", 10), { kind: "unsatisfiable" });
  assert.deepEqual(parseByteRange("bytes=9007199254740993-", 10), { kind: "unsatisfiable" });
  assert.deepEqual(parseByteRange("bytes=999999999999999999999999999999-999999999999999999999999999999", 10), { kind: "unsatisfiable" });

  // Exact BigInt comparison prevents Number rounding from hiding last < first
  assert.deepEqual(parseByteRange("bytes=9007199254740993-9007199254740992", 10), { kind: "full" });
  assert.deepEqual(parseByteRange("bytes=0-9007199254740993", 10), { kind: "partial", start: 0, end: 9 });
  assert.deepEqual(parseByteRange("bytes=-9007199254740993", 10), { kind: "partial", start: 0, end: 9 });

  // Invalid, unsupported, multi-range, and oversized header strings are ignored
  for (const invalid of [
    "items=0-3",
    "bytes=0-1, 2-3",
    "bytes=0-1,",
    "bytes =0-1",
    "bytes= 0-1",
    "bytes=10-5",
    "bytes=-",
    "bytes=0",
    "bytes=1-2-3",
    "bytes=abc-def",
    "bytes=+0-1",
    "bytes=0-1\r\n",
    `bytes=${"9".repeat(300)}-`,
  ]) {
    assert.deepEqual(parseByteRange(invalid, 10), { kind: "full" }, invalid);
  }
  assert.deepEqual(parseByteRange("bytes=0-1", 0), { kind: "full" });
});

it("streams the complete rendition with Accept-Ranges and no-store when no Range is sent", async () => {
  const f = await fixture();
  try {
    const response = await f.app.inject({
      url: f.url,
      headers: { authorization: "Bearer owner-key" },
    });
    assert.equal(response.statusCode, 200);
    assert.equal(response.headers["content-type"], "video/mp4");
    assert.equal(Number(response.headers["content-length"]), f.bytes.length);
    assert.equal(response.headers["cache-control"], "no-store");
    assert.equal(response.headers["accept-ranges"], "bytes");
    assert.equal(response.headers["content-range"], undefined);
    assert.deepEqual(response.rawPayload, f.bytes);
  } finally {
    await f.close();
  }
});

it("serves valid closed, open, and suffix single byte ranges with 206", async () => {
  const f = await fixture();
  try {
    const len = f.bytes.length;
    const cases: Array<[string, number, number]> = [
      ["bytes=0-3", 0, 3],
      ["bytes=0-0", 0, 0],
      ["BYTES=00-03", 0, 3],
      [`bytes=${len - 1}-${len - 1}`, len - 1, len - 1],
      [`bytes=5-${len + 500}`, 5, len - 1],
      ["bytes=10-", 10, len - 1],
      [`bytes=${len - 1}-`, len - 1, len - 1],
      ["bytes=-5", len - 5, len - 1],
      [`bytes=-${len}`, 0, len - 1],
      [`bytes=-${len + 500}`, 0, len - 1],
      ["bytes=0-9007199254740993", 0, len - 1],
      ["bytes=-9007199254740993", 0, len - 1],
    ];
    for (const [range, start, end] of cases) {
      const response = await f.app.inject({
        url: f.url,
        headers: { authorization: "Bearer owner-key", range },
      });
      assert.equal(response.statusCode, 206, range);
      assert.equal(response.headers["content-type"], "video/mp4");
      assert.equal(response.headers["cache-control"], "no-store");
      assert.equal(response.headers["accept-ranges"], "bytes");
      assert.equal(response.headers["content-range"], `bytes ${start}-${end}/${len}`);
      assert.equal(Number(response.headers["content-length"]), end - start + 1);
      assert.deepEqual(response.rawPayload, f.bytes.subarray(start, end + 1), range);
    }
  } finally {
    await f.close();
  }
});

it("returns 200 for ignored invalid, unsupported, multi-range, and oversized Range headers", async () => {
  const f = await fixture();
  try {
    for (const range of [
      "items=0-3",
      "bytes=0-1, 2-3",
      "bytes=10-5",
      "bytes=-",
      "bytes=abc-def",
      "bytes=+0-1",
      "bytes= 0-1",
      "bytes=9007199254740993-9007199254740992",
      `bytes=${"9".repeat(300)}-`,
    ]) {
      const response = await f.app.inject({
        url: f.url,
        headers: { authorization: "Bearer owner-key", range },
      });
      assert.equal(response.statusCode, 200, range);
      assert.equal(response.headers["content-type"], "video/mp4");
      assert.equal(Number(response.headers["content-length"]), f.bytes.length);
      assert.equal(response.headers["cache-control"], "no-store");
      assert.equal(response.headers["accept-ranges"], "bytes");
      assert.equal(response.headers["content-range"], undefined);
      assert.deepEqual(response.rawPayload, f.bytes, range);
    }
  } finally {
    await f.close();
  }
});

it("returns 416 with bytes */size for unsatisfiable valid single byte ranges", async () => {
  const f = await fixture();
  try {
    const len = f.bytes.length;
    for (const range of [
      `bytes=${len}-`,
      `bytes=${len}-${len + 5}`,
      "bytes=-0",
      "bytes=-00",
      "bytes=9007199254740993-",
      "bytes=999999999999999999999999999999-999999999999999999999999999999",
    ]) {
      const response = await f.app.inject({
        url: f.url,
        headers: { authorization: "Bearer owner-key", range },
      });
      assert.equal(response.statusCode, 416, range);
      assert.equal(response.headers["cache-control"], "no-store");
      assert.equal(response.headers["accept-ranges"], "bytes");
      assert.equal(response.headers["content-range"], `bytes */${len}`);
      assert.equal(response.json().error, "range_not_satisfiable");
    }
  } finally {
    await f.close();
  }
});

it("ignores Range on HEAD and preserves full Content-Length over inject and HTTP", async () => {
  const f = await fixture();
  try {
    for (const range of [undefined, "bytes=0-3", `bytes=${f.bytes.length}-`, "bytes=-0"]) {
      const response = await f.app.inject({
        method: "HEAD",
        url: f.url,
        headers: {
          authorization: "Bearer owner-key",
          ...(range ? { range } : {}),
        },
      });
      assert.equal(response.statusCode, 200, String(range));
      assert.equal(response.headers["content-type"], "video/mp4");
      assert.equal(response.headers["cache-control"], "no-store");
      assert.equal(response.headers["accept-ranges"], "bytes");
      assert.equal(response.headers["content-range"], undefined);
      assert.equal(Number(response.headers["content-length"]), f.bytes.length);
      assert.equal(response.rawPayload.length, 0);
    }

    const origin = await f.app.listen({ host: "127.0.0.1", port: 0 });
    const result = await new Promise<{ statusCode: number; headers: Record<string, unknown>; bodyLength: number }>((resolve, reject) => {
      const req = httpRequest(
        `${origin}${f.url}`,
        {
          method: "HEAD",
          headers: { authorization: "Bearer owner-key", range: "bytes=0-3" },
        },
        (res) => {
          let bodyLength = 0;
          res.on("data", (chunk: Buffer) => {
            bodyLength += chunk.length;
          });
          res.on("end", () => {
            resolve({
              statusCode: res.statusCode ?? 0,
              headers: res.headers,
              bodyLength,
            });
          });
          res.on("error", reject);
        },
      );
      req.on("error", reject);
      req.end();
    });
    assert.equal(result.statusCode, 200);
    assert.equal(result.headers["content-type"], "video/mp4");
    assert.equal(result.headers["accept-ranges"], "bytes");
    assert.equal(result.headers["content-range"], undefined);
    assert.equal(Number(result.headers["content-length"]), f.bytes.length);
    assert.equal(result.bodyLength, 0);
  } finally {
    await f.close();
  }
});

it("ignores Range when If-Range is sent because no validators are emitted", async () => {
  const f = await fixture();
  try {
    for (const ifRange of ['"abc"', "Wed, 21 Oct 2015 07:28:00 GMT", ""]) {
      for (const range of ["bytes=0-3", `bytes=${f.bytes.length}-`, "bytes=-0"]) {
        const response = await f.app.inject({
          url: f.url,
          headers: {
            authorization: "Bearer owner-key",
            range,
            "if-range": ifRange,
          },
        });
        assert.equal(response.statusCode, 200, `${ifRange} / ${range}`);
        assert.equal(response.headers["accept-ranges"], "bytes");
        assert.equal(response.headers["content-range"], undefined);
        assert.equal(Number(response.headers["content-length"]), f.bytes.length);
        assert.deepEqual(response.rawPayload, f.bytes);
      }
    }
  } finally {
    await f.close();
  }
});

it("rejects malformed UUIDs before database access with a client validation error", async () => {
  const f = await fixture();
  try {
    for (const id of [
      "not-a-uuid",
      "123",
      "00000000-0000-0000-0000-00000000000z",
    ]) {
      const before = f.calls.length;
      const response = await f.app.inject({
        url: `/v1/media/${id}/renditions/360p`,
        headers: { authorization: "Bearer owner-key", range: "bytes=0-3" },
      });
      assert.equal(response.statusCode, 400);
      assert.equal(response.json().error, "validation_error");
      assert.equal(response.headers["cache-control"], "no-store");
      assert.equal(response.headers["accept-ranges"], undefined);
      assert.equal(response.headers["content-range"], undefined);
      assert.equal(f.calls.length, before);
    }
  } finally {
    await f.close();
  }
});

it("retains API-key authentication, project isolation, and unknown-profile responses without leaking range headers", async () => {
  const f = await fixture();
  try {
    for (const [url, headers, expected] of [
      [f.url, { range: "bytes=0-3" }, 401],
      [f.url, { authorization: "Bearer invalid", range: "bytes=0-3" }, 401],
      [f.url, { authorization: "Bearer other-key", range: "bytes=0-3" }, 404],
      [f.url.replace("360p", "4k"), { authorization: "Bearer owner-key", range: "bytes=0-3" }, 404],
    ] as const) {
      const response = await f.app.inject({ url, headers });
      assert.equal(response.statusCode, expected);
      assert.equal(response.headers["accept-ranges"], undefined);
      assert.equal(response.headers["content-range"], undefined);
    }
  } finally {
    await f.close();
  }
});

for (const status of ["queued", "processing", "failed"]) {
  it(`preserves the ${status} rendition response without range headers`, async () => {
    const f = await fixture({ status });
    try {
      const response = await f.app.inject({
        url: f.url,
        headers: { authorization: "Bearer owner-key", range: "bytes=0-3" },
      });
      assert.equal(response.statusCode, 409);
      assert.equal(response.headers["cache-control"], "no-store");
      assert.equal(response.headers["accept-ranges"], undefined);
      assert.equal(response.headers["content-range"], undefined);
      assert.equal(
        response.json().error,
        status === "failed" ? "rendition_failed" : "rendition_processing",
      );
    } finally {
      await f.close();
    }
  });
}

for (const [name, options, expectedStatus] of [
  ["missing file", { missingFile: true }, 404],
  ["directory", { directory: true }, 404],
  ["empty file", { fileBytes: Buffer.alloc(0), persistedSize: 0 }, 404],
  ["size mismatch", { persistedSize: 999 }, 404],
  ["symlink", { symlink: true }, 500],
  ["escaping storage key", { storageKey: "../private.mp4" }, 500],
] as const) {
  it(`does not expose range headers or file size for ${name}`, async () => {
    const f = await fixture(options);
    try {
      const response = await f.app.inject({
        url: f.url,
        headers: { authorization: "Bearer owner-key", range: "bytes=0-3" },
      });
      assert.equal(response.statusCode, expectedStatus);
      assert.equal(response.headers["cache-control"], "no-store");
      assert.equal(response.headers["accept-ranges"], undefined);
      assert.equal(response.headers["content-range"], undefined);
      assert.doesNotMatch(response.payload, /lumen-rendition-http|private|symlink|\.mp4/);
    } finally {
      await f.close();
    }
  });
}

it("closes rendition file handles after mismatch, 416, HEAD, transfer, and 206 disconnect", { timeout: 10000 }, async (t) => {
  const f = await fixture({ fileBytes: Buffer.alloc(256, 0x41) });
  try {
    const path = join(f.directory, "media/rendition.mp4");
    const sample = await open(path);
    const prototype = Object.getPrototypeOf(sample) as FileHandle;
    await sample.close();
    const original = prototype.stat;
    const handles: FileHandle[] = [];
    t.mock.method(prototype, "stat", function (this: FileHandle) {
      handles.push(this);
      return original.call(this);
    });

    const headers = { authorization: "Bearer owner-key" };
    // 1. 416 unsatisfiable closes handle immediately
    const unsatisfiable = await f.app.inject({
      url: f.url,
      headers: { ...headers, range: "bytes=999-" },
    });
    assert.equal(unsatisfiable.statusCode, 416);
    assert.equal(handles[0]!.fd, -1);

    // 2. HEAD closes handle immediately without streaming
    const head = await f.app.inject({
      method: "HEAD",
      url: f.url,
      headers: { ...headers, range: "bytes=0-10" },
    });
    assert.equal(head.statusCode, 200);
    assert.equal(handles[1]!.fd, -1);

    // 3. 206 full transfer closes handle
    const partial = await f.app.inject({
      url: f.url,
      headers: { ...headers, range: "bytes=0-15" },
    });
    assert.equal(partial.statusCode, 206);
    assert.equal(partial.rawPayload.length, 16);
    if (handles[2]!.fd !== -1) await once(handles[2]! as FileHandle & EventEmitter, "close");
    assert.equal(handles[2]!.fd, -1);

    // 4. 206 mid-stream client disconnect closes handle
    const createReadStream = prototype.createReadStream;
    let closed: Promise<unknown[]> | undefined;
    t.mock.method(prototype, "createReadStream", function (this: FileHandle, options?: Parameters<FileHandle["createReadStream"]>[0]) {
      const stream = createReadStream.call(this, { ...options, highWaterMark: 16 });
      const read = stream._read;
      stream._read = function (size) {
        stream._read = () => {};
        return read.call(this, size);
      };
      closed = once(stream, "close");
      return stream;
    });
    const origin = await f.app.listen({ host: "127.0.0.1", port: 0 });
    await new Promise<void>((resolve, reject) => {
      const req = get(
        `${origin}${f.url}`,
        { headers: { ...headers, range: "bytes=16-200" } },
        (res) => {
          assert.equal(res.statusCode, 206);
          assert.equal(res.headers["content-range"], "bytes 16-200/256");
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
    assert.ok(closed);
    await closed;
    assert.equal(handles[3]!.fd, -1);
  } finally {
    await f.close();
  }
});

it("allows Range in CORS preflight and exposes range headers without expanding auth", async () => {
  const origin = "http://127.0.0.1:5173";
  const f = await fixture({ corsOrigin: origin });
  try {
    const preflight = await f.app.inject({
      method: "OPTIONS",
      url: f.url,
      headers: {
        origin,
        "access-control-request-method": "GET",
        "access-control-request-headers": "authorization,range",
      },
    });
    assert.equal(preflight.statusCode, 204);
    assert.equal(preflight.headers["access-control-allow-origin"], origin);
    const allowHeaders = String(preflight.headers["access-control-allow-headers"]).toLowerCase();
    assert.match(allowHeaders, /\bauthorization\b/);
    assert.match(allowHeaders, /\brange\b/);
    assert.doesNotMatch(allowHeaders, /x-api-key/);
    assert.equal(preflight.headers["access-control-allow-credentials"], undefined);

    const partial = await f.app.inject({
      url: f.url,
      headers: { origin, authorization: "Bearer owner-key", range: "bytes=0-3" },
    });
    assert.equal(partial.statusCode, 206);
    assert.equal(partial.headers["access-control-allow-origin"], origin);
    const exposed = String(partial.headers["access-control-expose-headers"]).toLowerCase();
    assert.match(exposed, /\baccept-ranges\b/);
    assert.match(exposed, /\bcontent-range\b/);
  } finally {
    await f.close();
  }
});
