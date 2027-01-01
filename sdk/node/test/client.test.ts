import assert from "node:assert/strict";
import { mkdtempDisposable, readFile, readdir, writeFile } from "node:fs/promises";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable, Writable } from "node:stream";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { LumenClient, LumenError } from "../dist/index.js";

const id = "30d39bd9-249c-439b-a1a0-bdae383c34d0";
const project = "70d39bd9-249c-439b-a1a0-bdae383c34d0";
const asset = {
  id, project_id: project, original_filename: "clip.mp4", mime_type: "video/mp4",
  file_size_bytes: 4, uploaded_bytes: 0, created_at: "2026-01-01T00:00:00Z", status: "uploading" as const,
};
const registration = {
  ...asset, upload_token: "fixture-upload", upload_url: `/v1/media/${id}/upload`, upload_expires_at: "2026-01-01T01:00:00Z",
};
const ready = { ...asset, status: "ready", uploaded_bytes: 4 };
const path = `/v1/media/${id}`;
const projectAuth = "Bearer fixture-project";

function json(response: ServerResponse, status: number, value: unknown) {
  response.writeHead(status, { "Content-Type": "application/json" }).end(JSON.stringify(value));
}

async function fixture(t: TestContext, handler: (request: IncomingMessage, response: ServerResponse) => void | Promise<void>) {
  const failures: unknown[] = [];
  const server = createServer((request, response) => {
    Promise.resolve().then(() => handler(request, response)).catch(error => {
      failures.push(error);
      response.destroy();
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  t.after(async () => {
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
    assert.deepEqual(failures, []);
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected a TCP port");
  return new LumenClient({ baseUrl: `http://127.0.0.1:${address.port}`, apiKey: "fixture-project" });
}

test("registers once, streams file and Readable bodies with upload credentials, and polls a requested output", async t => {
  let posts = 0, uploads = 0, reads = 0;
  const client = await fixture(t, async (req, res) => {
    if (req.method === "POST") {
      assert.equal(req.url, "/v1/media");
      assert.equal(req.headers.authorization, projectAuth);
      const body = await Readable.toWeb(req).getReader().read();
      assert.match(Buffer.from(body.value).toString(), /clip\.mp4/);
      posts++;
      return json(res, 201, registration);
    }
    if (req.method === "PUT") {
      assert.equal(req.url, registration.upload_url);
      assert.equal(req.headers.authorization, "Bearer fixture-upload");
      assert.equal(req.headers["content-length"], "4");
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(chunk);
      assert.equal(Buffer.concat(chunks).toString(), "test");
      uploads++;
      return json(res, 200, ready);
    }
    assert.equal(req.url, path);
    assert.equal(req.headers.authorization, projectAuth);
    if (++reads === 1) return json(res, 503, { error: "temporary" });
    return json(res, 200, { ...ready, output_status: {
      thumbnail: { state: "unknown" },
      renditions: [{ profile: "360p", ...(reads === 2 ? { state: "pending" } : { state: "ready", url: `${path}/renditions/360p` }) }],
    } });
  });
  await using directory = await mkdtempDisposable(join(tmpdir(), "lumen-sdk-"));
  const input = join(directory.path, "clip.mp4");
  await writeFile(input, "test");
  const registered = await client.registerMedia({ original_filename: "clip.mp4", mime_type: "video/mp4", file_size_bytes: 4 });
  assert.equal((await client.uploadMedia(registered, input)).status, "ready");
  // This fixture accepts the second body to verify streaming independently of token consumption.
  assert.equal((await client.uploadMedia(registered, { stream: Readable.from([Buffer.from("test")]), byteLength: 4 })).status, "ready");
  await assert.rejects(client.uploadMedia(registered, { stream: Readable.from([]), byteLength: 5 }), { code: "invalid_upload_length" });
  const output = await client.waitForOutput(id, { kind: "rendition", profile: "360p" }, { pollIntervalMs: 5 });
  assert.equal(output.state, "ready");
  assert.deepEqual([posts, uploads, reads], [1, 2, 3]);
});

test("uncertain writes return recovery information without replay or credential exposure", async t => {
  const methods: Array<string | undefined> = [];
  const client = await fixture(t, (req, res) => {
    methods.push(req.method);
    if (req.method === "POST") req.socket.destroy();
    else json(res, 409, { error: "upload_in_progress_or_consumed" });
  });
  await assert.rejects(client.registerMedia({ original_filename: "clip.mp4", mime_type: "video/mp4", file_size_bytes: 4 }), {
    code: "outcome_unknown", details: {},
  });
  await assert.rejects(client.uploadMedia(registration, { stream: Readable.from([Buffer.from("test")]), byteLength: 4 }), {
    code: "outcome_unknown", details: { assetId: id },
  });
  assert.deepEqual(methods, ["POST", "PUT"]);
  assert.doesNotMatch(JSON.stringify(client), /fixture-project/);
});

test("bounds polling, supports cancellation, and reports unsupported contracts and authorization errors", async t => {
  let reads = 0;
  const client = await fixture(t, (_req, res) => {
    switch (++reads) {
      case 1: return json(res, 200, ready);
      case 2: return json(res, 401, { error: "unauthorized" });
      case 3: return json(res, 200, { ...ready, output_status: { thumbnail: { state: "skipped", reason: "known_skip" }, renditions: [] } });
      default: return; // Let the waiter abort an in-flight request.
    }
  });
  const target = { kind: "thumbnail" } as const;
  await assert.rejects(client.waitForOutput(id, target), { code: "unsupported_backend" });
  await assert.rejects(client.waitForOutput(id, target), { code: "http_error", details: { status: 401, apiCode: "unauthorized" } });
  assert.deepEqual(await client.waitForOutput(id, target), { state: "skipped", reason: "known_skip" });
  await assert.rejects(client.waitForOutput(id, target, { timeoutMs: 50 }), { code: "wait_timeout" });
  const controller = new AbortController();
  const waiting = client.waitForOutput(id, target, { signal: controller.signal });
  controller.abort();
  await assert.rejects(waiting, { code: "cancelled" });
});

test("downloads to files and streams, preserving existing paths and removing incomplete output", async t => {
  let requests = 0;
  const client = await fixture(t, (req, res) => {
    requests++;
    assert.equal(req.headers.authorization, projectAuth);
    const length = requests === 4 ? 50 : 4;
    const type = req.url?.endsWith("thumbnail") ? "image/jpeg" : "video/mp4";
    res.writeHead(200, { "Content-Type": type, "Content-Length": length });
    res.end("test", () => { if (requests === 4) res.socket?.destroy(); });
    if (requests === 4) setTimeout(() => res.destroy(), 10).unref();
  });
  await using directory = await mkdtempDisposable(join(tmpdir(), "lumen-sdk-"));
  const destination = join(directory.path, "thumbnail.jpg");
  await client.downloadThumbnail(id, destination);
  assert.equal(await readFile(destination, "utf8"), "test");
  await assert.rejects(client.downloadThumbnail(id, destination), { code: "EEXIST" });
  const buffers: Buffer[] = [];
  const sink = new Writable({ write(chunk, _encoding, callback) { buffers.push(chunk); callback(); } });
  await client.downloadRendition(id, "360p", sink);
  assert.equal(Buffer.concat(buffers).toString(), "test");
  await assert.rejects(
    client.downloadRendition(id, "360p", join(directory.path, "incomplete.mp4"), { signal: AbortSignal.timeout(500) }),
    { name: "TypeError" },
  );
  assert.deepEqual(await readdir(directory.path), ["thumbnail.jpg"]);
});

test("cleans up staged download files without masking errors across repeated interruptions and aborts", async t => {
  const client = await fixture(t, (req, res) => {
    assert.equal(req.headers.authorization, projectAuth);
    res.writeHead(200, { "Content-Type": "video/mp4", "Content-Length": 50 });
    if (req.url?.endsWith("480p")) {
      res.write("partial");
      return;
    }
    res.end("test", () => { res.socket?.destroy(); });
    setTimeout(() => res.destroy(), 10).unref();
  });
  await using directory = await mkdtempDisposable(join(tmpdir(), "lumen-sdk-"));
  for (let i = 0; i < 25; i++) {
    await assert.rejects(
      client.downloadRendition(id, "360p", join(directory.path, `interrupted-${i}.mp4`), { signal: AbortSignal.timeout(5000) }),
      TypeError,
    );
    assert.deepEqual(await readdir(directory.path), []);
  }
  const controller = new AbortController();
  const deadline = AbortSignal.timeout(5000);
  const aborting = assert.rejects(
    client.downloadRendition(id, "480p", join(directory.path, "aborted.mp4"), {
      signal: AbortSignal.any([controller.signal, deadline]),
    }),
    { name: "AbortError" },
  );
  try {
    // Cancel only after the partial download has created its staged file.
    for (;;) {
      const [stage] = await readdir(directory.path);
      if (stage && (await readdir(join(directory.path, stage))).includes("output")) break;
      await delay(5, undefined, { signal: deadline });
    }
  } finally {
    controller.abort();
    await aborting;
  }
  assert.deepEqual(await readdir(directory.path), []);
});

test("does not follow redirects or use a supplied upload URL as a credential destination", async t => {
  let requests = 0;
  const client = await fixture(t, (_req, res) => {
    requests++;
    res.writeHead(302, { Location: "/redirect-target" }).end();
  });
  await assert.rejects(client.getMedia(id), { code: "http_error", details: { status: 302 } });
  await assert.rejects(client.uploadMedia({ ...registration, upload_url: "/redirect-target" }, { stream: Readable.from([]), byteLength: 4 }), { code: "invalid_response" });
  assert.equal(requests, 1);
});

test("supports read-only project inspection, per-output confirmation, and expired export terminal states", async t => {
  const outputId = "40d39bd9-249c-439b-a1a0-bdae383c34d0";
  const expiredOutputId = "50d39bd9-249c-439b-a1a0-bdae383c34d0";
  let confirms = 0;

  const client = await fixture(t, async (req, res) => {
    assert.equal(req.headers.authorization, projectAuth);
    if (req.url === "/v1/project" && req.method === "GET") {
      return json(res, 200, { id: project, name: "Pilot", status: "active", processing_mode: "export" });
    }
    if (req.url === `${path}/export/confirm` && req.method === "POST") {
      const body = await Readable.toWeb(req).getReader().read();
      const parsed = JSON.parse(Buffer.from(body.value).toString()) as { output_id: string; version: number };
      if (parsed.output_id === expiredOutputId) {
        return json(res, 410, { error: "export_expired", message: "Export retention window has expired" });
      }
      confirms++;
      return json(res, 200, {
        asset_id: id,
        output_id: parsed.output_id,
        version: parsed.version,
        output_type: "thumbnail",
        logical_key: "thumbnail_default",
        confirmed_at: "2026-01-01T00:05:00.000Z",
        expires_at: "2026-01-02T00:00:00.000Z",
      });
    }
    if (req.url === path && req.method === "GET") {
      return json(res, 200, {
        ...ready,
        processing_mode: "export",
        export: {
          state: "expired",
          settled_at: "2026-01-01T00:00:00.000Z",
          expires_at: "2026-01-02T00:00:00.000Z",
          expired_at: "2026-01-02T00:00:01.000Z",
          original_deleted_at: "2026-01-01T00:01:00.000Z",
          outputs_deleted_at: null,
        },
        output_status: {
          thumbnail: { state: "expired", reason: "export_expired", output_id: expiredOutputId, version: 1, confirmed_at: null },
          renditions: [{ profile: "360p", state: "ready", url: `${path}/renditions/360p`, output_id: outputId, version: 2, confirmed_at: null }],
        },
      });
    }
    if (req.url === `${path}/thumbnail`) {
      return json(res, 410, { error: "export_expired" });
    }
    return json(res, 404, { error: "not_found" });
  });

  const projectInfo = await client.getProject();
  assert.equal(projectInfo.processing_mode, "export");
  assert.equal("setProjectProcessingMode" in client, false);

  const confirmed = await client.confirmExportOutput(id, { output_id: outputId, version: 2 });
  assert.equal(confirmed.output_id, outputId);
  assert.equal(confirmed.version, 2);
  assert.equal(confirms, 1);

  await assert.rejects(
    client.confirmExportOutput(id, { output_id: expiredOutputId, version: 1 }),
    { code: "http_error", details: { status: 410, apiCode: "export_expired" } },
  );

  const expiredThumb = await client.waitForOutput(id, { kind: "thumbnail" }, { pollIntervalMs: 5 });
  assert.deepEqual(expiredThumb, {
    state: "expired",
    reason: "export_expired",
    output_id: expiredOutputId,
    version: 1,
    confirmed_at: null,
  });

  await using directory = await mkdtempDisposable(join(tmpdir(), "lumen-sdk-exp-"));
  await assert.rejects(
    client.downloadThumbnail(id, join(directory.path, "thumb.jpg")),
    { code: "http_error", details: { status: 410, apiCode: "export_expired" } },
  );
});

test("waits for Retry-After within deadlines and never retries rate-limited writes", async t => {
  let reads = 0;
  let posts = 0;
  let uploads = 0;
  let confirms = 0;
  let mode: "delta" | "date" | "exceed" | "503" = "delta";
  const client = await fixture(t, (req, res) => {
    if (req.method === "POST" && req.url === "/v1/media") {
      posts++;
      res.writeHead(429, { "Content-Type": "application/json", "Retry-After": "2" });
      res.end(JSON.stringify({ error: "rate_limited", message: "Too many requests." }));
      return;
    }
    if (req.method === "PUT" && req.url === `${path}/upload`) {
      uploads++;
      res.writeHead(429, { "Content-Type": "application/json", "Retry-After": "3" });
      res.end(JSON.stringify({ error: "rate_limited", message: "Too many requests." }));
      return;
    }
    if (req.method === "POST" && req.url === `${path}/export/confirm`) {
      confirms++;
      res.writeHead(503, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "rate_limit_unavailable", message: "Unavailable." }));
      return;
    }
    reads++;
    if (mode === "delta" && reads === 1) {
      res.writeHead(429, { "Content-Type": "application/json", "Retry-After": "1" });
      res.end(JSON.stringify({ error: "rate_limited" }));
      return;
    }
    if (mode === "date" && reads === 1) {
      res.writeHead(429, { "Content-Type": "application/json", "Retry-After": new Date(Date.now() + 1_200).toUTCString() });
      res.end(JSON.stringify({ error: "rate_limited" }));
      return;
    }
    if (mode === "exceed") {
      res.writeHead(429, { "Content-Type": "application/json", "Retry-After": "30" });
      res.end(JSON.stringify({ error: "rate_limited" }));
      return;
    }
    json(res, 200, {
      ...ready,
      output_status: { thumbnail: { state: "ready", url: `${path}/thumbnail` }, renditions: [] },
    });
  });

  // Writes never retry on 429 and surface Retry-After; 503 remains outcome_unknown.
  await assert.rejects(
    client.registerMedia({ original_filename: "clip.mp4", mime_type: "video/mp4", file_size_bytes: 4 }),
    { code: "http_error", details: { status: 429, apiCode: "rate_limited", retryAfterMs: 2_000 } },
  );
  await assert.rejects(
    client.uploadMedia(registration, { stream: Readable.from([Buffer.from("test")]), byteLength: 4 }),
    { code: "http_error", details: { status: 429, apiCode: "rate_limited", retryAfterMs: 3_000 } },
  );
  await assert.rejects(
    client.confirmExportOutput(id, { output_id: id, version: 1 }),
    { code: "outcome_unknown", details: { assetId: id } },
  );
  assert.deepEqual([posts, uploads, confirms], [1, 1, 1]);

  // Delta-seconds Retry-After is honored on polling.
  reads = 0;
  mode = "delta";
  const startDelta = Date.now();
  const deltaOut = await client.waitForOutput(id, { kind: "thumbnail" }, { pollIntervalMs: 5, timeoutMs: 5_000 });
  assert.equal(deltaOut.state, "ready");
  assert.equal(reads, 2);
  assert.ok(Date.now() - startDelta >= 900);

  // HTTP-date Retry-After is honored on polling.
  reads = 0;
  mode = "date";
  const dateOut = await client.waitForOutput(id, { kind: "thumbnail" }, { pollIntervalMs: 5, timeoutMs: 5_000 });
  assert.equal(dateOut.state, "ready");
  assert.equal(reads, 2);

  // Retry-After exceeding remaining deadline still fails promptly at wait timeout.
  reads = 0;
  mode = "exceed";
  const startExceed = Date.now();
  await assert.rejects(
    client.waitForOutput(id, { kind: "thumbnail" }, { pollIntervalMs: 5, timeoutMs: 120 }),
    { code: "wait_timeout", details: { assetId: id } },
  );
  assert.equal(reads, 1);
  assert.ok(Date.now() - startExceed < 1_000);
});

test("exposes processing_capacity_exceeded without Retry-After and never retries upload writes", async t => {
  let uploads = 0;
  const client = await fixture(t, (req, res) => {
    if (req.method === "PUT" && req.url === `${path}/upload`) {
      uploads++;
      json(res, 429, {
        error: "processing_capacity_exceeded",
        message: "Project has reached its active video processing capacity limit",
      });
      return;
    }
    json(res, 404, { error: "not_found" });
  });

  await assert.rejects(
    client.uploadMedia(registration, { stream: Readable.from([Buffer.from("test")]), byteLength: 4 }),
    error => {
      assert.ok(error instanceof LumenError);
      assert.equal(error.code, "http_error");
      assert.equal(error.details.status, 429);
      assert.equal(error.details.apiCode, "processing_capacity_exceeded");
      assert.equal(error.details.retryAfterMs, undefined);
      return true;
    },
  );
  assert.equal(uploads, 1);
});
