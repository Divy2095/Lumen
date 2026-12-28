import assert from "node:assert/strict";
import { mkdtempDisposable, readFile, readdir, writeFile } from "node:fs/promises";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Readable, Writable } from "node:stream";
import { test, type TestContext } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { LumenClient } from "../dist/index.js";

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
