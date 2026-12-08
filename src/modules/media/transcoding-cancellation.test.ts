import { it } from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, readFile, stat, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import type { Pool } from "pg";
import type { FFprobeService } from "./ffprobe.service.js";
import { AsyncSemaphore, TranscodingService } from "./transcoding.service.js";
import { JobLease, RetryProcessingError } from "../../workers/job-lease.js";
import { writeFakeFFmpeg } from "../../test/fake-ffmpeg.js";

const sourceProbe = {
  probe: async () => ({
    video: { width: 1280, height: 720 },
    durationSeconds: 1,
  }),
} as unknown as FFprobeService;

const input = {
  inputFilePath: "input.mp4",
  targetWidth: 640,
  targetHeight: 360,
  bitrateKbps: 800,
  hasAudio: false,
};

it("removes an aborted waiter without leaking permits or disturbing FIFO", async () => {
  const semaphore = new AsyncSemaphore(1);
  const release = await semaphore.acquire();
  const cancellation = new AbortController();
  const cancelled = semaphore.acquire(cancellation.signal);
  const next = semaphore.acquire();
  const rejected = assert.rejects(cancelled, /cancelled/);
  cancellation.abort(new Error("cancelled"));
  await rejected;
  assert.equal(semaphore.waitingCount, 1);
  release();
  const releaseNext = await next;
  assert.equal(semaphore.activeCount, 1);
  releaseNext();
  releaseNext();
  assert.equal(semaphore.activeCount, 0);
});

it("a pre-aborted request does not acquire a permit", async () => {
  const semaphore = new AsyncSemaphore(1);
  const cancellation = AbortSignal.abort(new Error("cancelled"));
  await assert.rejects(semaphore.acquire(cancellation), /cancelled/);
  assert.equal(semaphore.activeCount, 0);
});

it("renews ownership while waiting, then cancels queued transcoding on revocation", async () => {
  const semaphore = new AsyncSemaphore(1);
  const release = await semaphore.acquire();
  let renewals = 0;
  let revoked = false;
  const db = {
    query: async () => {
      renewals++;
      return { rowCount: revoked ? 0 : 1 };
    },
  } as unknown as Pool;
  const lease = new JobLease(db, "job", "token", 300, performance.now());
  const service = new TranscodingService({
    semaphore,
    videoEncoder: "libx264",
    ffprobeService: sourceProbe,
  });
  const work = service.transcodeVideo({
    ...input,
    outputFilePath: "never-created.tmp",
    signal: lease.signal,
  });
  const rejected = assert.rejects(work, RetryProcessingError);
  try {
    await sleep(700);
    assert.ok(renewals >= 3);
    assert.equal(semaphore.waitingCount, 1);
    assert.equal(lease.signal.aborted, false);
    revoked = true;
    await rejected;
    assert.equal(semaphore.waitingCount, 0);
    assert.equal(semaphore.activeCount, 1);
  } finally {
    lease.stop();
    release();
  }
});

it("cancellation terminates a running process, cleans its partial output, and releases the permit", async (t) => {
  const directory = await mkdtemp(join(tmpdir(), "lumen-cancel-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const outputFilePath = join(directory, "output.tmp");
  const fake = await writeFakeFFmpeg(
    directory,
    `import { writeFileSync } from 'node:fs';
// POSIX must escalate past SIGTERM; Windows terminates the process directly.
if (process.platform !== 'win32') process.on('SIGTERM', () => {});
writeFileSync(process.argv.at(-1)!, String(process.pid));
setTimeout(() => process.exit(2), 10000);
`,
  );
  const semaphore = new AsyncSemaphore(1);
  const controller = new AbortController();
  const service = new TranscodingService({
    ...fake.options,
    videoEncoder: "libx264",
    semaphore,
    ffprobeService: sourceProbe,
  });
  const work = service.transcodeVideo({
    ...input,
    outputFilePath,
    signal: controller.signal,
  });
  const rejected = assert.rejects(work, /ownership lost/);
  // Observe early rejection while waiting for the child's readiness file.
  void rejected.catch(() => {});
  let pid = 0;
  try {
    for (let attempt = 0; attempt < 100; attempt++) {
      try {
        pid = Number(await readFile(outputFilePath, "utf8"));
        if (pid > 0) break;
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      }
      await Promise.race([sleep(20), rejected]);
    }
    assert.ok(pid, "child started and wrote a partial output");
    const cancelledAt = performance.now();
    controller.abort(new Error("ownership lost"));
    await rejected;
    assert.ok(performance.now() - cancelledAt < 5000, "child did not exit on its own");
    await assert.rejects(stat(outputFilePath), { code: "ENOENT" });
    assert.equal(semaphore.activeCount, 0);
    assert.throws(() => process.kill(pid, 0), { code: "ESRCH" });
  } finally {
    controller.abort(new Error("test finished"));
    await rejected.catch(() => {});
  }
});
