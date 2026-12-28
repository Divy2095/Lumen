import { it, type TestContext } from "node:test";
import assert from "node:assert/strict";
import { copyFile, mkdtemp, readFile, rm, symlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { getAvailableH264Encoder } from "./transcoding.service.js";
import { writeFakeFFmpeg } from "../../test/fake-ffmpeg.js";

async function fixture(t: TestContext, body: string) {
  const directory = await mkdtemp(join(tmpdir(), "lumen-encoder-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const fake = await writeFakeFFmpeg(directory, body, "ffmpeg with spaces.ts");
  const { ffmpegPath, ffmpegArgsPrefix } = fake.options;
  return {
    ...fake,
    directory,
    detect: (timeoutMs?: number) =>
      getAvailableH264Encoder(ffmpegPath, timeoutMs, ffmpegArgsPrefix),
  };
}

for (const [encoders, expected] of [
  ["libopenh264 libx264", "libx264"],
  ["libopenh264", "libopenh264"],
  ["other_encoder", "h264"],
]) {
  it(`selects ${expected} with a fixture script path containing spaces`, async (t) => {
    const f = await fixture(
      t,
      `import { writeFileSync } from 'node:fs';
writeFileSync(process.argv[1] + '.args', JSON.stringify(process.argv.slice(2)));
console.log('${encoders}');`,
    );
    assert.equal(f.detect(), expected);
    assert.equal(await readFile(f.scriptPath + ".args", "utf8"), '["-encoders"]');
  });
}

it("treats spaces and shell metacharacters literally in the executable and its arguments", async (t) => {
  const directory = await mkdtemp(join(tmpdir(), "lumen-literal-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const f = await writeFakeFFmpeg(
    directory,
    "console.log('other_encoder');",
    "fixture ;& name.ts",
  );
  const executable = join(directory, "fake ffmpeg ;& name.exe");
  if (process.platform === "win32") {
    await copyFile(process.execPath, executable);
  } else {
    // The isolated runner mounts /tmp noexec. Resolve to the installed executable.
    await symlink(process.execPath, executable);
  }
  const { ffmpegPath, ffmpegArgsPrefix } = f.options;
  assert.equal(
    getAvailableH264Encoder(ffmpegPath, undefined, ffmpegArgsPrefix),
    "h264",
  );
  await f.write(`
if (process.argv[1] !== ${JSON.stringify(f.scriptPath)} ||
    process.argv.length !== 3 || process.argv[2] !== '-encoders') process.exit(9);
console.log('libopenh264');`);
  assert.equal(
    getAvailableH264Encoder(executable, undefined, ffmpegArgsPrefix),
    "libopenh264",
  );
});

it("isolates the cache by argument prefix and preserves an explicit environment override", async (t) => {
  const a = await fixture(t, "console.log('libx264');");
  const b = await fixture(t, "console.log('libopenh264');");
  const override = process.env.FFMPEG_VIDEO_ENCODER;
  try {
    assert.equal(a.detect(), "libx264");
    assert.equal(b.detect(), "libopenh264");
    await a.write("console.log('libopenh264');");
    assert.equal(a.detect(), "libx264");
    process.env.FFMPEG_VIDEO_ENCODER = "custom_encoder";
    assert.equal(b.detect(), "custom_encoder");
  } finally {
    if (override === undefined) delete process.env.FFMPEG_VIDEO_ENCODER;
    else process.env.FFMPEG_VIDEO_ENCODER = override;
  }
});

it("falls back on a missing executable, nonzero exit, and excessive stdout without poisoning retries", async (t) => {
  const f = await fixture(t, "process.exit(2);");
  assert.equal(getAvailableH264Encoder(join(f.directory, "missing")), "libx264");
  assert.equal(f.detect(), "libx264");
  await f.write("console.log('x'.repeat(2 * 1024 * 1024) + 'libopenh264');");
  assert.equal(f.detect(), "libx264");
  await f.write("console.log('libopenh264');");
  assert.equal(f.detect(), "libopenh264");
});

it("kills and reaps a hung detection process when its timeout expires", async (t) => {
  const f = await fixture(t, `import { writeFileSync } from 'node:fs';
if (process.platform !== 'win32') process.on('SIGTERM', () => {});
writeFileSync(process.argv[1] + '.pid', String(process.pid));
// Bound the fixture lifetime even if the detection deadline regresses.
setTimeout(() => process.exit(2), 5000);`);
  const started = performance.now();
  assert.equal(f.detect(500), "libx264");
  assert.ok(performance.now() - started < 3000);
  const pid = Number(await readFile(f.scriptPath + ".pid", "utf8"));
  assert.ok(Number.isSafeInteger(pid) && pid > 0);
  assert.throws(() => process.kill(pid, 0), { code: "ESRCH" });
});

it("invalid timeout values cannot disable the detection deadline", async () => {
  for (const timeout of [0, -1, NaN, Infinity]) {
    assert.throws(
      () => getAvailableH264Encoder("/unused-executable", timeout),
      /timeout/,
    );
  }
});
