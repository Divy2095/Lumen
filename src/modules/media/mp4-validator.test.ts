import assert from "node:assert/strict";
import { Readable, Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { it } from "node:test";
import { Mp4StreamInspector } from "./mp4-validator.js";

function ftyp(major: string, compatible: string, size = 16 + compatible.length) {
  const header = Buffer.alloc(16 + compatible.length);
  header.writeUInt32BE(size);
  header.write("ftyp", 4);
  header.write(major, 8);
  header.write(compatible, 16);
  return header;
}

function partitions(bytes: Buffer): Buffer[][] {
  return [
    [bytes],
    ...Array.from({ length: bytes.length - 1 }, (_, i) => [
      bytes.subarray(0, i + 1), bytes.subarray(i + 1),
    ]),
    Array.from(bytes, (byte) => Buffer.from([byte])),
  ];
}

async function inspect(chunks: Buffer[], max = 100_000) {
  const inspector = new Mp4StreamInspector(max);
  const output: Buffer[] = [];
  await pipeline(Readable.from(chunks), inspector, new Writable({
    write(chunk: Buffer, _encoding, done) { output.push(chunk); done(); },
  }));
  return { bytes: Buffer.concat(output), received: inspector.getBytesReceived() };
}

it("accepts identical major and compatible brands at every header split and forwards all bytes", async () => {
  for (const header of [ftyp("isom", ""), ftyp("zzzz", "abcd".repeat(11) + "mp42")]) {
    for (const chunks of partitions(header)) {
      const body = Buffer.alloc(1000, 0xab);
      const result = await inspect([...chunks, body]);
      assert.deepEqual(result.bytes, Buffer.concat([header, body]));
      assert.equal(result.received, header.length + body.length);
    }
  }
  const largeFirstChunk = Buffer.concat([ftyp("zzzz", "mp42"), Buffer.alloc(65_536)]);
  assert.deepEqual((await inspect([largeFirstChunk])).bytes, largeFirstChunk);
});

it("rejects invalid and truncated headers consistently, including brands outside the inspection window", async () => {
  const wrongBox = ftyp("isom", "");
  wrongBox.write("moov", 4);
  for (const bytes of [
    wrongBox, Buffer.alloc(11), ftyp("zzzz", "none"),
    ftyp("zzzz", "isom").subarray(0, 19),
    ftyp("zzzz", "isom", 16),
    ftyp("zzzz", "abcd".repeat(12) + "isom"),
  ]) {
    let reference: string | undefined;
    for (const chunks of partitions(bytes)) {
      await assert.rejects(inspect(chunks), (error: NodeJS.ErrnoException) => {
        assert.equal(error.code, "ERR_INVALID_CONTAINER");
        reference ??= error.message;
        assert.equal(error.message, reference);
        return true;
      });
    }
  }
});

it("enforces the declared byte limit even when an oversized chunk contains a valid header", async () => {
  const bytes = ftyp("zzzz", "isom");
  for (const chunks of partitions(bytes))
    await assert.rejects(inspect(chunks, 19), { code: "ERR_PAYLOAD_TOO_LARGE" });
});
