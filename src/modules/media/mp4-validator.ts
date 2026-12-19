import { Transform, type TransformCallback } from "node:stream";

/**
 * Recognized ISO/IEC 14496-12 MP4 major and compatible brand signatures.
 */
const RECOGNIZED_MP4_BRANDS = new Set([
  "isom", // MP4 Base Media v1
  "iso2", // MP4 Base Media v2
  "mp41", // MP4 v1
  "mp42", // MP4 v2
  "avc1", // Advanced Video Coding
  "M4V ", // Apple Video
  "M4A ", // Apple Audio
  "qt  ", // Apple QuickTime
  "dash", // MPEG-DASH
]);

export interface Mp4InspectResult {
  isMp4: boolean;
  brand?: string;
  bytesReceived: number;
}

const INSPECTION_BYTES = 64;
const MAJOR_BRAND_END = 12;
const COMPATIBLE_BRAND_START = 16;

function invalidContainer(message: string): Error {
  return Object.assign(new Error(message), { code: "ERR_INVALID_CONTAINER" });
}

export class Mp4StreamInspector extends Transform {
  private readonly headerBuffer = Buffer.alloc(INSPECTION_BYTES);
  private headerLength = 0;
  private headerChecked = false;
  private totalBytes = 0;
  private readonly maxBytes: number;

  constructor(maxBytes: number) {
    super();
    this.maxBytes = maxBytes;
  }

  override _transform(chunk: Buffer, _encoding: BufferEncoding, callback: TransformCallback): void {
    const bytesRemaining = this.maxBytes - this.totalBytes;
    this.totalBytes += chunk.length;

    if (!this.headerChecked) {
      this.headerLength += chunk.copy(
        this.headerBuffer, this.headerLength, 0,
        Math.min(chunk.length, bytesRemaining, INSPECTION_BYTES - this.headerLength),
      );
      const error = this.inspectHeader();
      if (error) return callback(error);
    }

    if (this.totalBytes > this.maxBytes) {
      return callback(Object.assign(
        new Error(`Payload size exceeded limit of ${this.maxBytes} bytes`),
        { code: "ERR_PAYLOAD_TOO_LARGE" },
      ));
    }

    this.push(chunk);
    callback();
  }

  private inspectHeader(): Error | undefined {
    if (this.headerLength < MAJOR_BRAND_END) return;
    if (this.headerBuffer.toString("ascii", 4, 8) !== "ftyp") {
      return invalidContainer("Invalid media container: missing required MP4 ftyp box");
    }
    const majorBrand = this.headerBuffer.toString("ascii", 8, MAJOR_BRAND_END);
    if (RECOGNIZED_MP4_BRANDS.has(majorBrand)) {
      this.headerChecked = true;
      return;
    }

    const searchEnd = Math.min(this.headerBuffer.readUInt32BE(0), INSPECTION_BYTES);
    const availableEnd = Math.min(searchEnd, this.headerLength);
    for (let offset = COMPATIBLE_BRAND_START; offset + 4 <= availableEnd; offset += 4) {
      if (RECOGNIZED_MP4_BRANDS.has(this.headerBuffer.toString("ascii", offset, offset + 4))) {
        this.headerChecked = true;
        return;
      }
    }
    if (this.headerLength >= searchEnd) return this.invalidBrand();
  }

  private invalidBrand(): Error {
    const brand = this.headerBuffer.toString("ascii", 8, MAJOR_BRAND_END);
    return invalidContainer(`Invalid MP4 brand: "${brand}" is not a recognized MP4 container brand`);
  }

  override _flush(callback: TransformCallback): void {
    if (!this.headerChecked) {
      return callback(this.headerLength >= MAJOR_BRAND_END
        ? this.invalidBrand()
        : invalidContainer("Invalid media container: file is too small to contain a valid MP4 header"));
    }
    callback();
  }

  getBytesReceived(): number {
    return this.totalBytes;
  }
}
