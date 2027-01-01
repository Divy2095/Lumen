import { createWriteStream, openAsBlob, type WriteStream } from "node:fs";
import { link, mkdtemp, rm, rmdir } from "node:fs/promises";
import { dirname, join } from "node:path";
import { Readable, type Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { setTimeout as delay } from "node:timers/promises";
import type {
  ConfirmExportOutputInput, ConfirmExportOutputResult, MediaAsset, MediaExportInfo,
  MediaOutput, MediaRegistration, MediaUpload, OutputStatus, ProcessingMode,
  ProjectSettings, RegisterMediaInput, RenditionProfile, RequestOptions,
  TerminalOutputStatus, WaitOptions,
} from "./types.js";

export type * from "./types.js";

const profiles = new Set(["360p", "480p", "720p", "1080p"]);
const assetStates = new Set(["uploading", "ready", "failed", "deleting", "deleted"]);
const processingModes = new Set(["hosted", "export"]);
const exportStates = new Set(["pending", "available", "expired"]);
const transient = new Set([408, 429, 500, 502, 503, 504]);
const MAX_WAIT_MS = 2_147_483_647;
const uuid = /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i;

type ErrorDetails = { status?: number; apiCode?: string; assetId?: string; retryAfterMs?: number };

function parseRetryAfterMs(header: string | null): number | undefined {
  if (!header) return undefined;
  const trimmed = header.trim();
  if (!trimmed || trimmed.startsWith("-")) return undefined;
  if (/^\d+$/.test(trimmed)) {
    const seconds = Number(trimmed);
    if (!Number.isFinite(seconds)) return MAX_WAIT_MS;
    return Math.min(seconds * 1_000, MAX_WAIT_MS);
  }
  const parsed = Date.parse(trimmed);
  if (!Number.isFinite(parsed)) return undefined;
  return Math.min(Math.max(0, parsed - Date.now()), MAX_WAIT_MS);
}

export class LumenError extends Error {
  constructor(public readonly code: string, message: string, public readonly details: ErrorDetails = {}) {
    super(message);
    this.name = "LumenError";
  }
}

function invalidResponse(): LumenError {
  return new LumenError("invalid_response", "Lumen returned an unexpected response.");
}

function object(value: unknown): Record<string, unknown> {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw invalidResponse();
  return value as Record<string, unknown>;
}

function readNullableTimestamp(value: unknown): string | null {
  if (value === null) return null;
  if (typeof value === "string") return value;
  throw invalidResponse();
}

function readOutputIdentity(entry: Record<string, unknown>) {
  const extra: { output_id?: string; version?: number; confirmed_at?: string | null } = {};
  if (entry.output_id !== undefined) {
    if (typeof entry.output_id !== "string" || !uuid.test(entry.output_id)) throw invalidResponse();
    extra.output_id = entry.output_id;
  }
  if (entry.version !== undefined) {
    if (!Number.isSafeInteger(entry.version) || (entry.version as number) < 1) throw invalidResponse();
    extra.version = entry.version as number;
  }
  if (entry.confirmed_at !== undefined) {
    extra.confirmed_at = readNullableTimestamp(entry.confirmed_at);
  }
  return extra;
}

function readOutput(value: unknown): OutputStatus {
  const entry = object(value);
  switch (entry.state) {
    case "pending":
    case "unknown": return { state: entry.state };
    case "ready":
      if (typeof entry.url === "string") return { state: "ready", url: entry.url, ...readOutputIdentity(entry) };
      break;
    case "expired":
      if (typeof entry.reason === "string") return { state: "expired", reason: entry.reason, ...readOutputIdentity(entry) };
      break;
    case "failed":
    case "skipped":
      if (typeof entry.reason === "string") return { state: entry.state, reason: entry.reason };
      break;
  }
  throw invalidResponse();
}

function readExportInfo(value: unknown): MediaExportInfo {
  const info = object(value);
  if (typeof info.state !== "string" || !exportStates.has(info.state)) throw invalidResponse();
  return {
    state: info.state as MediaExportInfo["state"],
    settled_at: readNullableTimestamp(info.settled_at),
    expires_at: readNullableTimestamp(info.expires_at),
    expired_at: readNullableTimestamp(info.expired_at),
    original_deleted_at: readNullableTimestamp(info.original_deleted_at),
    outputs_deleted_at: readNullableTimestamp(info.outputs_deleted_at),
  };
}

function readProjectSettings(value: unknown): ProjectSettings {
  const project = object(value);
  if (typeof project.id !== "string" || !uuid.test(project.id) ||
    typeof project.name !== "string" || typeof project.status !== "string" ||
    typeof project.processing_mode !== "string" || !processingModes.has(project.processing_mode)) {
    throw invalidResponse();
  }
  return {
    id: project.id,
    name: project.name,
    status: project.status,
    processing_mode: project.processing_mode as ProcessingMode,
  };
}

function readAsset(value: unknown, expectedId?: string): MediaAsset {
  const asset = object(value);
  if (typeof asset.id !== "string" || !uuid.test(asset.id) || (expectedId && asset.id !== expectedId) ||
    typeof asset.status !== "string" || !assetStates.has(asset.status) ||
    typeof asset.project_id !== "string" || typeof asset.original_filename !== "string" ||
    typeof asset.mime_type !== "string" || typeof asset.created_at !== "string" ||
    !Number.isSafeInteger(asset.file_size_bytes) || !Number.isSafeInteger(asset.uploaded_bytes)) throw invalidResponse();

  if (asset.processing_mode !== undefined) {
    if (typeof asset.processing_mode !== "string" || !processingModes.has(asset.processing_mode)) {
      throw invalidResponse();
    }
  }
  if (asset.export !== undefined) {
    asset.export = readExportInfo(asset.export);
  }
  if (asset.output_status !== undefined) {
    const outputs = object(asset.output_status);
    if (!Array.isArray(outputs.renditions)) throw invalidResponse();
    const seen = new Set<string>();
    const renditions = outputs.renditions.map(value => {
      const { profile } = object(value);
      if (typeof profile !== "string" || !profiles.has(profile) || seen.has(profile)) throw invalidResponse();
      seen.add(profile);
      return { ...readOutput(value), profile: profile as RenditionProfile };
    });
    asset.output_status = { thumbnail: readOutput(outputs.thumbnail), renditions };
  }
  return asset as unknown as MediaAsset;
}

function assetPath(id: string): string {
  if (typeof id !== "string" || !uuid.test(id)) throw new LumenError("invalid_asset_id", "Provide a valid Lumen asset ID.");
  return `/v1/media/${id}`;
}

function profilePath(profile: RenditionProfile): string {
  if (!profiles.has(profile)) throw new LumenError("invalid_profile", "Choose a supported rendition profile.");
  return `/renditions/${profile}`;
}

function uncertain(id: string | null): LumenError {
  return id === null
    ? new LumenError("outcome_unknown", "Registration was not confirmed. Check for the asset before registering again.")
    : new LumenError("outcome_unknown", "Upload was not confirmed. Check the existing asset before uploading again.", { assetId: id });
}

export class LumenClient {
  #baseUrl: string;
  #apiKey: string;

  constructor(options: { baseUrl: string; apiKey: string }) {
    const url = URL.parse(options.baseUrl);
    if (!url || !["http:", "https:"].includes(url.protocol) || url.username || url.password || url.search || url.hash) {
      throw new LumenError("invalid_base_url", "Provide an HTTP(S) Lumen base URL without credentials, a query, or a fragment.");
    }
    if (typeof options.apiKey !== "string" || !/^[\x21-\x7e]+$/.test(options.apiKey)) {
      throw new LumenError("invalid_key", "Provide a Lumen project API key.");
    }
    this.#baseUrl = url.href.replace(/\/+$/, "");
    this.#apiKey = options.apiKey;
  }

  async getProject({ signal }: RequestOptions = {}): Promise<ProjectSettings> {
    const response = await this.#request("/v1/project", {}, signal);
    try {
      return readProjectSettings(await response.json());
    } catch (error) {
      if (signal?.aborted) throw new LumenError("cancelled", "The project read was cancelled.");
      if (error instanceof TypeError) throw new LumenError("transport_error", "The Lumen project response was interrupted.");
      throw invalidResponse();
    }
  }

  async confirmExportOutput(
    id: string,
    input: ConfirmExportOutputInput,
    { signal }: RequestOptions = {},
  ): Promise<ConfirmExportOutputResult> {
    const path = `${assetPath(id)}/export/confirm`;
    if (!input || typeof input.output_id !== "string" || !uuid.test(input.output_id)) {
      throw new LumenError("invalid_output_id", "Provide a valid Lumen output ID.");
    }
    if (!Number.isSafeInteger(input.version) || input.version < 1) {
      throw new LumenError("invalid_output_version", "Provide a positive integer output version.");
    }
    const response = await this.#request(path, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ output_id: input.output_id, version: input.version }),
    }, signal, id, this.#apiKey, false);
    try {
      if (response.status !== 200) {
        await response.body?.cancel();
        throw invalidResponse();
      }
      const value = object(await response.json());
      if (value.asset_id !== id || value.output_id !== input.output_id ||
        value.version !== input.version ||
        (value.output_type !== "thumbnail" && value.output_type !== "rendition") ||
        typeof value.logical_key !== "string" || typeof value.confirmed_at !== "string") {
        throw invalidResponse();
      }
      return {
        asset_id: value.asset_id,
        output_id: value.output_id,
        version: value.version,
        output_type: value.output_type,
        logical_key: value.logical_key,
        confirmed_at: value.confirmed_at,
        expires_at: readNullableTimestamp(value.expires_at ?? null),
      };
    } catch (error) {
      if (error instanceof LumenError) throw error;
      throw uncertain(id);
    }
  }

  async registerMedia(input: RegisterMediaInput, { signal }: RequestOptions = {}): Promise<MediaRegistration> {
    const response = await this.#request("/v1/media", {
      method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(input),
    }, signal, null);
    try {
      if (response.status !== 201) {
        await response.body?.cancel();
        throw invalidResponse();
      }
      const value = object(await response.json());
      const asset = readAsset(value);
      if (value.upload_url !== `${assetPath(asset.id)}/upload` || typeof value.upload_token !== "string" ||
        !/^[\x21-\x7e]+$/.test(value.upload_token) || typeof value.upload_expires_at !== "string") throw invalidResponse();
      return { ...asset, upload_token: value.upload_token, upload_url: value.upload_url, upload_expires_at: value.upload_expires_at };
    } catch {
      throw uncertain(null);
    }
  }

  async uploadMedia(registration: MediaRegistration, input: MediaUpload, { signal }: RequestOptions = {}): Promise<MediaAsset> {
    const path = `${assetPath(registration.id)}/upload`;
    if (signal?.aborted) throw new LumenError("cancelled", "The request was cancelled before it was sent.");
    if (registration.upload_url !== path || typeof registration.upload_token !== "string" ||
      !/^[\x21-\x7e]+$/.test(registration.upload_token)) throw invalidResponse();
    const source = typeof input === "string" ? await openAsBlob(input) : input;
    const size = source instanceof Blob ? source.size : source.byteLength;
    if (!Number.isSafeInteger(size) || size <= 0 || size !== registration.file_size_bytes) {
      throw new LumenError("invalid_upload_length", "Upload bytes must match the registered size.", { assetId: registration.id });
    }
    const body = source instanceof Blob ? source : Readable.toWeb(source.stream);
    const request: RequestInit & { duplex: "half" } = {
      method: "PUT",
      headers: { "Content-Type": "video/mp4", "Content-Length": String(size) },
      body,
      duplex: "half",
    };
    const response = await this.#request(path, request, signal, registration.id, registration.upload_token);
    try {
      if (response.status !== 200) {
        await response.body?.cancel();
        throw invalidResponse();
      }
      return readAsset(await response.json(), registration.id);
    } catch {
      throw uncertain(registration.id);
    }
  }

  async getMedia(id: string, { signal }: RequestOptions = {}): Promise<MediaAsset> {
    const response = await this.#request(assetPath(id), {}, signal);
    try {
      return readAsset(await response.json(), id);
    } catch (error) {
      if (signal?.aborted) throw new LumenError("cancelled", "The status read was cancelled.");
      if (error instanceof TypeError) throw new LumenError("transport_error", "The Lumen status response was interrupted.");
      throw invalidResponse();
    }
  }

  async waitForOutput(id: string, output: MediaOutput, options: WaitOptions = {}): Promise<TerminalOutputStatus> {
    assetPath(id);
    if (output.kind === "rendition") profilePath(output.profile);
    const { timeoutMs = 180_000, pollIntervalMs = 1_000, signal } = options;
    if (![timeoutMs, pollIntervalMs].every(value => Number.isInteger(value) && value > 0 && value <= 2_147_483_647)) {
      throw new LumenError("invalid_wait_options", "Provide positive polling and timeout values in milliseconds.");
    }
    const timeout = AbortSignal.timeout(timeoutMs);
    const combined = signal ? AbortSignal.any([signal, timeout]) : timeout;
    let retryDelay = Math.min(pollIntervalMs, 5_000);
    try {
      while (true) {
        let wait = pollIntervalMs;
        try {
          const asset = await this.getMedia(id, { signal: combined });
          if (!asset.output_status) throw new LumenError("unsupported_backend", "This Lumen backend does not expose output status.");
          const result = output.kind === "thumbnail" ? asset.output_status.thumbnail
            : asset.output_status.renditions.find(entry => entry.profile === output.profile);
          if (!result) throw new LumenError("output_not_requested", "This rendition profile was not requested.", { assetId: id });
          if (combined.aborted) combined.throwIfAborted();
          if (result.state !== "pending") return result;
          retryDelay = Math.min(pollIntervalMs, 5_000);
        } catch (error) {
          if (!(error instanceof LumenError) || (error.code !== "transport_error" && !transient.has(error.details.status ?? 0))) throw error;
          const retryAfterMs = error.details.status === 429 || error.details.status === 503
            ? error.details.retryAfterMs
            : undefined;
          wait = retryAfterMs !== undefined ? Math.max(retryDelay, retryAfterMs) : retryDelay;
          retryDelay = Math.min(retryDelay * 2, 5_000);
        }
        await delay(wait, undefined, { signal: combined });
      }
    } catch (error) {
      if (signal?.aborted) throw new LumenError("cancelled", "Waiting for the output was cancelled.", { assetId: id });
      if (timeout.aborted) throw new LumenError("wait_timeout", "The output wait expired. Check the same asset again later.", { assetId: id });
      throw error;
    }
  }

  downloadThumbnail(id: string, destination: string | Writable, options: RequestOptions = {}): Promise<void> {
    return this.#download(`${assetPath(id)}/thumbnail`, "image/jpeg", destination, options.signal);
  }

  downloadRendition(id: string, profile: RenditionProfile, destination: string | Writable, options: RequestOptions = {}): Promise<void> {
    return this.#download(`${assetPath(id)}${profilePath(profile)}`, "video/mp4", destination, options.signal);
  }

  async #download(path: string, mimeType: string, destination: string | Writable, signal?: AbortSignal): Promise<void> {
    const response = await this.#request(path, { headers: { Accept: mimeType } }, signal);
    const body = response.body;
    let directory: string | undefined;
    let source: Readable | undefined;
    let file: WriteStream | undefined;
    let failed = false;
    try {
      if (response.status !== 200 || !body || response.headers.get("content-type")?.split(";")[0] !== mimeType) throw invalidResponse();
      signal?.throwIfAborted();
      const options = signal ? { signal } : {};
      if (typeof destination === "string") {
        directory = await mkdtemp(join(dirname(destination), ".lumen-download-"));
        const staged = join(directory, "output");
        signal?.throwIfAborted();
        source = Readable.fromWeb(body);
        file = createWriteStream(staged, { flags: "wx" });
        await pipeline(source, file, options);
        signal?.throwIfAborted();
        await link(staged, destination);
      } else {
        source = Readable.fromWeb(body);
        await pipeline(source, destination, options);
      }
    } catch (error) {
      failed = true;
      throw error;
    } finally {
      if (source && !source.destroyed) source.destroy();
      if (body && !body.locked) await body.cancel().catch(() => {});
      if (file) {
        const stream = file;
        if (!stream.destroyed) stream.destroy();
        if (!stream.closed) await new Promise<void>(resolve => stream.once("close", resolve));
      }
      if (directory) {
        const dir = directory;
        const staged = join(dir, "output");
        const cleanup = async () => {
          await rm(staged, { force: true });
          await rmdir(dir);
        };
        if (failed) await cleanup().catch(() => {});
        else await cleanup();
      }
    }
  }

  async #request(
    path: string,
    init: RequestInit,
    signal?: AbortSignal,
    write?: string | null,
    credential = this.#apiKey,
    conflictIsUncertain = true,
  ): Promise<Response> {
    if (signal?.aborted) throw new LumenError("cancelled", "The request was cancelled before it was sent.");
    const headers = new Headers(init.headers);
    headers.set("Authorization", `Bearer ${credential}`);
    let response: Response;
    try {
      response = await fetch(this.#baseUrl + path, { ...init, headers, redirect: "manual", ...(signal ? { signal } : {}) });
    } catch {
      if (write !== undefined) throw uncertain(write);
      if (signal?.aborted) throw new LumenError("cancelled", "The request was cancelled.");
      throw new LumenError("transport_error", "Could not reach Lumen.");
    }
    if (response.ok) return response;

    if (
      write !== undefined &&
      (response.status >= 500 ||
        response.status === 408 ||
        (conflictIsUncertain && write !== null && response.status === 409))
    ) {
      await response.body?.cancel().catch(() => {});
      throw uncertain(write);
    }
    const details: ErrorDetails = { status: response.status };
    if (response.status === 429 || response.status === 503) {
      const retryAfterMs = parseRetryAfterMs(response.headers.get("retry-after"));
      if (retryAfterMs !== undefined) details.retryAfterMs = retryAfterMs;
    }
    try {
      const { error } = object(await response.json());
      if (typeof error === "string" && /^[a-z][a-z0-9_]{0,63}$/.test(error)) details.apiCode = error;
    } catch { /* The HTTP status is still available. */ }
    throw new LumenError("http_error", `Lumen returned HTTP ${response.status}.`, details);
  }
}
