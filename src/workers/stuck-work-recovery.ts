import { randomUUID } from "node:crypto";
import type { Client, PoolClient } from "pg";
import { integerInRange } from "../config/media-processing.js";
import { createRedisConnection, getRedisConfig } from "../config/redis.js";
import { ProvisioningError, validateId } from "../modules/auth/provisioning.service.js";
import {
  processingPayload,
  type OutboxEventRow,
} from "./outbox-publisher.js";
import {
  createMediaQueue,
  MEDIA_PROCESSING_QUEUE,
} from "./queue.js";

export const MAX_JOB_ATTEMPTS = 3;
export const DEFAULT_RECOVERY_REPORT_LIMIT = 50;
export const MAX_RECOVERY_REPORT_LIMIT = 200;
export const MAX_REDISPATCH_BATCH_SIZE = 20;
export const DEFAULT_REDIS_INSPECT_TIMEOUT_MS = 2_000;
export const MAX_REDIS_INSPECT_TIMEOUT_MS = 10_000;

const ALLOWED_OUTBOX_PAYLOAD_KEYS = new Set([
  "jobId",
  "projectId",
  "mediaAssetId",
  "operation",
  "parameters",
]);

const LIVE_BULLMQ_STATES = new Set([
  "waiting",
  "delayed",
  "prioritized",
  "active",
  "waiting-children",
]);

const TERMINAL_BULLMQ_STATES = new Set(["completed", "failed"]);

export type RecoveryRedisErrorCode =
  | "timeout"
  | "auth_failed"
  | "connection_failed"
  | "command_failed"
  | "unavailable";

export type DeliveryObservation =
  | {
      queueJobId: string;
      observed: "present";
      state: "waiting" | "delayed" | "prioritized" | "active" | "waiting-children";
    }
  | {
      queueJobId: string;
      observed: "missing";
      state: "unknown";
    }
  | {
      queueJobId: string;
      observed: "terminal_retained";
      state: "completed" | "failed";
    }
  | {
      queueJobId: string;
      observed: "dangling_record";
      state: "unknown";
    }
  | {
      queueJobId: string;
      observed: "unknown";
      state: null;
      errorCode: RecoveryRedisErrorCode;
    }
  | {
      queueJobId: string | null;
      observed: "not_checked";
      state: null;
    };

export type RecoveryClassification =
  | "pending_publisher"
  | "live_delivery"
  | "confirmed_missing_delivery"
  | "valid_lease"
  | "exhausted"
  | "terminal"
  | "ambiguous"
  | "redis_unavailable"
  | "not_found";

export type RecoveryReasonCode =
  | "missing_bullmq_delivery"
  | "bullmq_delivery_live"
  | "bullmq_terminal_entry_retained"
  | "bullmq_dangling_record"
  | "redis_unavailable"
  | "outbox_pending_publish"
  | "outbox_deferred"
  | "outbox_leased"
  | "missing_outbox_event"
  | "multiple_outbox_events"
  | "outbox_payload_invalid"
  | "outbox_payload_mismatch"
  | "expired_worker_lease"
  | "missing_lease_expiry"
  | "valid_worker_lease"
  | "attempt_budget_exhausted"
  | "job_terminal"
  | "asset_not_ready"
  | "output_already_recorded"
  | "completed_attempt_recorded"
  | "job_not_found";

export interface OutboxSnapshotRow extends OutboxEventRow {
  published_at: Date | string | null;
  locked_by: string | null;
  locked_until: Date | string | null;
  available_at: Date | string | null;
  last_error: string | null;
}

export interface JobRecoveryRecord {
  id: string;
  project_id: string;
  media_asset_id: string;
  operation: string;
  parameters: unknown;
  status: string;
  current_attempt_number: number;
  lease_expires_at: Date | string | null;
  created_at: Date | string;
  asset_status: string;
  has_output: boolean;
  has_completed_attempt: boolean;
  outbox_events: OutboxSnapshotRow[];
}

export interface RecoveryCandidateReport {
  jobId: string;
  projectId: string | null;
  mediaAssetId: string | null;
  operation: string | null;
  classification: RecoveryClassification;
  eligible: boolean;
  reasons: RecoveryReasonCode[];
  delivery: DeliveryObservation;
  context: {
    /** Informational age since job creation; never used to determine eligibility. */
    queueAgeMs: number | null;
    jobStatus: string | null;
    assetStatus: string | null;
    currentAttemptNumber: number | null;
    maxAttempts: typeof MAX_JOB_ATTEMPTS;
    leaseExpiresAt: string | null;
    leaseExpired: boolean;
    outboxEventId: string | null;
    outboxPublishedAt: string | null;
    outboxLockedUntil: string | null;
    outboxAvailableAt: string | null;
    outboxAttemptsCount: number | null;
  };
}

export interface ExpiredUploadClaimsPointer {
  count: number;
  truncated: boolean;
  sample: Array<{
    projectId: string;
    assetId: string;
    claimId: string;
    deadlineAt: string;
  }>;
  recoveryCommand: string;
  expirationCommand: string;
}

export interface RecoveryReportSummary {
  total: number;
  eligible: number;
  expiredWorkerLeases: number;
  ambiguous: number;
  redisUnavailable: number;
  byClassification: Record<RecoveryClassification, number>;
}

export interface RecoveryReport {
  mode: "report" | "preview";
  asOf: string;
  projectId: string | null;
  limit: number | null;
  truncated: boolean;
  redis: {
    status: "ok" | "unavailable" | "not_checked";
    errorCode?: RecoveryRedisErrorCode;
  };
  summary: RecoveryReportSummary;
  jobs: RecoveryCandidateReport[];
  expiredUploadClaims: ExpiredUploadClaimsPointer | null;
}

export interface RecoveryReportSelection {
  projectId?: string;
  jobIds?: string[];
  limit?: number;
}

export interface JobRedispatchSelection {
  projectId: string;
  jobIds: string[];
}

export type RedispatchOutcome =
  | "redispatched"
  | "busy_or_changed"
  | "not_committed"
  | "outcome_unknown"
  | "not_attempted"
  | Exclude<RecoveryClassification, "confirmed_missing_delivery">;

export interface JobRedispatchResult {
  job_id: string;
  event_id?: string;
  queue_job_id?: string;
  operation_id?: string;
  outcome: RedispatchOutcome;
  reasons: RecoveryReasonCode[];
}

export interface RecoveryDbSession {
  db: Pick<Client, "query"> | Pick<PoolClient, "query">;
  verifyTarget(): Promise<void>;
  close(): Promise<void>;
}

export interface BullMqDeliveryInspector {
  ping(): Promise<{ ok: true } | { ok: false; errorCode: RecoveryRedisErrorCode }>;
  inspect(queueJobId: string): Promise<DeliveryObservation>;
  close(): Promise<void>;
}

export interface DeliveryQueueReader {
  waitUntilReady?(): Promise<unknown>;
  getJobState(jobId: string): Promise<string>;
  getJob(jobId: string): Promise<unknown>;
}

export interface BullMqDeliveryInspectorOptions {
  queueName?: string;
  timeoutMs?: number;
  clientFactory?: () => {
    status: string;
    connect(): Promise<unknown>;
    ping(): Promise<string>;
    disconnect(): void;
  };
  queueFactory?: (client: unknown, queueName: string) => DeliveryQueueReader & {
    on?(event: "error", listener: (error: unknown) => void): void;
    close(): Promise<void>;
  };
}

export function deterministicOutboxJobId(eventId: string): string {
  return `outbox-${eventId}`;
}

export function parseRecoveryReportSelection(input: {
  projectId?: string | undefined;
  jobIds?: string[] | undefined;
  limit?: string | undefined;
}): RecoveryReportSelection {
  const projectId =
    input.projectId !== undefined ? validateId(input.projectId) : undefined;
  const rawJobIds = input.jobIds ?? [];
  if (rawJobIds.length > 0) {
    if (!projectId) {
      throw new ProvisioningError("RECOVERY_PROJECT_REQUIRED");
    }
    if (input.limit !== undefined) {
      throw new ProvisioningError("INVALID_ARGUMENTS");
    }
    if (rawJobIds.length > MAX_REDISPATCH_BATCH_SIZE) {
      throw new ProvisioningError("INVALID_JOB_RECOVERY_BATCH");
    }
    const jobIds = dedupeValidatedJobIds(rawJobIds);
    return { projectId, jobIds };
  }

  const limit =
    input.limit === undefined ? DEFAULT_RECOVERY_REPORT_LIMIT : Number(input.limit);
  if (
    (input.limit !== undefined && !/^\d{1,3}$/.test(input.limit)) ||
    !Number.isInteger(limit) ||
    limit < 1 ||
    limit > MAX_RECOVERY_REPORT_LIMIT
  ) {
    throw new ProvisioningError("INVALID_RECOVERY_REPORT_LIMIT");
  }
  return {
    ...(projectId !== undefined ? { projectId } : {}),
    limit,
  };
}

export function parseJobRedispatchSelection(
  rawProjectId: string,
  rawJobIds: string[],
): JobRedispatchSelection {
  const projectId = validateId(rawProjectId);
  if (rawJobIds.length < 1 || rawJobIds.length > MAX_REDISPATCH_BATCH_SIZE) {
    throw new ProvisioningError("INVALID_JOB_RECOVERY_BATCH");
  }
  return { projectId, jobIds: dedupeValidatedJobIds(rawJobIds) };
}

function dedupeValidatedJobIds(rawJobIds: string[]): string[] {
  const seen = new Set<string>();
  return rawJobIds.map((raw) => {
    const id = validateId(raw);
    if (seen.has(id)) {
      throw new ProvisioningError("DUPLICATE_JOB_ID");
    }
    seen.add(id);
    return id;
  });
}

function toTimestampMs(value: Date | string | null | undefined): number | null {
  if (value === null || value === undefined) return null;
  if (value instanceof Date) {
    const ms = value.getTime();
    return Number.isFinite(ms) ? ms : null;
  }
  const ms = Date.parse(value);
  return Number.isFinite(ms) ? ms : null;
}

function toIsoString(value: Date | string | null | undefined): string | null {
  const ms = toTimestampMs(value);
  return ms === null ? null : new Date(ms).toISOString();
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function canonicalJsonEqual(left: unknown, right: unknown): boolean {
  if (left === right) return true;
  if (typeof left === "number" && typeof right === "number") {
    return Number.isFinite(left) && Number.isFinite(right) && left === right;
  }
  if (Array.isArray(left) && Array.isArray(right)) {
    return (
      left.length === right.length &&
      left.every((item, index) => canonicalJsonEqual(item, right[index]))
    );
  }
  if (isPlainObject(left) && isPlainObject(right)) {
    const leftKeys = Object.keys(left).sort();
    const rightKeys = Object.keys(right).sort();
    if (leftKeys.length !== rightKeys.length) return false;
    return leftKeys.every(
      (key, index) =>
        key === rightKeys[index] && canonicalJsonEqual(left[key], right[key]),
    );
  }
  return false;
}

function parseRawObject(value: unknown): Record<string, unknown> | null {
  let parsed = value;
  if (typeof parsed === "string") {
    try {
      parsed = JSON.parse(parsed);
    } catch {
      return null;
    }
  }
  return isPlainObject(parsed) ? parsed : null;
}

function validateCanonicalOutboxEvent(
  job: JobRecoveryRecord,
  event: OutboxSnapshotRow,
): "ok" | "invalid" | "mismatch" {
  if (
    event.aggregate_type !== "processing_job" ||
    event.event_type !== "processing_job.created" ||
    event.aggregate_id.toLowerCase() !== job.id.toLowerCase()
  ) {
    return "mismatch";
  }

  const rawPayload = parseRawObject(event.payload);
  if (!rawPayload) return "invalid";
  for (const key of Object.keys(rawPayload)) {
    if (!ALLOWED_OUTBOX_PAYLOAD_KEYS.has(key)) return "mismatch";
  }

  const payload = processingPayload(event);
  if (!payload) return "invalid";

  if (
    payload.jobId.toLowerCase() !== job.id.toLowerCase() ||
    payload.projectId.toLowerCase() !== job.project_id.toLowerCase() ||
    payload.mediaAssetId.toLowerCase() !== job.media_asset_id.toLowerCase() ||
    payload.operation !== job.operation
  ) {
    return "mismatch";
  }

  const jobParams =
    job.parameters === null || job.parameters === undefined ? {} : job.parameters;
  if (!isPlainObject(jobParams)) return "mismatch";
  const eventParams = payload.parameters ?? {};
  if (!canonicalJsonEqual(eventParams, jobParams)) {
    return "mismatch";
  }
  return "ok";
}

function notCheckedDelivery(queueJobId: string | null): DeliveryObservation {
  return { queueJobId, observed: "not_checked", state: null };
}

function emptyClassificationCounts(): Record<RecoveryClassification, number> {
  return {
    pending_publisher: 0,
    live_delivery: 0,
    confirmed_missing_delivery: 0,
    valid_lease: 0,
    exhausted: 0,
    terminal: 0,
    ambiguous: 0,
    redis_unavailable: 0,
    not_found: 0,
  };
}

function evaluateDurablePreconditions(
  job: JobRecoveryRecord,
  checkedAtMs: number,
): {
  terminal: boolean;
  exhausted: boolean;
  validLease: boolean;
  leaseExpired: boolean;
  missingLeaseExpiry: boolean;
  pendingPublisher: boolean;
  singleEvent: OutboxSnapshotRow | null;
  queueJobId: string | null;
  ambiguityReasons: RecoveryReasonCode[];
  reasons: RecoveryReasonCode[];
} {
  const reasons: RecoveryReasonCode[] = [];
  const ambiguityReasons: RecoveryReasonCode[] = [];

  const leaseExpiresMs = toTimestampMs(job.lease_expires_at);
  const isProcessing = job.status === "processing";
  const missingLeaseExpiry = isProcessing && leaseExpiresMs === null;
  const validLease =
    isProcessing && leaseExpiresMs !== null && leaseExpiresMs >= checkedAtMs;
  const leaseExpired =
    isProcessing && leaseExpiresMs !== null && leaseExpiresMs < checkedAtMs;

  if (validLease) reasons.push("valid_worker_lease");
  if (leaseExpired) reasons.push("expired_worker_lease");
  if (missingLeaseExpiry) {
    reasons.push("missing_lease_expiry");
    ambiguityReasons.push("missing_lease_expiry");
  }

  const terminal =
    job.status === "completed" ||
    job.status === "failed" ||
    job.status === "cancelled";
  if (terminal) reasons.push("job_terminal");

  const exhausted = job.current_attempt_number >= MAX_JOB_ATTEMPTS;
  if (!terminal && exhausted) reasons.push("attempt_budget_exhausted");

  if (!terminal && job.asset_status !== "ready") {
    reasons.push("asset_not_ready");
    ambiguityReasons.push("asset_not_ready");
  }
  if (!terminal && job.has_output) {
    reasons.push("output_already_recorded");
    ambiguityReasons.push("output_already_recorded");
  }
  if (!terminal && job.has_completed_attempt) {
    reasons.push("completed_attempt_recorded");
    ambiguityReasons.push("completed_attempt_recorded");
  }

  let singleEvent: OutboxSnapshotRow | null = null;
  let queueJobId: string | null = null;
  let pendingPublisher = false;

  if (job.outbox_events.length === 0) {
    if (!terminal) {
      reasons.push("missing_outbox_event");
      ambiguityReasons.push("missing_outbox_event");
    }
  } else if (job.outbox_events.length > 1) {
    if (!terminal) {
      reasons.push("multiple_outbox_events");
      ambiguityReasons.push("multiple_outbox_events");
    }
  } else {
    singleEvent = job.outbox_events[0]!;
    queueJobId = deterministicOutboxJobId(singleEvent.id);
    if (!terminal) {
      const payloadStatus = validateCanonicalOutboxEvent(job, singleEvent);
      if (payloadStatus === "invalid") {
        reasons.push("outbox_payload_invalid");
        ambiguityReasons.push("outbox_payload_invalid");
      } else if (payloadStatus === "mismatch") {
        reasons.push("outbox_payload_mismatch");
        ambiguityReasons.push("outbox_payload_mismatch");
      } else {
        const publishedMs = toTimestampMs(singleEvent.published_at);
        const lockedUntilMs = toTimestampMs(singleEvent.locked_until);
        const availableMs = toTimestampMs(singleEvent.available_at);
        if (publishedMs === null) {
          pendingPublisher = true;
          if (lockedUntilMs !== null && lockedUntilMs >= checkedAtMs) {
            reasons.push("outbox_leased");
          } else {
            reasons.push("outbox_pending_publish");
          }
          if (availableMs !== null && availableMs > checkedAtMs) {
            reasons.push("outbox_deferred");
          }
        } else if (lockedUntilMs !== null && lockedUntilMs >= checkedAtMs) {
          reasons.push("outbox_leased");
          ambiguityReasons.push("outbox_leased");
        }
      }
    }
  }

  return {
    terminal,
    exhausted,
    validLease,
    leaseExpired,
    missingLeaseExpiry,
    pendingPublisher,
    singleEvent,
    queueJobId,
    ambiguityReasons,
    reasons,
  };
}

/**
 * Pure recovery policy for one processing job.
 * Queue age is attached for operator context only and NEVER gates eligibility.
 */
export function classifyRecoveryCandidate(
  job: JobRecoveryRecord,
  delivery: DeliveryObservation,
  checkedAt: Date | string,
): RecoveryCandidateReport {
  const checkedAtMs = toTimestampMs(checkedAt) ?? Date.now();
  const createdMs = toTimestampMs(job.created_at);
  const queueAgeMs =
    createdMs === null ? null : Math.max(0, Math.round(checkedAtMs - createdMs));

  const durable = evaluateDurablePreconditions(job, checkedAtMs);
  const reasons = [...durable.reasons];
  let classification: RecoveryClassification;

  if (durable.terminal) {
    classification = "terminal";
  } else if (durable.validLease) {
    classification = "valid_lease";
  } else if (durable.exhausted) {
    classification = "exhausted";
  } else if (durable.ambiguityReasons.length > 0) {
    classification = "ambiguous";
  } else if (durable.pendingPublisher) {
    classification = "pending_publisher";
  } else if (delivery.observed === "present") {
    reasons.push("bullmq_delivery_live");
    classification = "live_delivery";
  } else if (delivery.observed === "terminal_retained") {
    reasons.push("bullmq_terminal_entry_retained");
    classification = "ambiguous";
  } else if (delivery.observed === "dangling_record") {
    reasons.push("bullmq_dangling_record");
    classification = "ambiguous";
  } else if (delivery.observed === "missing") {
    reasons.push("missing_bullmq_delivery");
    classification = "confirmed_missing_delivery";
  } else {
    reasons.push("redis_unavailable");
    classification = "redis_unavailable";
  }

  const singleEvent = durable.singleEvent;
  return {
    jobId: job.id,
    projectId: job.project_id,
    mediaAssetId: job.media_asset_id,
    operation: job.operation,
    classification,
    eligible: classification === "confirmed_missing_delivery",
    reasons,
    delivery,
    context: {
      queueAgeMs,
      jobStatus: job.status,
      assetStatus: job.asset_status,
      currentAttemptNumber: job.current_attempt_number,
      maxAttempts: MAX_JOB_ATTEMPTS,
      leaseExpiresAt: toIsoString(job.lease_expires_at),
      leaseExpired: durable.leaseExpired || durable.missingLeaseExpiry,
      outboxEventId: singleEvent?.id ?? null,
      outboxPublishedAt: toIsoString(singleEvent?.published_at),
      outboxLockedUntil: toIsoString(singleEvent?.locked_until),
      outboxAvailableAt: toIsoString(singleEvent?.available_at),
      outboxAttemptsCount: singleEvent?.attempts_count ?? null,
    },
  };
}

function shouldInspectRedis(
  job: JobRecoveryRecord,
  checkedAtMs: number,
): { inspect: boolean; queueJobId: string | null } {
  const durable = evaluateDurablePreconditions(job, checkedAtMs);
  if (
    durable.terminal ||
    durable.validLease ||
    durable.exhausted ||
    durable.ambiguityReasons.length > 0 ||
    durable.pendingPublisher ||
    !durable.queueJobId
  ) {
    return { inspect: false, queueJobId: durable.queueJobId };
  }
  return { inspect: true, queueJobId: durable.queueJobId };
}

function makeNotFoundReport(jobId: string, projectId: string): RecoveryCandidateReport {
  return {
    jobId,
    projectId,
    mediaAssetId: null,
    operation: null,
    classification: "not_found",
    eligible: false,
    reasons: ["job_not_found"],
    delivery: notCheckedDelivery(null),
    context: {
      queueAgeMs: null,
      jobStatus: null,
      assetStatus: null,
      currentAttemptNumber: null,
      maxAttempts: MAX_JOB_ATTEMPTS,
      leaseExpiresAt: null,
      leaseExpired: false,
      outboxEventId: null,
      outboxPublishedAt: null,
      outboxLockedUntil: null,
      outboxAvailableAt: null,
      outboxAttemptsCount: null,
    },
  };
}

export function classifyRedisError(error: unknown): RecoveryRedisErrorCode {
  if (!(error instanceof Error)) return "unavailable";
  const code = (error as NodeJS.ErrnoException).code;
  const message = error.message;
  if (/^(?:NOAUTH|WRONGPASS|NOPERM)\b/.test(message)) return "auth_failed";
  if (
    code === "ETIMEDOUT" ||
    /timeout|timed out|deadline exceeded/i.test(message)
  ) {
    return "timeout";
  }
  if (
    code === "ECONNREFUSED" ||
    code === "ECONNRESET" ||
    code === "EHOSTUNREACH" ||
    code === "ENETUNREACH" ||
    code === "EPIPE" ||
    /stream isn't writeable|connection is closed|connection terminated|max retries/i.test(
      message,
    )
  ) {
    return "connection_failed";
  }
  if (error.name === "ReplyError") return "command_failed";
  return "unavailable";
}

function isInspectorShortCircuitError(code: RecoveryRedisErrorCode): boolean {
  return code !== "command_failed";
}

function withTimeout<T>(promise: Promise<T>, timeoutMs: number, message: string): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      // Suppress late rejection from the abandoned command after timeout.
      void promise.catch(() => {});
      reject(new Error(message));
    }, timeoutMs);
    timer.unref();
    promise.then(
      (value) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve(value);
      },
      (error) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

/**
 * Bounded, read-only BullMQ delivery inspector. Any transport, timeout, auth,
 * or command error returns observed: "unknown" — never assumed missing.
 */
export function createBullMqDeliveryInspector(
  options: BullMqDeliveryInspectorOptions = {},
): BullMqDeliveryInspector {
  const queueName = options.queueName ?? MEDIA_PROCESSING_QUEUE;
  const timeoutMs = integerInRange(
    "RECOVERY_REDIS_TIMEOUT_MS",
    options.timeoutMs ?? DEFAULT_REDIS_INSPECT_TIMEOUT_MS,
    100,
    MAX_REDIS_INSPECT_TIMEOUT_MS,
  );
  if (options.clientFactory === undefined) {
    getRedisConfig();
  }

  let connection:
    | {
        client: {
          status: string;
          connect(): Promise<unknown>;
          ping(): Promise<string>;
          disconnect(): void;
        };
        queue: DeliveryQueueReader & { close(): Promise<void> };
      }
    | undefined;
  let unavailableError: RecoveryRedisErrorCode | undefined;

  async function disposeConnection(): Promise<void> {
    const current = connection;
    connection = undefined;
    if (!current) return;
    try {
      current.client.disconnect();
    } catch {
      // Best-effort socket cleanup.
    }
    await current.queue.close().catch(() => {});
  }

  async function ensureReady() {
    if (unavailableError) {
      throw Object.assign(new Error("Redis unavailable"), {
        recoveryCode: unavailableError,
      });
    }
    if (
      connection &&
      (connection.client.status === "end" ||
        connection.client.status === "close" ||
        connection.client.status === "reconnecting")
    ) {
      await disposeConnection();
    }
    if (!connection) {
      const client = options.clientFactory
        ? options.clientFactory()
        : createRedisConnection({
            lazyConnect: true,
            maxRetriesPerRequest: 0,
            enableOfflineQueue: false,
            enableReadyCheck: false,
            autoResendUnfulfilledCommands: false,
            connectTimeout: timeoutMs,
            commandTimeout: timeoutMs,
            retryStrategy: () => null,
          });
      const queue = options.queueFactory
        ? options.queueFactory(client, queueName)
        : createMediaQueue(queueName, {
            skipMetasUpdate: true,
            connection: client as unknown as Parameters<typeof createMediaQueue>[1] extends infer O
              ? O extends { connection?: infer C }
                ? C
                : never
              : never,
          });
      queue.on?.("error", () => {
        // Errors are surfaced deterministically by bounded commands below.
      });
      connection = { client, queue };
    }
    if (connection.queue.waitUntilReady) {
      await withTimeout(
        connection.queue.waitUntilReady(),
        timeoutMs,
        "Redis connect timeout",
      );
    } else if (connection.client.status === "wait") {
      await withTimeout(
        connection.client.connect(),
        timeoutMs,
        "Redis connect timeout",
      );
    }
    if (connection.client.status !== "ready") {
      throw new Error("Connection is closed");
    }
    return connection;
  }

  async function handleFailure(error: unknown): Promise<RecoveryRedisErrorCode> {
    const code =
      error &&
      typeof error === "object" &&
      "recoveryCode" in error &&
      typeof error.recoveryCode === "string"
        ? (error.recoveryCode as RecoveryRedisErrorCode)
        : classifyRedisError(error);
    if (isInspectorShortCircuitError(code)) {
      unavailableError = code;
      await disposeConnection();
    }
    return code;
  }

  return {
    async ping() {
      try {
        const current = await ensureReady();
        const reply = await withTimeout(
          current.client.ping(),
          timeoutMs,
          "Redis ping timeout",
        );
        if (reply !== "PONG") {
          unavailableError = "command_failed";
          await disposeConnection();
          return { ok: false, errorCode: "command_failed" };
        }
        return { ok: true };
      } catch (error) {
        return { ok: false, errorCode: await handleFailure(error) };
      }
    },

    async inspect(queueJobId: string): Promise<DeliveryObservation> {
      try {
        const current = await ensureReady();
        const state = await withTimeout(
          current.queue.getJobState(queueJobId),
          timeoutMs,
          "Redis getJobState timeout",
        );
        if (LIVE_BULLMQ_STATES.has(state)) {
          return {
            queueJobId,
            observed: "present",
            state: state as Extract<DeliveryObservation, { observed: "present" }>["state"],
          };
        }
        if (TERMINAL_BULLMQ_STATES.has(state)) {
          return {
            queueJobId,
            observed: "terminal_retained",
            state: state as "completed" | "failed",
          };
        }
        if (state !== "unknown") {
          return {
            queueJobId,
            observed: "unknown",
            state: null,
            errorCode: "command_failed",
          };
        }
        const job = await withTimeout(
          current.queue.getJob(queueJobId),
          timeoutMs,
          "Redis getJob timeout",
        );
        if (job !== undefined && job !== null) {
          return { queueJobId, observed: "dangling_record", state: "unknown" };
        }
        return { queueJobId, observed: "missing", state: "unknown" };
      } catch (error) {
        return {
          queueJobId,
          observed: "unknown",
          state: null,
          errorCode: await handleFailure(error),
        };
      }
    },

    async close(): Promise<void> {
      await disposeConnection();
    },
  };
}

interface RawJobQueryRow {
  id: string;
  project_id: string;
  media_asset_id: string;
  operation: string;
  parameters: unknown;
  status: string;
  current_attempt_number: number;
  lease_expires_at: Date | string | null;
  created_at: Date | string;
  asset_status: string;
  has_output: boolean;
  has_completed_attempt: boolean;
  checked_at: Date | string;
  outbox_events: OutboxSnapshotRow[] | null;
}

function mapRawJobRow(row: RawJobQueryRow): JobRecoveryRecord {
  return {
    id: row.id,
    project_id: row.project_id,
    media_asset_id: row.media_asset_id,
    operation: row.operation,
    parameters: row.parameters,
    status: row.status,
    current_attempt_number: Number(row.current_attempt_number),
    lease_expires_at: row.lease_expires_at,
    created_at: row.created_at,
    asset_status: row.asset_status,
    has_output: row.has_output === true,
    has_completed_attempt: row.has_completed_attempt === true,
    outbox_events: Array.isArray(row.outbox_events) ? row.outbox_events : [],
  };
}

const JOB_PROJECTION_SQL = `
  j.id,
  j.project_id,
  j.media_asset_id,
  j.operation,
  j.parameters,
  j.status,
  j.current_attempt_number,
  j.lease_expires_at,
  j.created_at,
  a.status AS asset_status,
  clock_timestamp() AS checked_at,
  EXISTS (
    SELECT 1 FROM media_outputs mo
    WHERE mo.processing_job_id = j.id
  ) AS has_output,
  EXISTS (
    SELECT 1 FROM job_attempts ja
    WHERE ja.job_id = j.id AND ja.status = 'completed'
  ) AS has_completed_attempt,
  COALESCE((
    SELECT jsonb_agg(
      jsonb_build_object(
        'id', oe.id,
        'aggregate_type', oe.aggregate_type,
        'aggregate_id', oe.aggregate_id,
        'event_type', oe.event_type,
        'payload', oe.payload,
        'published_at', oe.published_at,
        'locked_by', oe.locked_by,
        'locked_until', oe.locked_until,
        'available_at', oe.available_at,
        'attempts_count', oe.attempts_count,
        'last_error', oe.last_error
      ) ORDER BY oe.id
    )
    FROM outbox_events oe
    WHERE oe.aggregate_type = 'processing_job'
      AND oe.aggregate_id = j.id
      AND oe.event_type = 'processing_job.created'
  ), '[]'::jsonb) AS outbox_events
`;

function summarizeJobs(jobs: RecoveryCandidateReport[]): RecoveryReportSummary {
  const byClassification = emptyClassificationCounts();
  let eligible = 0;
  let expiredWorkerLeases = 0;
  for (const job of jobs) {
    byClassification[job.classification] += 1;
    if (job.eligible) eligible += 1;
    if (job.context.leaseExpired) expiredWorkerLeases += 1;
  }
  return {
    total: jobs.length,
    eligible,
    expiredWorkerLeases,
    ambiguous: byClassification.ambiguous,
    redisUnavailable: byClassification.redis_unavailable,
    byClassification,
  };
}

function receiptMarker(operationId: string, utcIso: string): string {
  return `manual_redispatch:${operationId}:${utcIso}`;
}

function isLockUnavailableError(error: unknown): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    "code" in error &&
    error.code === "55P03"
  );
}

/**
 * Operator recovery policy service.
 *
 * Concurrency guarantees:
 * - No PostgreSQL row locks are ever held across Redis or network I/O.
 * - Reports read a bounded consistent snapshot inside BEGIN READ ONLY, close the
 *   transaction, and then inspect BullMQ with bounded per-command timeouts.
 * - Redispatch inspects Redis outside any transaction, then opens a fresh short
 *   READ COMMITTED transaction acquiring locks in the repository's global order:
 *     media_assets (SKIP LOCKED) -> processing_jobs (SKIP LOCKED) -> outbox_events (FOR UPDATE).
 * - Eligibility is revalidated after lock acquisition using PostgreSQL clock_timestamp().
 * - Redispatch only flips the verified original outbox_events row back to
 *   published_at = NULL (preserving job/event IDs, payload, attempt counts, lease
 *   fencing, outputs, storage, and capacity reservations). Existing OutboxPublisher
 *   enqueues with the deterministic BullMQ ID `outbox-<eventId>`, so races against
 *   another operator or publisher deduplicate safely in Redis and duplicate calls
 *   observe `pending_publisher` or `busy_or_changed`.
 * - An uncertain COMMIT is verified via a fresh FOR UPDATE NOWAIT locking read
 *   on the unique `manual_redispatch:<operationId>:<utcIso>` marker; anything
 *   unconfirmed returns `outcome_unknown` and halts the remaining batch.
 */
export class StuckWorkRecoveryService {
  constructor(
    private readonly connectDb: () => Promise<RecoveryDbSession>,
    private readonly redisInspector: BullMqDeliveryInspector,
    private readonly now: () => Date = () => new Date(),
  ) {}

  async report(selection: RecoveryReportSelection): Promise<RecoveryReport> {
    return this.buildReport(selection, "report");
  }

  async preview(selection: JobRedispatchSelection): Promise<RecoveryReport> {
    return this.buildReport(
      { projectId: selection.projectId, jobIds: selection.jobIds },
      "preview",
    );
  }

  async redispatch(
    selection: JobRedispatchSelection,
  ): Promise<JobRedispatchResult[]> {
    const results: JobRedispatchResult[] = [];
    let halted = false;
    for (const jobId of selection.jobIds) {
      if (halted) {
        results.push({ job_id: jobId, outcome: "not_attempted", reasons: [] });
        continue;
      }
      const attempt = await this.redispatchOne(selection.projectId, jobId);
      halted = attempt.halt;
      results.push(attempt.result);
    }
    return results;
  }

  private async buildReport(
    selection: RecoveryReportSelection,
    mode: "report" | "preview",
  ): Promise<RecoveryReport> {
    const snapshot = await this.readReportSnapshot(selection, mode === "report");
    const checkedAtMs = toTimestampMs(snapshot.asOf) ?? this.now().getTime();

    const needsRedis = snapshot.records.some(
      (record) => shouldInspectRedis(record, checkedAtMs).inspect,
    );
    const redisState =
      mode === "report" || needsRedis
        ? await this.redisInspector.ping()
        : null;

    const jobs: RecoveryCandidateReport[] = [];
    for (const record of snapshot.records) {
      const plan = shouldInspectRedis(record, checkedAtMs);
      let delivery: DeliveryObservation;
      if (!plan.inspect || !plan.queueJobId) {
        delivery = notCheckedDelivery(plan.queueJobId);
      } else if (redisState && !redisState.ok) {
        delivery = {
          queueJobId: plan.queueJobId,
          observed: "unknown",
          state: null,
          errorCode: redisState.errorCode,
        };
      } else {
        delivery = await this.redisInspector.inspect(plan.queueJobId);
      }
      jobs.push(classifyRecoveryCandidate(record, delivery, snapshot.asOf));
    }

    if (selection.jobIds && selection.projectId) {
      const ordered: RecoveryCandidateReport[] = [];
      const byId = new Map(jobs.map((job) => [job.jobId.toLowerCase(), job]));
      for (const jobId of selection.jobIds) {
        ordered.push(
          byId.get(jobId.toLowerCase()) ??
            makeNotFoundReport(jobId, selection.projectId),
        );
      }
      jobs.splice(0, jobs.length, ...ordered);
    }

    const anyRedisUnknown =
      (redisState !== null && !redisState.ok) ||
      jobs.some((job) => job.delivery.observed === "unknown");
    const firstErrorCode =
      redisState && !redisState.ok
        ? redisState.errorCode
        : jobs.find(
            (
              job,
            ): job is RecoveryCandidateReport & {
              delivery: Extract<DeliveryObservation, { observed: "unknown" }>;
            } => job.delivery.observed === "unknown",
          )?.delivery.errorCode;

    return {
      mode,
      asOf: snapshot.asOf,
      projectId: selection.projectId ?? null,
      limit: selection.limit ?? null,
      truncated: snapshot.truncated,
      redis:
        redisState === null
          ? { status: "not_checked" }
          : anyRedisUnknown
            ? {
                status: "unavailable",
                ...(firstErrorCode ? { errorCode: firstErrorCode } : {}),
              }
            : { status: "ok" },
      summary: summarizeJobs(jobs),
      jobs,
      expiredUploadClaims: snapshot.expiredUploadClaims,
    };
  }

  private async readReportSnapshot(
    selection: RecoveryReportSelection,
    includeExpiredUploads: boolean,
  ): Promise<{
    asOf: string;
    records: JobRecoveryRecord[];
    truncated: boolean;
    expiredUploadClaims: ExpiredUploadClaimsPointer | null;
  }> {
    const session = await this.connectDb();
    let txOpen = false;
    try {
      await session.verifyTarget();
      await session.db.query("BEGIN READ ONLY");
      txOpen = true;
      await session.db.query("SET LOCAL statement_timeout = '5s'");

      const clockRes = await session.db.query<{ as_of: Date | string }>(
        "SELECT clock_timestamp() AS as_of",
      );
      const asOf = toIsoString(clockRes.rows[0]?.as_of) ?? this.now().toISOString();

      let records: JobRecoveryRecord[];
      let truncated = false;
      if (selection.jobIds && selection.projectId) {
        const res = await session.db.query<RawJobQueryRow>(
          `SELECT ${JOB_PROJECTION_SQL}
           FROM processing_jobs j
           JOIN media_assets a ON a.id = j.media_asset_id AND a.project_id = j.project_id
           WHERE j.project_id = $1 AND j.id = ANY($2::uuid[])
           ORDER BY j.created_at ASC, j.id ASC`,
          [selection.projectId, selection.jobIds],
        );
        records = res.rows.map(mapRawJobRow);
      } else {
        const limit = selection.limit ?? DEFAULT_RECOVERY_REPORT_LIMIT;
        const values: unknown[] = [];
        const projectClause = selection.projectId
          ? (values.push(selection.projectId), ` AND j.project_id = $${values.length}`)
          : "";
        values.push(limit + 1);
        const res = await session.db.query<RawJobQueryRow>(
          `SELECT ${JOB_PROJECTION_SQL}
           FROM processing_jobs j
           JOIN media_assets a ON a.id = j.media_asset_id AND a.project_id = j.project_id
           WHERE j.status IN ('queued', 'processing')${projectClause}
           ORDER BY j.created_at ASC, j.id ASC
           LIMIT $${values.length}`,
          values,
        );
        truncated = res.rows.length > limit;
        records = res.rows.slice(0, limit).map(mapRawJobRow);
      }

      let expiredUploadClaims: ExpiredUploadClaimsPointer | null = null;
      if (includeExpiredUploads) {
        const sampleLimit = Math.min(selection.limit ?? DEFAULT_RECOVERY_REPORT_LIMIT, 20);
        const values: unknown[] = [];
        const projectClause = selection.projectId
          ? (values.push(selection.projectId), ` AND project_id = $${values.length}`)
          : "";
        values.push(sampleLimit + 1);
        const uploadRes = await session.db.query<{
          project_id: string;
          asset_id: string;
          claim_id: string;
          deadline_at: Date | string;
        }>(
          `SELECT project_id, id AS asset_id, upload_claim_id AS claim_id,
                  upload_claim_deadline_at AS deadline_at
           FROM media_assets
           WHERE status = 'uploading'
             AND upload_claim_id IS NOT NULL
             AND upload_claim_deadline_at IS NOT NULL
             AND upload_claim_deadline_at <= clock_timestamp()${projectClause}
           ORDER BY upload_claim_deadline_at ASC, id ASC
           LIMIT $${values.length}`,
          values,
        );
        const uploadTruncated = uploadRes.rows.length > sampleLimit;
        const sample = uploadRes.rows.slice(0, sampleLimit).map((row) => ({
          projectId: row.project_id,
          assetId: row.asset_id,
          claimId: row.claim_id,
          deadlineAt: toIsoString(row.deadline_at) ?? String(row.deadline_at),
        }));
        const projectPlaceholder = selection.projectId ?? "<project-id>";
        expiredUploadClaims = {
          count: sample.length,
          truncated: uploadTruncated,
          sample,
          recoveryCommand:
            `npm run provision -- upload:expired:list --database <database> --role <role> --project-id ${projectPlaceholder}`,
          expirationCommand:
            `npm run provision -- upload:expire --database <database> --role <role> --project-id ${projectPlaceholder} --claim <asset-id>:<claim-id>`,
        };
      }

      await session.db.query("ROLLBACK");
      txOpen = false;
      return { asOf, records, truncated, expiredUploadClaims };
    } finally {
      if (txOpen) {
        await session.db.query("ROLLBACK").catch(() => {});
      }
      await session.close();
    }
  }

  private async readSingleJob(
    projectId: string,
    jobId: string,
  ): Promise<{ record: JobRecoveryRecord | null; checkedAt: string }> {
    const session = await this.connectDb();
    let txOpen = false;
    try {
      await session.verifyTarget();
      await session.db.query("BEGIN READ ONLY");
      txOpen = true;
      await session.db.query("SET LOCAL statement_timeout = '5s'");
      const res = await session.db.query<RawJobQueryRow>(
        `SELECT ${JOB_PROJECTION_SQL}
         FROM processing_jobs j
         JOIN media_assets a ON a.id = j.media_asset_id AND a.project_id = j.project_id
         WHERE j.project_id = $1 AND j.id = $2`,
        [projectId, jobId],
      );
      const row = res.rows[0];
      const checkedAt =
        toIsoString(row?.checked_at) ?? this.now().toISOString();
      await session.db.query("ROLLBACK");
      txOpen = false;
      return { record: row ? mapRawJobRow(row) : null, checkedAt };
    } finally {
      if (txOpen) {
        await session.db.query("ROLLBACK").catch(() => {});
      }
      await session.close();
    }
  }

  private async redispatchOne(
    projectId: string,
    jobId: string,
  ): Promise<{ result: JobRedispatchResult; halt: boolean }> {
    // Step A: read durable state outside any write lock.
    let preRead: { record: JobRecoveryRecord | null; checkedAt: string };
    try {
      preRead = await this.readSingleJob(projectId, jobId);
    } catch {
      return {
        result: { job_id: jobId, outcome: "not_committed", reasons: [] },
        halt: true,
      };
    }
    if (!preRead.record) {
      return {
        result: { job_id: jobId, outcome: "not_found", reasons: ["job_not_found"] },
        halt: false,
      };
    }
    const checkedAtMs = toTimestampMs(preRead.checkedAt) ?? this.now().getTime();
    const plan = shouldInspectRedis(preRead.record, checkedAtMs);
    if (!plan.inspect || !plan.queueJobId) {
      const classified = classifyRecoveryCandidate(
        preRead.record,
        notCheckedDelivery(plan.queueJobId),
        preRead.checkedAt,
      );
      return {
        result: {
          job_id: jobId,
          ...(classified.context.outboxEventId
            ? { event_id: classified.context.outboxEventId }
            : {}),
          ...(classified.delivery.queueJobId
            ? { queue_job_id: classified.delivery.queueJobId }
            : {}),
          outcome: classified.classification as Exclude<
            RecoveryClassification,
            "confirmed_missing_delivery"
          >,
          reasons: classified.reasons,
        },
        halt: false,
      };
    }

    const inspectedEvent = preRead.record.outbox_events[0]!;
    const inspectedEventId = inspectedEvent.id;
    const queueJobId = plan.queueJobId;

    // Step B: bounded Redis check outside any PostgreSQL transaction or row lock.
    const delivery = await this.redisInspector.inspect(queueJobId);
    if (delivery.observed !== "missing") {
      const classified = classifyRecoveryCandidate(
        preRead.record,
        delivery,
        preRead.checkedAt,
      );
      return {
        result: {
          job_id: jobId,
          event_id: inspectedEventId,
          queue_job_id: queueJobId,
          outcome: classified.classification as Exclude<
            RecoveryClassification,
            "confirmed_missing_delivery"
          >,
          reasons: classified.reasons,
        },
        halt: false,
      };
    }

    // Step C: short fenced PostgreSQL transaction revalidating eligibility with clock_timestamp().
    const operationId = randomUUID();
    const marker = receiptMarker(operationId, this.now().toISOString());
    const mediaAssetId = preRead.record.media_asset_id;
    let session: RecoveryDbSession | undefined;
    let txOpen = false;
    let commitAttempted = false;
    let halt = false;
    let result: JobRedispatchResult = {
      job_id: jobId,
      event_id: inspectedEventId,
      queue_job_id: queueJobId,
      outcome: "not_committed",
      reasons: [],
    };

    try {
      session = await this.connectDb();
      await session.verifyTarget();
      const { db } = session;
      await db.query("BEGIN ISOLATION LEVEL READ COMMITTED");
      txOpen = true;
      await db.query("SET LOCAL statement_timeout = '5s'");
      await db.query("SET LOCAL lock_timeout = '1s'");

      // Global lock order: media_assets -> processing_jobs -> outbox_events.
      const lockedAsset = await db.query<{ id: string }>(
        `SELECT id FROM media_assets
         WHERE project_id = $1 AND id = $2
         FOR UPDATE SKIP LOCKED`,
        [projectId, mediaAssetId],
      );
      if (lockedAsset.rows.length === 0) {
        const exists = await db.query<{ id: string }>(
          `SELECT id FROM media_assets WHERE project_id = $1 AND id = $2`,
          [projectId, mediaAssetId],
        );
        await db.query("ROLLBACK");
        txOpen = false;
        result = {
          job_id: jobId,
          event_id: inspectedEventId,
          queue_job_id: queueJobId,
          outcome: exists.rows.length === 0 ? "not_found" : "busy_or_changed",
          reasons: exists.rows.length === 0 ? ["job_not_found"] : [],
        };
      } else {
        const lockedJob = await db.query<{ id: string }>(
          `SELECT id FROM processing_jobs
           WHERE project_id = $1 AND id = $2
           FOR UPDATE SKIP LOCKED`,
          [projectId, jobId],
        );
        if (lockedJob.rows.length === 0) {
          const exists = await db.query<{ id: string }>(
            `SELECT id FROM processing_jobs WHERE project_id = $1 AND id = $2`,
            [projectId, jobId],
          );
          await db.query("ROLLBACK");
          txOpen = false;
          result = {
            job_id: jobId,
            event_id: inspectedEventId,
            queue_job_id: queueJobId,
            outcome: exists.rows.length === 0 ? "not_found" : "busy_or_changed",
            reasons: exists.rows.length === 0 ? ["job_not_found"] : [],
          };
        } else {
          // Separate statement after lock acquisition so clock_timestamp() reflects post-lock time.
          const currentRes = await db.query<Omit<RawJobQueryRow, "outbox_events">>(
            `SELECT
               j.id,
               j.project_id,
               j.media_asset_id,
               j.operation,
               j.parameters,
               j.status,
               j.current_attempt_number,
               j.lease_expires_at,
               j.created_at,
               a.status AS asset_status,
               clock_timestamp() AS checked_at,
               EXISTS (
                 SELECT 1 FROM media_outputs mo
                 WHERE mo.processing_job_id = j.id
               ) AS has_output,
               EXISTS (
                 SELECT 1 FROM job_attempts ja
                 WHERE ja.job_id = j.id AND ja.status = 'completed'
               ) AS has_completed_attempt
             FROM processing_jobs j
             JOIN media_assets a ON a.id = j.media_asset_id AND a.project_id = j.project_id
             WHERE j.project_id = $1 AND j.id = $2`,
            [projectId, jobId],
          );
          const currentJob = currentRes.rows[0];
          if (!currentJob || currentJob.media_asset_id !== mediaAssetId) {
            await db.query("ROLLBACK");
            txOpen = false;
            result = {
              job_id: jobId,
              event_id: inspectedEventId,
              queue_job_id: queueJobId,
              outcome: currentJob ? "busy_or_changed" : "not_found",
              reasons: currentJob ? [] : ["job_not_found"],
            };
          } else {
            const eventRes = await db.query<
              OutboxSnapshotRow & { checked_at: Date | string }
            >(
              `SELECT id, aggregate_type, aggregate_id, event_type, payload,
                      published_at, locked_by, locked_until, available_at,
                      attempts_count, last_error, clock_timestamp() AS checked_at
               FROM outbox_events
               WHERE aggregate_type = 'processing_job'
                 AND aggregate_id = $1
                 AND event_type = 'processing_job.created'
               ORDER BY id
               FOR UPDATE`,
              [jobId],
            );
            const postLockCheckedAt =
              eventRes.rows[0]?.checked_at ?? currentJob.checked_at;
            const record = mapRawJobRow({
              ...currentJob,
              outbox_events: eventRes.rows,
            });
            const currentEvent = eventRes.rows[0];
            const eventChanged =
              eventRes.rows.length === 1 && currentEvent &&
              (currentEvent.id.toLowerCase() !== inspectedEventId.toLowerCase() ||
                currentEvent.attempts_count !== inspectedEvent.attempts_count);
            if (eventChanged) {
              await db.query("ROLLBACK");
              txOpen = false;
              result = {
                job_id: jobId,
                event_id: inspectedEventId,
                queue_job_id: queueJobId,
                outcome: "busy_or_changed",
                reasons: [],
              };
            } else {
              const decision = classifyRecoveryCandidate(
                record,
                delivery,
                postLockCheckedAt,
              );
              if (!decision.eligible) {
                await db.query("ROLLBACK");
                txOpen = false;
                result = {
                  job_id: jobId,
                  ...(decision.context.outboxEventId
                    ? { event_id: decision.context.outboxEventId }
                    : {}),
                  ...(decision.delivery.queueJobId
                    ? { queue_job_id: decision.delivery.queueJobId }
                    : {}),
                  outcome: decision.classification as Exclude<
                    RecoveryClassification,
                    "confirmed_missing_delivery"
                  >,
                  reasons: decision.reasons,
                };
              } else {
                const updated = await db.query<{ id: string }>(
                  `UPDATE outbox_events
                   SET published_at = NULL,
                       locked_by = NULL,
                       locked_until = NULL,
                       available_at = LEAST(available_at, clock_timestamp()),
                       last_error = $3
                   WHERE id = $1
                     AND aggregate_type = 'processing_job'
                     AND aggregate_id = $2
                     AND event_type = 'processing_job.created'
                     AND published_at IS NOT NULL
                     AND (locked_until IS NULL OR locked_until < clock_timestamp())
                   RETURNING id`,
                  [inspectedEventId, jobId, marker],
                );
                if (updated.rowCount !== 1) {
                  await db.query("ROLLBACK");
                  txOpen = false;
                  result = {
                    job_id: jobId,
                    event_id: inspectedEventId,
                    queue_job_id: queueJobId,
                    outcome: "busy_or_changed",
                    reasons: [],
                  };
                } else {
                  commitAttempted = true;
                  const committed = await db.query("COMMIT");
                  txOpen = false;
                  if (committed.command === "COMMIT") {
                    commitAttempted = false;
                    result = {
                      job_id: jobId,
                      event_id: inspectedEventId,
                      queue_job_id: queueJobId,
                      operation_id: operationId,
                      outcome: "redispatched",
                      reasons: decision.reasons,
                    };
                  } else if (committed.command === "ROLLBACK") {
                    commitAttempted = false;
                    halt = true;
                    result = {
                      job_id: jobId,
                      event_id: inspectedEventId,
                      queue_job_id: queueJobId,
                      outcome: "not_committed",
                      reasons: [],
                    };
                  } else {
                    throw new Error("Unrecognized COMMIT acknowledgement");
                  }
                }
              }
            }
          }
        }
      }
    } catch (error) {
      if (!commitAttempted && isLockUnavailableError(error)) {
        result = {
          job_id: jobId,
          event_id: inspectedEventId,
          queue_job_id: queueJobId,
          outcome: "busy_or_changed",
          reasons: [],
        };
      } else {
        halt = true;
      }
    } finally {
      if (session) {
        try {
          if (txOpen && !commitAttempted) {
            await session.db.query("ROLLBACK").catch(() => {});
          }
          await session.close();
        } catch {
          halt = true;
        }
      }
    }

    if (commitAttempted) {
      const confirmed = await this.verifyReceipt(
        inspectedEventId,
        jobId,
        marker,
      );
      if (confirmed) {
        result = {
          job_id: jobId,
          event_id: inspectedEventId,
          queue_job_id: queueJobId,
          operation_id: operationId,
          outcome: "redispatched",
          reasons: ["missing_bullmq_delivery"],
        };
      } else {
        halt = true;
        result = {
          job_id: jobId,
          event_id: inspectedEventId,
          queue_job_id: queueJobId,
          operation_id: operationId,
          outcome: "outcome_unknown",
          reasons: [],
        };
      }
    }

    return { result, halt };
  }

  private async verifyReceipt(
    eventId: string,
    jobId: string,
    marker: string,
  ): Promise<boolean> {
    let session: RecoveryDbSession | undefined;
    try {
      session = await this.connectDb();
      await session.verifyTarget();
      const { db } = session;
      await db.query("BEGIN ISOLATION LEVEL READ COMMITTED");
      await db.query("SET LOCAL statement_timeout = '5s'");
      await db.query("SET LOCAL lock_timeout = '1s'");
      const { rows } = await db.query<{ matches: boolean }>(
        `SELECT COALESCE(
           published_at IS NULL AND last_error = $3,
           false
         ) AS matches
         FROM outbox_events
         WHERE id = $1
           AND aggregate_type = 'processing_job'
           AND aggregate_id = $2
           AND event_type = 'processing_job.created'
         FOR UPDATE NOWAIT`,
        [eventId, jobId, marker],
      );
      return rows[0]?.matches === true;
    } catch {
      return false;
    } finally {
      await session?.close().catch(() => {});
    }
  }
}
