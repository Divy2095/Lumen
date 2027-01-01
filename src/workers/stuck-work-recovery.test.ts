import assert from "node:assert/strict";
import { it } from "node:test";
import {
  classifyRecoveryCandidate,
  classifyRedisError,
  createBullMqDeliveryInspector,
  deterministicOutboxJobId,
  parseJobRedispatchSelection,
  parseRecoveryReportSelection,
  StuckWorkRecoveryService,
  type BullMqDeliveryInspector,
  type DeliveryObservation,
  type JobRecoveryRecord,
  type OutboxSnapshotRow,
  type RecoveryDbSession,
} from "./stuck-work-recovery.js";

const projectId = "01900000-0000-7000-8000-000000000001";
const assetId = "01900000-0000-7000-8000-000000000002";
const jobId = "01900000-0000-7000-8000-000000000003";
const secondJobId = "01900000-0000-7000-8000-000000000004";
const eventId = "01900000-0000-7000-8000-000000000005";
const queueJobId = deterministicOutboxJobId(eventId);
const checkedAt = "2027-01-01T12:00:00.000Z";
const past = "2027-01-01T11:55:00.000Z";
const future = "2027-01-01T12:05:00.000Z";

function makeEvent(overrides: Partial<OutboxSnapshotRow> = {}): OutboxSnapshotRow {
  return {
    id: eventId,
    aggregate_type: "processing_job",
    aggregate_id: jobId,
    event_type: "processing_job.created",
    payload: {
      jobId,
      projectId,
      mediaAssetId: assetId,
      operation: "transcode",
      parameters: {
        profile: "360p",
        targetWidth: 640,
        targetHeight: 360,
        bitrateKbps: 800,
      },
    },
    published_at: past,
    locked_by: null,
    locked_until: null,
    available_at: past,
    attempts_count: 1,
    last_error: null,
    ...overrides,
  };
}

function makeJob(overrides: Partial<JobRecoveryRecord> = {}): JobRecoveryRecord {
  return {
    id: jobId,
    project_id: projectId,
    media_asset_id: assetId,
    operation: "transcode",
    parameters: {
      bitrateKbps: 800,
      targetHeight: 360,
      targetWidth: 640,
      profile: "360p",
    },
    status: "queued",
    current_attempt_number: 0,
    lease_expires_at: null,
    created_at: past,
    asset_status: "ready",
    has_output: false,
    has_completed_attempt: false,
    outbox_events: [makeEvent()],
    ...overrides,
  };
}

const missingDelivery: DeliveryObservation = {
  queueJobId,
  observed: "missing",
  state: "unknown",
};

function makeInspector(
  handlers: {
    ping?: () => Promise<{ ok: true } | { ok: false; errorCode: "timeout" | "auth_failed" | "connection_failed" | "command_failed" | "unavailable" }>;
    inspect?: (id: string) => Promise<DeliveryObservation>;
  } = {},
): BullMqDeliveryInspector {
  return {
    ping: handlers.ping ?? (async () => ({ ok: true })),
    inspect: handlers.inspect ?? (async () => missingDelivery),
    close: async () => {},
  };
}

function makeRowFromJob(job: JobRecoveryRecord, asOf = checkedAt) {
  return { ...job, checked_at: asOf };
}

it("validates report and redispatch selections strictly", () => {
  assert.deepEqual(parseRecoveryReportSelection({}), { limit: 50 });
  assert.deepEqual(
    parseRecoveryReportSelection({ projectId, limit: "25" }),
    { projectId, limit: 25 },
  );
  assert.deepEqual(
    parseRecoveryReportSelection({ projectId, jobIds: [jobId, secondJobId] }),
    { projectId, jobIds: [jobId, secondJobId] },
  );
  assert.throws(() => parseRecoveryReportSelection({ jobIds: [jobId] }), /RECOVERY_PROJECT_REQUIRED/);
  assert.throws(() => parseRecoveryReportSelection({ projectId, jobIds: [jobId], limit: "5" }), /INVALID_ARGUMENTS/);
  assert.throws(() => parseRecoveryReportSelection({ limit: "0" }), /INVALID_RECOVERY_REPORT_LIMIT/);
  assert.throws(() => parseRecoveryReportSelection({ limit: "201" }), /INVALID_RECOVERY_REPORT_LIMIT/);
  assert.throws(() => parseJobRedispatchSelection(projectId, []), /INVALID_JOB_RECOVERY_BATCH/);
  assert.throws(() => parseJobRedispatchSelection(projectId, [jobId, jobId]), /DUPLICATE_JOB_ID/);
});

it("classifies eligible missing delivery independent of queue age and normalizes canonical JSONB parameter keys", () => {
  const brandNew = classifyRecoveryCandidate(
    makeJob({ created_at: checkedAt }),
    missingDelivery,
    checkedAt,
  );
  assert.equal(brandNew.classification, "confirmed_missing_delivery");
  assert.equal(brandNew.eligible, true);
  assert.equal(brandNew.context.queueAgeMs, 0);
  assert.deepEqual(brandNew.reasons, ["missing_bullmq_delivery"]);

  const veryOldLive = classifyRecoveryCandidate(
    makeJob({ created_at: "2020-01-01T00:00:00.000Z" }),
    { queueJobId, observed: "present", state: "waiting" },
    checkedAt,
  );
  assert.equal(veryOldLive.classification, "live_delivery");
  assert.equal(veryOldLive.eligible, false);
  assert.ok((veryOldLive.context.queueAgeMs ?? 0) > 0);
  assert.deepEqual(veryOldLive.reasons, ["bullmq_delivery_live"]);
});

it("classifies expired lease, valid lease, missing lease expiry, exhausted, terminal, and pending publisher cases", () => {
  const expiredMissing = classifyRecoveryCandidate(
    makeJob({
      status: "processing",
      current_attempt_number: 1,
      lease_expires_at: past,
    }),
    missingDelivery,
    checkedAt,
  );
  assert.equal(expiredMissing.classification, "confirmed_missing_delivery");
  assert.equal(expiredMissing.eligible, true);
  assert.equal(expiredMissing.context.leaseExpired, true);
  assert.deepEqual(expiredMissing.reasons, [
    "expired_worker_lease",
    "missing_bullmq_delivery",
  ]);

  const validLease = classifyRecoveryCandidate(
    makeJob({
      status: "processing",
      current_attempt_number: 1,
      lease_expires_at: future,
    }),
    missingDelivery,
    checkedAt,
  );
  assert.equal(validLease.classification, "valid_lease");
  assert.equal(validLease.eligible, false);
  assert.equal(validLease.context.leaseExpired, false);

  const nullExpiry = classifyRecoveryCandidate(
    makeJob({
      status: "processing",
      current_attempt_number: 1,
      lease_expires_at: null,
    }),
    missingDelivery,
    checkedAt,
  );
  assert.equal(nullExpiry.classification, "ambiguous");
  assert.equal(nullExpiry.eligible, false);
  assert.equal(nullExpiry.context.leaseExpired, true);
  assert.deepEqual(nullExpiry.reasons, ["missing_lease_expiry"]);

  const exhausted = classifyRecoveryCandidate(
    makeJob({
      status: "processing",
      current_attempt_number: 3,
      lease_expires_at: past,
    }),
    missingDelivery,
    checkedAt,
  );
  assert.equal(exhausted.classification, "exhausted");
  assert.equal(exhausted.eligible, false);
  assert.ok(exhausted.reasons.includes("attempt_budget_exhausted"));
  assert.ok(exhausted.reasons.includes("expired_worker_lease"));

  for (const status of ["completed", "failed", "cancelled"]) {
    const terminal = classifyRecoveryCandidate(
      makeJob({ status }),
      missingDelivery,
      checkedAt,
    );
    assert.equal(terminal.classification, "terminal");
    assert.equal(terminal.eligible, false);
  }

  const pending = classifyRecoveryCandidate(
    makeJob({
      outbox_events: [
        makeEvent({ published_at: null, locked_until: future, available_at: future }),
      ],
    }),
    { queueJobId, observed: "not_checked", state: null },
    checkedAt,
  );
  assert.equal(pending.classification, "pending_publisher");
  assert.equal(pending.eligible, false);
  assert.deepEqual(pending.reasons, ["outbox_leased", "outbox_deferred"]);
});

it("flags ambiguous outbox, output, attempt, asset, and BullMQ entries for review", () => {
  const cases: Array<[string, JobRecoveryRecord, DeliveryObservation, string]> = [
    ["missing outbox", makeJob({ outbox_events: [] }), missingDelivery, "missing_outbox_event"],
    ["multiple outbox", makeJob({ outbox_events: [makeEvent(), makeEvent({ id: secondJobId })] }), missingDelivery, "multiple_outbox_events"],
    ["invalid payload", makeJob({ outbox_events: [makeEvent({ payload: "{" })] }), missingDelivery, "outbox_payload_invalid"],
    ["extra payload key", makeJob({ outbox_events: [makeEvent({ payload: { jobId, projectId, mediaAssetId: assetId, operation: "transcode", parameters: { profile: "360p", targetWidth: 640, targetHeight: 360, bitrateKbps: 800 }, unexpected: true } })] }), missingDelivery, "outbox_payload_mismatch"],
    ["param mismatch", makeJob({ parameters: { profile: "480p", targetWidth: 854, targetHeight: 480, bitrateKbps: 1200 } }), missingDelivery, "outbox_payload_mismatch"],
    ["leased published outbox", makeJob({ outbox_events: [makeEvent({ locked_until: future })] }), missingDelivery, "outbox_leased"],
    ["asset not ready", makeJob({ asset_status: "deleting" }), missingDelivery, "asset_not_ready"],
    ["existing output", makeJob({ has_output: true }), missingDelivery, "output_already_recorded"],
    ["completed attempt", makeJob({ has_completed_attempt: true }), missingDelivery, "completed_attempt_recorded"],
    ["retained failed", makeJob(), { queueJobId, observed: "terminal_retained", state: "failed" }, "bullmq_terminal_entry_retained"],
    ["retained completed", makeJob(), { queueJobId, observed: "terminal_retained", state: "completed" }, "bullmq_terminal_entry_retained"],
    ["dangling record", makeJob(), { queueJobId, observed: "dangling_record", state: "unknown" }, "bullmq_dangling_record"],
  ];

  for (const [label, job, delivery, reason] of cases) {
    const result = classifyRecoveryCandidate(job, delivery, checkedAt);
    assert.equal(result.classification, "ambiguous", label);
    assert.equal(result.eligible, false, label);
    assert.ok(result.reasons.includes(reason as never), `${label}: ${result.reasons.join(",")}`);
  }
});

it("classifies Redis transport, auth, timeout, and command failures as unknown and short-circuits outages", async () => {
  assert.equal(classifyRedisError(new Error("NOAUTH Authentication required")), "auth_failed");
  assert.equal(classifyRedisError(Object.assign(new Error("refused"), { code: "ECONNREFUSED" })), "connection_failed");
  assert.equal(classifyRedisError(new Error("Command timed out")), "timeout");
  assert.equal(classifyRedisError(Object.assign(new Error("ERR unknown"), { name: "ReplyError" })), "command_failed");

  let connects = 0;
  let stateCalls = 0;
  let disconnects = 0;
  let queueCloses = 0;
  const inspector = createBullMqDeliveryInspector({
    timeoutMs: 100,
    clientFactory: () => ({
      status: "wait",
      connect: async () => {
        connects += 1;
        throw Object.assign(new Error("ECONNREFUSED"), { code: "ECONNREFUSED" });
      },
      ping: async () => "PONG",
      disconnect: () => {
        disconnects += 1;
      },
    }),
    queueFactory: () => ({
      getJobState: async () => {
        stateCalls += 1;
        return "unknown";
      },
      getJob: async () => undefined,
      close: async () => {
        queueCloses += 1;
      },
    }),
  });
  const first = await inspector.inspect(queueJobId);
  const second = await inspector.inspect("outbox-other");
  assert.deepEqual(first, { queueJobId, observed: "unknown", state: null, errorCode: "connection_failed" });
  assert.deepEqual(second, { queueJobId: "outbox-other", observed: "unknown", state: null, errorCode: "connection_failed" });
  assert.equal(connects, 1);
  assert.equal(stateCalls, 0);
  assert.equal(disconnects, 1);
  assert.equal(queueCloses, 1);

  const connectingClient = {
    status: "connecting",
    connect: async () => assert.fail("BullMQ already initiated the connection"),
    ping: async () => "PONG",
    disconnect: () => {},
  };
  const danglingInspector = createBullMqDeliveryInspector({
    timeoutMs: 200,
    clientFactory: () => connectingClient,
    queueFactory: () => ({
      waitUntilReady: async () => {
        connectingClient.status = "ready";
      },
      getJobState: async () => "unknown",
      getJob: async () => ({ id: queueJobId }),
      close: async () => {},
    }),
  });
  assert.deepEqual(await danglingInspector.inspect(queueJobId), {
    queueJobId,
    observed: "dangling_record",
    state: "unknown",
  });

  const commandErrorInspector = createBullMqDeliveryInspector({
    timeoutMs: 200,
    clientFactory: () => ({
      status: "ready",
      connect: async () => {},
      ping: async () => "PONG",
      disconnect: () => {},
    }),
    queueFactory: () => ({
      getJobState: async (id) => {
        if (id === queueJobId) {
          throw Object.assign(new Error("ERR bad script"), { name: "ReplyError" });
        }
        return "unknown";
      },
      getJob: async () => undefined,
      close: async () => {},
    }),
  });
  assert.deepEqual(await commandErrorInspector.inspect(queueJobId), {
    queueJobId,
    observed: "unknown",
    state: null,
    errorCode: "command_failed",
  });
  // Non-transport ReplyError must not poison later inspections.
  assert.deepEqual(await commandErrorInspector.inspect("outbox-other"), {
    queueJobId: "outbox-other",
    observed: "missing",
    state: "unknown",
  });
});

it("builds a bounded read-only report with expired upload pointers and marks Redis outage as unknown", async () => {
  const queries: string[] = [];
  const connectDb = async (): Promise<RecoveryDbSession> => ({
    verifyTarget: async () => {},
    close: async () => {},
    db: {
      query: async (sql: string) => {
        queries.push(sql);
        if (sql === "SELECT clock_timestamp() AS as_of") return { rows: [{ as_of: checkedAt }], rowCount: 1, command: "SELECT" };
        if (sql.includes("FROM processing_jobs j")) {
          return {
            rows: [
              makeRowFromJob(makeJob()),
              makeRowFromJob(
                makeJob({
                  id: secondJobId,
                  outbox_events: [makeEvent({ id: secondJobId, aggregate_id: secondJobId, published_at: null, payload: { jobId: secondJobId, projectId, mediaAssetId: assetId, operation: "transcode", parameters: { profile: "360p", targetWidth: 640, targetHeight: 360, bitrateKbps: 800 } } })],
                }),
              ),
            ],
            rowCount: 2,
            command: "SELECT",
          };
        }
        if (sql.includes("FROM media_assets")) {
          return {
            rows: [
              { project_id: projectId, asset_id: assetId, claim_id: eventId, deadline_at: past },
            ],
            rowCount: 1,
            command: "SELECT",
          };
        }
        return { rows: [], rowCount: 0, command: "SELECT" };
      },
    } as RecoveryDbSession["db"],
  });

  const service = new StuckWorkRecoveryService(
    connectDb,
    makeInspector({
      ping: async () => ({ ok: false, errorCode: "timeout" }),
    }),
  );
  const report = await service.report({ projectId, limit: 10 });
  assert.equal(report.redis.status, "unavailable");
  assert.equal(report.redis.errorCode, "timeout");
  assert.equal(report.summary.total, 2);
  assert.equal(report.summary.eligible, 0);
  assert.equal(report.summary.redisUnavailable, 1);
  assert.equal(report.jobs[0]?.classification, "redis_unavailable");
  assert.equal(report.jobs[1]?.classification, "pending_publisher");
  assert.equal(report.expiredUploadClaims?.count, 1);
  assert.match(report.expiredUploadClaims?.recoveryCommand ?? "", /upload:expired:list/);
  assert.match(report.expiredUploadClaims?.expirationCommand ?? "", /upload:expire/);
  assert.ok(queries.some((sql) => sql === "BEGIN READ ONLY"));
  assert.ok(queries.every((sql) => !/\b(UPDATE|INSERT|DELETE|COMMIT)\b/i.test(sql)));
});

it("redispatches without holding DB locks over Redis, respects lock order, and handles uncertain COMMIT safely", async () => {
  const events: string[] = [];
  let marker = "";
  let commitBehavior: "ok" | "drop_match" | "drop_unconfirmed" = "ok";
  let sessionCount = 0;
  let publisherAdvanced = false;

  const connectDb = async (): Promise<RecoveryDbSession> => {
    const id = sessionCount++;
    return {
      verifyTarget: async () => { events.push(`verify:${id}`); },
      close: async () => { events.push(`close:${id}`); },
      db: {
        query: async (sql: string, values?: unknown[]) => {
          if (sql === "BEGIN READ ONLY") events.push(`begin_ro:${id}`);
          if (sql === "BEGIN ISOLATION LEVEL READ COMMITTED") events.push(`begin_rw:${id}`);
          if (sql.includes("FROM media_assets") && sql.includes("FOR UPDATE SKIP LOCKED")) {
            events.push(`lock_asset:${id}`);
            return { rows: [{ id: assetId }], rowCount: 1, command: "SELECT" };
          }
          if (sql.includes("FROM processing_jobs") && sql.includes("FOR UPDATE SKIP LOCKED")) {
            events.push(`lock_job:${id}`);
            return { rows: [{ id: jobId }], rowCount: 1, command: "SELECT" };
          }
          if (sql.includes("FROM outbox_events") && sql.includes("FOR UPDATE") && !sql.includes("NOWAIT")) {
            events.push(`lock_outbox:${id}`);
            const event = makeEvent();
            if (publisherAdvanced) event.attempts_count++;
            return { rows: [{ ...event, checked_at: checkedAt }], rowCount: 1, command: "SELECT" };
          }
          if (sql.includes("FROM processing_jobs j")) {
            return { rows: [makeRowFromJob(makeJob())], rowCount: 1, command: "SELECT" };
          }
          if (sql.includes("UPDATE outbox_events")) {
            marker = String(values?.[2]);
            events.push(`update_outbox:${id}`);
            return { rows: [{ id: eventId }], rowCount: 1, command: "UPDATE" };
          }
          if (sql === "COMMIT") {
            events.push(`commit:${id}`);
            if (commitBehavior === "ok") return { rows: [], rowCount: 0, command: "COMMIT" };
            throw new Error("Connection terminated unexpectedly");
          }
          if (sql.includes("FOR UPDATE NOWAIT")) {
            events.push(`verify_receipt:${id}`);
            assert.equal(values?.[2], marker);
            return {
              rows: [{ matches: commitBehavior === "drop_match" }],
              rowCount: 1,
              command: "SELECT",
            };
          }
          return { rows: [], rowCount: 0, command: "SELECT" };
        },
      } as RecoveryDbSession["db"],
    };
  };

  const service = new StuckWorkRecoveryService(
    connectDb,
    makeInspector({
      inspect: async (id) => {
        events.push(`redis_inspect:${id}`);
        return missingDelivery;
      },
    }),
  );

  const ok = await service.redispatch({ projectId, jobIds: [jobId] });
  assert.equal(ok[0]?.outcome, "redispatched");
  assert.equal(ok[0]?.queue_job_id, queueJobId);
  assert.ok(ok[0]?.operation_id);
  // Pre-read session closed before Redis inspect; write session opens after Redis inspect.
  assert.ok(events.indexOf("close:0") < events.indexOf(`redis_inspect:${queueJobId}`));
  assert.ok(events.indexOf(`redis_inspect:${queueJobId}`) < events.indexOf("begin_rw:1"));
  // Strict lock ordering: media_assets -> processing_jobs -> outbox_events.
  assert.ok(events.indexOf("lock_asset:1") < events.indexOf("lock_job:1"));
  assert.ok(events.indexOf("lock_job:1") < events.indexOf("lock_outbox:1"));

  commitBehavior = "drop_match";
  const recovered = await service.redispatch({ projectId, jobIds: [jobId] });
  assert.equal(recovered[0]?.outcome, "redispatched");

  commitBehavior = "drop_unconfirmed";
  const unknown = await service.redispatch({ projectId, jobIds: [jobId, secondJobId] });
  assert.equal(unknown[0]?.outcome, "outcome_unknown");
  assert.ok(unknown[0]?.operation_id);
  assert.equal(unknown[1]?.outcome, "not_attempted");

  publisherAdvanced = true;
  const updateCount = events.filter((event) => event.startsWith("update_outbox:")).length;
  const changed = await service.redispatch({ projectId, jobIds: [jobId] });
  assert.equal(changed[0]?.outcome, "busy_or_changed");
  assert.equal(events.filter((event) => event.startsWith("update_outbox:")).length, updateCount);
});
