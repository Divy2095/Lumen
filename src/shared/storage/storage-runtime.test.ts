import assert from "node:assert/strict";
import { it } from "node:test";
import {
  GetObjectCommand,
  HeadObjectCommand,
  PutObjectCommand,
} from "@aws-sdk/client-s3";
import { buildApp } from "../../app.js";
import {
  DEFAULT_S3_REQUEST_TIMEOUT_MS,
  DEFAULT_S3_UPLOAD_TIMEOUT_MS,
  MAX_S3_TIMEOUT_MS,
} from "./s3-original-storage.js";
import {
  browserMediaRouteStorageOptions,
  buildSharedS3ClientConfig,
  createSharedS3Client,
  createStorageRuntime,
  deriveImplicitStorageDestinationId,
  mediaRouteStorageOptions,
  resolveStorageRuntimeConfig,
  S3_PILOT_WORKER_CONCURRENCY,
  STORAGE_BACKEND_ENV,
  STORAGE_DEFAULT_DESTINATION_ID_ENV,
  STORAGE_DESTINATIONS_ENV,
  STORAGE_LEGACY_DESTINATION_ID_ENV,
  STORAGE_S3_BUCKET_ENV,
  STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV,
  STORAGE_S3_REGION_ENV,
  STORAGE_S3_REQUEST_TIMEOUT_MS_ENV,
  STORAGE_S3_UPLOAD_TIMEOUT_MS_ENV,
  UnconfiguredStorageDestinationError,
  workerStorageOptions,
  type SharedS3Client,
} from "./storage-runtime.js";

const validS3Env: NodeJS.ProcessEnv = {
  [STORAGE_BACKEND_ENV]: "s3",
  [STORAGE_S3_BUCKET_ENV]: "lumen-pilot-private",
  [STORAGE_S3_REGION_ENV]: "us-east-1",
  [STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV]: "123456789012",
};

const storageEnvKeys = [
  STORAGE_BACKEND_ENV,
  STORAGE_DESTINATIONS_ENV,
  STORAGE_DEFAULT_DESTINATION_ID_ENV,
  STORAGE_LEGACY_DESTINATION_ID_ENV,
  STORAGE_S3_BUCKET_ENV,
  STORAGE_S3_REGION_ENV,
  STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV,
  STORAGE_S3_REQUEST_TIMEOUT_MS_ENV,
  STORAGE_S3_UPLOAD_TIMEOUT_MS_ENV,
] as const;

function withEnv(
  overrides: Record<string, string | undefined>,
  fn: () => void,
): void {
  const previous = new Map<string, string | undefined>();
  for (const key of storageEnvKeys) {
    previous.set(key, process.env[key]);
    delete process.env[key];
  }
  for (const [key, value] of Object.entries(overrides)) {
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
  }
  try {
    fn();
  } finally {
    for (const [key, value] of previous.entries()) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
}

async function withEnvAsync(
  overrides: Record<string, string | undefined>,
  fn: () => Promise<void>,
): Promise<void> {
  const previous = new Map<string, string | undefined>();
  for (const key of storageEnvKeys) {
    previous.set(key, process.env[key]);
    delete process.env[key];
  }
  for (const [key, value] of Object.entries(overrides)) {
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
  }
  try {
    await fn();
  } finally {
    for (const [key, value] of previous.entries()) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
}

function createFakeSharedClient() {
  let destroyCount = 0;
  const commands: string[] = [];
  const client: SharedS3Client = {
    async send(
      command: PutObjectCommand | HeadObjectCommand | GetObjectCommand,
    ): Promise<any> {
      commands.push(command.constructor.name);
      throw new Error("fake client should not perform network I/O");
    },
    destroy() {
      destroyCount += 1;
    },
  };
  return {
    client,
    commands,
    getDestroyCount: () => destroyCount,
  };
}

it("defaults to managed S3 when STORAGE_BACKEND is absent and requires explicit local mode for local storage", () => {
  assert.throws(() => resolveStorageRuntimeConfig({}), /STORAGE_S3_BUCKET/);

  const implicitS3Env = { ...validS3Env };
  delete implicitS3Env[STORAGE_BACKEND_ENV];
  const implicitS3 = resolveStorageRuntimeConfig(implicitS3Env);
  assert.equal(implicitS3.backend, "s3");
  const expectedImplicitS3Id = deriveImplicitStorageDestinationId({
    backend: "s3",
    bucket: "lumen-pilot-private",
    region: "us-east-1",
    expectedBucketOwner: "123456789012",
  });
  assert.equal(implicitS3.defaultDestinationId, expectedImplicitS3Id);
  assert.equal(implicitS3.legacyDestinationId, null);
  assert.equal(implicitS3.hasS3Destinations, true);

  const localExplicit = resolveStorageRuntimeConfig({
    [STORAGE_BACKEND_ENV]: "local",
  });
  assert.equal(localExplicit.backend, "local");
  assert.equal(localExplicit.hasS3Destinations, false);
  assert.equal(localExplicit.legacyDestinationId, null);
  assert.equal(
    localExplicit.defaultDestinationId,
    deriveImplicitStorageDestinationId({ backend: "local", baseDir: "storage" }),
  );

  const localWithEmptyBucket = resolveStorageRuntimeConfig({
    [STORAGE_BACKEND_ENV]: "local",
    [STORAGE_S3_BUCKET_ENV]: "",
  });
  assert.equal(localWithEmptyBucket.backend, "local");
  assert.equal(localWithEmptyBucket.hasS3Destinations, false);
});

it("rejects invalid STORAGE_BACKEND values without echoing raw values", () => {
  for (const raw of ["", " local", "local ", "LOCAL", "s3 ", "S3", "gcs"]) {
    let message = "";
    assert.throws(
      () => resolveStorageRuntimeConfig({ [STORAGE_BACKEND_ENV]: raw }),
      (err: unknown) => {
        message = (err as Error).message;
        return /STORAGE_BACKEND must be "local" or "s3"/.test(message);
      },
    );
    if (raw.trim() && raw !== "local" && raw !== "s3") {
      assert.equal(message.includes(raw), false);
    }
  }
});

it("rejects S3 settings when STORAGE_BACKEND is local", () => {
  assert.throws(
    () =>
      resolveStorageRuntimeConfig({
        [STORAGE_BACKEND_ENV]: "local",
        [STORAGE_S3_BUCKET_ENV]: "lumen-pilot-private",
      }),
    /STORAGE_BACKEND must be "s3" when S3 settings are present/,
  );
  assert.throws(
    () =>
      resolveStorageRuntimeConfig({
        [STORAGE_BACKEND_ENV]: "local",
        [STORAGE_S3_REGION_ENV]: "us-east-1",
      }),
    /STORAGE_S3_REGION/,
  );
  assert.throws(
    () =>
      resolveStorageRuntimeConfig({
        [STORAGE_BACKEND_ENV]: "local",
        [STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV]: "123456789012",
      }),
    /STORAGE_S3_EXPECTED_BUCKET_OWNER/,
  );
});

it("validates required S3 settings and optional timeouts fail-fast", () => {
  const valid = resolveStorageRuntimeConfig(validS3Env);
  assert.equal(valid.backend, "s3");
  assert.equal(valid.workerConcurrency, S3_PILOT_WORKER_CONCURRENCY);
  assert.equal(valid.workerConcurrency, 1);
  assert.equal(valid.s3.bucket, "lumen-pilot-private");
  assert.equal(valid.s3.region, "us-east-1");
  assert.equal(valid.s3.expectedBucketOwner, "123456789012");
  assert.equal(valid.s3.requestTimeoutMs, DEFAULT_S3_REQUEST_TIMEOUT_MS);
  assert.equal(valid.s3.uploadTimeoutMs, DEFAULT_S3_UPLOAD_TIMEOUT_MS);
  assert.equal(Object.isFrozen(valid), true);
  assert.equal(Object.isFrozen(valid.s3), true);

  const withTimeouts = resolveStorageRuntimeConfig({
    ...validS3Env,
    [STORAGE_S3_REQUEST_TIMEOUT_MS_ENV]: "15000",
    [STORAGE_S3_UPLOAD_TIMEOUT_MS_ENV]: "60000",
  });
  assert.equal(withTimeouts.backend, "s3");
  assert.equal(withTimeouts.s3.requestTimeoutMs, 15000);
  assert.equal(withTimeouts.s3.uploadTimeoutMs, 60000);

  for (const missing of [
    STORAGE_S3_BUCKET_ENV,
    STORAGE_S3_REGION_ENV,
    STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV,
  ]) {
    const env = { ...validS3Env };
    delete env[missing];
    assert.throws(
      () => resolveStorageRuntimeConfig(env),
      new RegExp(missing),
    );
    assert.throws(
      () => resolveStorageRuntimeConfig({ ...validS3Env, [missing]: "" }),
      new RegExp(missing),
    );
    assert.throws(
      () =>
        resolveStorageRuntimeConfig({
          ...validS3Env,
          [missing]: ` ${validS3Env[missing]} `,
        }),
      new RegExp(missing),
    );
  }

  for (const bad of ["", "0", "-1", "1.5", " 100", "100 ", "abc", String(MAX_S3_TIMEOUT_MS + 1)]) {
    assert.throws(
      () =>
        resolveStorageRuntimeConfig({
          ...validS3Env,
          [STORAGE_S3_REQUEST_TIMEOUT_MS_ENV]: bad,
        }),
      /STORAGE_S3_REQUEST_TIMEOUT_MS/,
    );
    assert.throws(
      () =>
        resolveStorageRuntimeConfig({
          ...validS3Env,
          [STORAGE_S3_UPLOAD_TIMEOUT_MS_ENV]: bad,
        }),
      /STORAGE_S3_UPLOAD_TIMEOUT_MS/,
    );
  }

  assert.throws(
    () =>
      resolveStorageRuntimeConfig({
        ...validS3Env,
        [STORAGE_S3_BUCKET_ENV]: "127.0.0.1",
      }),
    /bucket/i,
  );
  assert.throws(
    () =>
      resolveStorageRuntimeConfig({
        ...validS3Env,
        [STORAGE_S3_REGION_ENV]: "invalid-region",
      }),
    /region/i,
  );
  assert.throws(
    () =>
      resolveStorageRuntimeConfig({
        ...validS3Env,
        [STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV]: "12345",
      }),
    /expectedBucketOwner/,
  );
});

it("keeps local runtime allocation-free and preserves default route/worker options", () => {
  let factoryCalls = 0;
  const runtime = createStorageRuntime({
    env: { [STORAGE_BACKEND_ENV]: "local" },
    createClient: () => {
      factoryCalls += 1;
      return createFakeSharedClient().client;
    },
  });
  assert.equal(runtime.backend, "local");
  assert.equal(runtime.hasS3Destinations, false);
  assert.equal(factoryCalls, 0);
  assert.deepEqual(mediaRouteStorageOptions(runtime), {
    storageRuntime: runtime,
  });
  assert.deepEqual(browserMediaRouteStorageOptions(runtime), {
    storageRuntime: runtime,
  });
  assert.deepEqual(workerStorageOptions(runtime), {
    storageRuntime: runtime,
  });
  runtime.close();
});

it("shares one SDK client across S3 adapters, bounds worker concurrency to 1, and closes idempotently", () => {
  const fake = createFakeSharedClient();
  let factoryCalls = 0;
  const runtime = createStorageRuntime({
    env: {
      ...validS3Env,
      [STORAGE_S3_REQUEST_TIMEOUT_MS_ENV]: "20000",
      [STORAGE_S3_UPLOAD_TIMEOUT_MS_ENV]: "90000",
    },
    createClient: () => {
      factoryCalls += 1;
      return fake.client;
    },
  });

  assert.equal(runtime.backend, "s3");
  assert.equal(factoryCalls, 1);
  assert.equal(runtime.workerConcurrency, 1);
  const resolved = runtime.resolveDestination(runtime.defaultDestinationId);
  assert.equal(resolved.backend, "s3");
  if (resolved.backend === "s3") {
    assert.equal(resolved.remoteIoTimeoutMs, 20000);
    assert.equal(resolved.publicationTimeoutMs, 110000);
  }

  assert.deepEqual(mediaRouteStorageOptions(runtime), {
    storageRuntime: runtime,
  });
  assert.deepEqual(browserMediaRouteStorageOptions(runtime), {
    storageRuntime: runtime,
  });
  assert.deepEqual(workerStorageOptions(runtime), {
    storageRuntime: runtime,
    concurrency: 1,
  });

  runtime.close();
  runtime.close();
  assert.equal(fake.getDestroyCount(), 1);
});

it("derives distinct implicit destination IDs when bucket or local path changes so pinned rows never retarget silently", () => {
  const bucketA = createStorageRuntime({
    env: {
      [STORAGE_S3_BUCKET_ENV]: "bucket-alpha",
      [STORAGE_S3_REGION_ENV]: "us-east-1",
      [STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV]: "123456789012",
    },
    createClient: () => createFakeSharedClient().client,
  });
  const bucketB = createStorageRuntime({
    env: {
      [STORAGE_S3_BUCKET_ENV]: "bucket-beta",
      [STORAGE_S3_REGION_ENV]: "us-east-1",
      [STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV]: "123456789012",
    },
    createClient: () => createFakeSharedClient().client,
  });
  assert.notEqual(bucketA.defaultDestinationId, bucketB.defaultDestinationId);
  assert.throws(
    () => bucketB.resolveDestination(bucketA.defaultDestinationId),
    UnconfiguredStorageDestinationError,
  );

  // Explicit multi-destination config keeps bucket-alpha readable while switching default to bucket-beta.
  const migrated = createStorageRuntime({
    env: {
      [STORAGE_DEFAULT_DESTINATION_ID_ENV]: bucketB.defaultDestinationId,
      [STORAGE_LEGACY_DESTINATION_ID_ENV]: bucketA.defaultDestinationId,
      [STORAGE_DESTINATIONS_ENV]: JSON.stringify({
        [bucketA.defaultDestinationId]: {
          backend: "s3",
          bucket: "bucket-alpha",
          region: "us-east-1",
          expectedBucketOwner: "123456789012",
        },
        [bucketB.defaultDestinationId]: {
          backend: "s3",
          bucket: "bucket-beta",
          region: "us-east-1",
          expectedBucketOwner: "123456789012",
        },
      }),
    },
    createClient: () => createFakeSharedClient().client,
  });
  assert.equal(
    migrated.resolveDestination(bucketA.defaultDestinationId).id,
    bucketA.defaultDestinationId,
  );
  assert.equal(migrated.resolveDestination(null).id, bucketA.defaultDestinationId);

  const localA = resolveStorageRuntimeConfig({
    [STORAGE_BACKEND_ENV]: "local",
    STORAGE_BASE_DIR: "/tmp/lumen-a",
  });
  const localB = resolveStorageRuntimeConfig({
    [STORAGE_BACKEND_ENV]: "local",
    STORAGE_BASE_DIR: "/tmp/lumen-b",
  });
  assert.notEqual(localA.defaultDestinationId, localB.defaultDestinationId);

  bucketA.close();
  bucketB.close();
  migrated.close();
});

it("enforces worker concurrency 1 whenever any destination is S3 and rejects invalid multi-destination configs", () => {
  const mixedLocalDefault = createStorageRuntime({
    env: {
      [STORAGE_BACKEND_ENV]: "local",
      [STORAGE_DEFAULT_DESTINATION_ID_ENV]: "local-main",
      [STORAGE_LEGACY_DESTINATION_ID_ENV]: "local-main",
      [STORAGE_DESTINATIONS_ENV]: JSON.stringify({
        "local-main": { backend: "local" },
        "s3-customer": {
          backend: "s3",
          bucket: "customer-bucket",
          region: "us-west-2",
          expectedBucketOwner: "123456789012",
        },
      }),
    },
    createClient: () => createFakeSharedClient().client,
  });
  assert.equal(mixedLocalDefault.backend, "local");
  assert.equal(mixedLocalDefault.hasS3Destinations, true);
  assert.equal(mixedLocalDefault.workerConcurrency, 1);
  assert.equal(workerStorageOptions(mixedLocalDefault).concurrency, 1);
  mixedLocalDefault.close();

  // Default cannot be local without explicit STORAGE_BACKEND=local.
  assert.throws(
    () =>
      resolveStorageRuntimeConfig({
        [STORAGE_DEFAULT_DESTINATION_ID_ENV]: "local-main",
        [STORAGE_DESTINATIONS_ENV]: JSON.stringify({
          "local-main": { backend: "local" },
        }),
      }),
    /STORAGE_BACKEND is "local"/,
  );
  // Unknown legacy destination fails fast.
  assert.throws(
    () =>
      resolveStorageRuntimeConfig({
        ...validS3Env,
        [STORAGE_LEGACY_DESTINATION_ID_ENV]: "missing-legacy",
      }),
    /STORAGE_LEGACY_DESTINATION_ID/,
  );
  // Cannot mix single-destination S3 env vars with STORAGE_DESTINATIONS.
  assert.throws(
    () =>
      resolveStorageRuntimeConfig({
        ...validS3Env,
        [STORAGE_DEFAULT_DESTINATION_ID_ENV]: "s3-main",
        [STORAGE_DESTINATIONS_ENV]: JSON.stringify({
          "s3-main": {
            backend: "s3",
            bucket: "b1",
            region: "us-east-1",
            expectedBucketOwner: "123456789012",
          },
        }),
      }),
    /cannot be combined/,
  );
});

it("configures shared S3Client with no retries, no redirects, and enforceable timeouts", async () => {
  const parsed = resolveStorageRuntimeConfig({
    ...validS3Env,
    [STORAGE_S3_REQUEST_TIMEOUT_MS_ENV]: "25000",
    [STORAGE_S3_UPLOAD_TIMEOUT_MS_ENV]: "90000",
  });
  assert.equal(parsed.backend, "s3");

  const clientConfig = buildSharedS3ClientConfig(parsed.s3);
  assert.deepEqual(clientConfig, {
    region: "us-east-1",
    maxAttempts: 1,
    requestChecksumCalculation: "WHEN_REQUIRED",
    responseChecksumValidation: "WHEN_REQUIRED",
    followRegionRedirects: false,
    ignoreConfiguredEndpointUrls: true,
    requestHandler: {
      connectionTimeout: 10_000,
      requestTimeout: 90_000,
      socketTimeout: 25_000,
      throwOnRequestTimeout: true,
    },
  });

  const client = createSharedS3Client(parsed.s3);
  try {
    assert.equal(await client.config.region(), "us-east-1");
    assert.equal(await client.config.maxAttempts(), 1);
    assert.equal(
      await client.config.requestChecksumCalculation(),
      "WHEN_REQUIRED",
    );
    assert.equal(
      await client.config.responseChecksumValidation(),
      "WHEN_REQUIRED",
    );
    assert.equal(client.config.followRegionRedirects, false);
    assert.equal(client.config.endpoint, undefined);
  } finally {
    client.destroy();
  }
});

it("fails fast in buildApp on invalid S3 env when database routes are enabled, and skips storage when skipDatabase is true", async () => {
  withEnv(
    {
      [STORAGE_BACKEND_ENV]: "s3",
      [STORAGE_S3_BUCKET_ENV]: "lumen-pilot-private",
    },
    () => {
      assert.throws(() => buildApp({ logger: false }), /STORAGE_S3_REGION/);
    },
  );

  await withEnvAsync(
    {
      [STORAGE_BACKEND_ENV]: "s3",
      [STORAGE_S3_BUCKET_ENV]: "lumen-pilot-private",
    },
    async () => {
      const app = buildApp({ skipDatabase: true, logger: false });
      try {
        const response = await app.inject({ method: "GET", url: "/health" });
        assert.equal(response.statusCode, 200);
      } finally {
        await app.close();
      }
    },
  );
});

it("leaves caller-owned storageRuntime open when buildApp closes", async () => {
  const fake = createFakeSharedClient();
  const runtime = createStorageRuntime({
    env: validS3Env,
    createClient: () => fake.client,
  });

  const app = buildApp({ logger: false, storageRuntime: runtime });
  await app.close();
  assert.equal(fake.getDestroyCount(), 0);
  runtime.close();
  assert.equal(fake.getDestroyCount(), 1);
});

it("closes owned storageRuntime if app.close runs after startup without calling ready", async () => {
  await withEnvAsync(validS3Env, async () => {
    const app = buildApp({ logger: false });
    await app.close();
  });
});
