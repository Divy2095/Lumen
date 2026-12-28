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
  mediaRouteStorageOptions,
  resolveStorageRuntimeConfig,
  S3_PILOT_WORKER_CONCURRENCY,
  STORAGE_BACKEND_ENV,
  STORAGE_S3_BUCKET_ENV,
  STORAGE_S3_EXPECTED_BUCKET_OWNER_ENV,
  STORAGE_S3_REGION_ENV,
  STORAGE_S3_REQUEST_TIMEOUT_MS_ENV,
  STORAGE_S3_UPLOAD_TIMEOUT_MS_ENV,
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

it("defaults to local storage when STORAGE_BACKEND is absent or explicitly local", () => {
  assert.deepEqual(resolveStorageRuntimeConfig({}), { backend: "local" });
  assert.deepEqual(
    resolveStorageRuntimeConfig({ [STORAGE_BACKEND_ENV]: "local" }),
    { backend: "local" },
  );
  assert.deepEqual(
    resolveStorageRuntimeConfig({
      [STORAGE_BACKEND_ENV]: "local",
      [STORAGE_S3_BUCKET_ENV]: "",
    }),
    { backend: "local" },
  );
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

it("rejects S3 settings when STORAGE_BACKEND is absent or local", () => {
  assert.throws(
    () =>
      resolveStorageRuntimeConfig({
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
    env: {},
    createClient: () => {
      factoryCalls += 1;
      return createFakeSharedClient().client;
    },
  });
  assert.equal(runtime.backend, "local");
  assert.equal(factoryCalls, 0);
  assert.deepEqual(mediaRouteStorageOptions(runtime), {});
  assert.deepEqual(browserMediaRouteStorageOptions(runtime), {});
  assert.deepEqual(workerStorageOptions(runtime), {});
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
  assert.equal(runtime.remoteIoTimeoutMs, 20000);

  const mediaOpts = mediaRouteStorageOptions(runtime);
  assert.equal(mediaOpts.originalPublisher, runtime.originalPublisher);
  assert.equal(mediaOpts.objectReader, runtime.objectReader);
  assert.equal(mediaOpts.publicationTimeoutMs, 110000);

  const browserOpts = browserMediaRouteStorageOptions(runtime);
  assert.equal(browserOpts.objectReader, runtime.objectReader);

  const workerOpts = workerStorageOptions(runtime);
  assert.equal(workerOpts.objectReader, runtime.objectReader);
  assert.equal(workerOpts.outputPublisher, runtime.outputPublisher);
  assert.equal(workerOpts.concurrency, 1);
  assert.equal(workerOpts.remoteIoTimeoutMs, 20000);

  runtime.close();
  runtime.close();
  assert.equal(fake.getDestroyCount(), 1);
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
