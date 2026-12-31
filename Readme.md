# Lumen

Lumen is a media processing API for applications that handle video. Send it an MP4 and get back video metadata, a JPEG thumbnail, and smaller MP4 versions for playback. Your app decides who can upload and watch each video.

Use Lumen to add video processing to a course platform, media library, or internal tool. The [Lumen Web repository](https://github.com/Divy2095/lumen-web) contains the developer dashboard and Playground.

## How it works

```mermaid
flowchart LR
    A["Your app server"] -->|"Register and upload MP4"| B["Lumen API"]
    B -->|"Save original"| S[("Private S3 or local disk")]
    B -->|"Record asset and jobs"| P[("PostgreSQL")]
    P --> O["Outbox publisher"]
    O --> Q["Redis / BullMQ"]
    Q --> W["FFmpeg worker"]
    S -->|"Read original"| W
    W -->|"Save thumbnail and MP4 renditions"| S
    W -->|"Record results"| P
    A -->|"Check status and request outputs"| B
    S -->|"Stream requested output"| B
```

Uploading and processing are separate steps. Once the upload succeeds, your app can check the status of each output and download it as soon as it’s ready. Lumen supports 360p, 480p, 720p, and 1080p profiles, preserves the source aspect ratio, and skips profiles that would not make the source smaller. MP4 rendition downloads support byte ranges for seeking.

## Choose how to keep your videos

| Mode | Who stores and serves the finished video |
| --- | --- |
| **Hosted** | Lumen stores the original and outputs in its configured storage. Your app requests playback through Lumen. |
| **Process and Export** | Lumen processes the video. Your app downloads the outputs, saves them to its own storage, and serves playback from there. |

Hosted mode is the default. For export projects, ready files can be downloaded immediately and remain available for **24 hours after processing finishes**. Keep your own copy of the original before uploading. Confirm each output after saving it to your storage. Confirmation leaves the download window in place. Run the export cleanup worker to remove temporary originals and expired outputs.

Lumen supports local filesystem storage and private Amazon S3 buckets. Each upload keeps its recorded storage destination when the project’s default changes.

## Run Lumen locally

You’ll need **Node.js 24+**, npm, **FFmpeg and FFprobe**, and Docker Compose to run PostgreSQL and Redis. Run the commands below from the repository root.

Install dependencies and copy the example configuration:

```bash
npm ci
cp .env.example .env
```

In PowerShell, use `Copy-Item .env.example .env` for the copy step. Set `POSTGRES_PASSWORD` and `PGPASSWORD` to the same password in `.env`. Set `STORAGE_BACKEND=local` to try Lumen without an AWS account. When using S3, supply the bucket, region, and expected bucket owner using the settings in [`.env.example`](.env.example).

Start the database and queue, then check and apply the migrations:

```bash
docker compose --env-file .env -f compose.yaml up -d --wait
npm run db:migrate:status
node --env-file-if-exists=.env node_modules/node-pg-migrate/bin/node-pg-migrate.js up
```

Run each of these in a separate terminal:

```bash
npm run dev
npm run outbox:publisher
npm run worker
```

The API is available at `http://127.0.0.1:3000`. Open `/health` to check that the server is running and `/ready` to check its database connection. Export deployments also run `npm run export:cleanup` in a separate terminal.

### Create a project and an API key

From a private interactive terminal, create a project and use the returned project ID to issue a key:

```bash
npm run provision -- project:create --database lumen --role lumen --name "My project" --email developer@example.com
npm run provision -- key:issue --database lumen --role lumen --project-id "<project-id>" --name "Development"
```

Replace `<project-id>` with the returned ID. Save the key when it’s displayed and keep it on your server. The browser should use your app’s own authentication and playback route.

## Send your first video

| Step | Request |
| --- | --- |
| Register a file | `POST /v1/media` with the filename, MIME type `video/mp4`, and file size in bytes. |
| Upload it | `PUT /v1/media/:id/upload` with the raw MP4 bytes and the single-use token from registration. |
| Check the results | `GET /v1/media/:id` and read `output_status` to see which outputs are ready. |
| Download a thumbnail | `GET /v1/media/:id/thumbnail` |
| Download a rendition | `GET /v1/media/:id/renditions/:profile`, for example `720p`. |
| Confirm an export | `POST /v1/media/:id/export/confirm` after saving the output, with its `output_id` and `version`. |

Use `Authorization: Bearer <project-key>` for registration, status, downloads, and confirmation. Use the **upload token** as the bearer credential for the upload itself. The upload limit is **100 MiB**.

Use one of the SDKs from this repository:

- [Node SDK](sdk/node) requires Node.js 24+ and can be used from source or a local tarball. See the [JavaScript example](sdk/node/examples/process-video.mjs) or the [TypeScript example](sdk/node/examples/process-video.mts).
- [Python SDK](sdk/python) requires Python 3.11+ and has no runtime dependencies outside the standard library. See the [Python setup and example](sdk/python/README.md).

Any server-side language can call the HTTP endpoints directly.

## Development checks

- `npm run typecheck` checks the backend’s TypeScript.
- `npm test` runs database-free tests, including FFmpeg checks.
- `npm --prefix sdk/node test` builds and tests the Node SDK.
- The [integration Compose file](compose.test.yaml) uses disposable PostgreSQL, Redis, and local storage for pipeline tests.

Lumen is under active development. Processing status is available through polling. Signed completion webhooks are not delivered by the current runtime.
