# Lumen Media Python SDK

Server-side synchronous Python client for the Lumen Media API, using only the Python standard library.

## Runtime Requirements

- Python **3.11+**
- Zero third-party runtime dependencies

## Usage Without Installing

From the repository root, add `sdk/python/src` to `PYTHONPATH`:

```bash
PYTHONPATH=sdk/python/src python sdk/python/examples/process_video.py path/to/video.mp4 thumbnail.jpg
```

On Windows PowerShell:

```powershell
$env:PYTHONPATH = "sdk/python/src"
python sdk/python/examples/process_video.py path\to\video.mp4 thumbnail.jpg
```

## Capabilities

- `get_project()`: read authenticated project settings (`hosted` vs `export` mode)
- `register_media(...)`: register an MP4 upload intent and receive a single-use upload token
- `upload_media(...)`: stream an MP4 from a file path or `BinaryUpload(stream, byte_length)` using the upload token
- `get_media(asset_id)`: read current asset metadata, export lifecycle, and output status
- `wait_for_output(asset_id, target, ...)`: bounded polling with total deadline for `ready`, `failed`, `skipped`, `expired`, or `unknown` outputs
- `download_thumbnail(...)` / `download_rendition(...)`: stream outputs to a binary handle or atomically stage and hard-link to a file path without overwriting existing files
- `confirm_export_output(asset_id, output_id, version)`: idempotently confirm receipt of an exact export output ID and version

## Safety & Error Semantics

- API keys (`api_key`) are kept strictly separate from single-use upload tokens (`upload_token`) and are omitted from errors and `repr()`.
- Server error `api_code` values are filtered to an allowlist of known Lumen error codes, and raw HTTP/caller-stream exception chains are suppressed so echoed credentials or malformed status lines do not leak in tracebacks.
- Requests never follow HTTP redirects and always construct canonical same-origin paths rather than trusting server-supplied URLs.
- Write operations (`register_media`, `upload_media`, `confirm_export_output`) are never retried automatically; ambiguous failures raise `LumenError(code="outcome_unknown", ...)` with `asset_id` when available for recovery checks via `get_media()`.
- Downloads verify HTTP `200`, expected `Content-Type`, `Content-Length`, and complete transfer before atomically linking to a new file path.

## Timeout & Streaming Limits

- Once a TCP/TLS connection is established, per-request deadlines enforce an aggregate socket I/O timeout using both socket timeouts and a timer-driven socket shutdown watchdog (covering slow-drip HTTP responses even when `Connection: close` detaches `http.client` connection state).
- OS-level DNS resolution (`socket.getaddrinfo`) during connection setup is blocking in Python's standard library and is not interrupted by socket timeouts or the watchdog.
- Caller-provided synchronous streams (`BinaryUpload.stream.read` and destination `stream.write`) execute in the caller thread and cannot be preempted by the socket watchdog if the stream itself blocks indefinitely.
