from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import os
from pathlib import Path
import socket
import sys
import tempfile
import threading
import time
import traceback
from typing import Any, Callable
import unittest

SDK_SRC = Path(__file__).resolve().parents[1] / "src"
if str(SDK_SRC) not in sys.path:
    sys.path.insert(0, str(SDK_SRC))

from lumen_media import (  # noqa: E402
    BinaryUpload,
    ExpiredOutputStatus,
    LumenClient,
    LumenError,
    ReadyOutputStatus,
    RegisterMediaInput,
    RenditionTarget,
    SkippedOutputStatus,
    ThumbnailTarget,
    TranscodingConfig,
)

ASSET_ID = "30d39bd9-249c-439b-a1a0-bdae383c34d0"
PROJECT_ID = "70d39bd9-249c-439b-a1a0-bdae383c34d0"
OUTPUT_ID = "40d39bd9-249c-439b-a1a0-bdae383c34d0"
EXPIRED_OUTPUT_ID = "50d39bd9-249c-439b-a1a0-bdae383c34d0"
API_KEY = "fixture-project-secret-key"
UPLOAD_TOKEN = "fixture-upload-secret-token"
PROJECT_AUTH = f"Bearer {API_KEY}"
UPLOAD_AUTH = f"Bearer {UPLOAD_TOKEN}"
ASSET_PATH = f"/v1/media/{ASSET_ID}"

BASE_ASSET: dict[str, Any] = {
    "id": ASSET_ID,
    "project_id": PROJECT_ID,
    "original_filename": "clip.mp4",
    "mime_type": "video/mp4",
    "file_size_bytes": 4,
    "uploaded_bytes": 0,
    "created_at": "2026-01-01T00:00:00Z",
    "status": "uploading",
}

REGISTRATION_PAYLOAD: dict[str, Any] = {
    **BASE_ASSET,
    "upload_token": UPLOAD_TOKEN,
    "upload_url": f"{ASSET_PATH}/upload",
    "upload_expires_at": "2026-01-01T01:00:00Z",
}

READY_ASSET: dict[str, Any] = {
    **BASE_ASSET,
    "status": "ready",
    "uploaded_bytes": 4,
}


def send_json(handler: BaseHTTPRequestHandler, status: int, payload: Any) -> None:
    body = json.dumps(payload).encode("utf-8")
    handler.send_response(status)
    handler.send_header("Content-Type", "application/json")
    handler.send_header("Content-Length", str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)


def read_request_body(handler: BaseHTTPRequestHandler) -> bytes:
    raw_len = handler.headers.get("Content-Length")
    if not raw_len:
        return b""
    length = int(raw_len)
    remaining = length
    chunks: list[bytes] = []
    while remaining > 0:
        chunk = handler.rfile.read(remaining)
        if not chunk:
            break
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


class _FixtureServer:
    def __init__(self, dispatch: Callable[[BaseHTTPRequestHandler], None]) -> None:
        outer = self
        self.failures: list[BaseException] = []

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: object) -> None:
                return

            def _handle(self) -> None:
                try:
                    dispatch(self)
                except BaseException as exc:  # pragma: no cover - asserted in cleanup
                    outer.failures.append(exc)
                    try:
                        self.connection.close()
                    except OSError:
                        pass

            def do_GET(self) -> None:
                self._handle()

            def do_POST(self) -> None:
                self._handle()

            def do_PUT(self) -> None:
                self._handle()

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        host, port = self.server.server_address
        self.base_url = f"http://{host}:{port}"

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2.0)


class LumenClientTests(unittest.TestCase):
    def _start_fixture(
        self,
        dispatch: Callable[[BaseHTTPRequestHandler], None],
        *,
        timeout: float = 5.0,
    ) -> tuple[_FixtureServer, LumenClient]:
        srv = _FixtureServer(dispatch)
        self.addCleanup(srv.close)
        self.addCleanup(lambda: self.assertEqual(srv.failures, []))
        client = LumenClient(base_url=srv.base_url, api_key=API_KEY, timeout=timeout)
        self.addCleanup(client.close)
        return srv, client

    def test_validates_base_url_and_api_key_and_hides_secrets(self) -> None:
        for bad_url in (
            "",
            "ftp://example.com",
            "https://user:pass@example.com",
            "https://example.com?a=1",
            "https://example.com#frag",
            "https://example.com/path with space",
        ):
            with self.assertRaises(LumenError) as ctx:
                LumenClient(base_url=bad_url, api_key=API_KEY)
            self.assertEqual(ctx.exception.code, "invalid_base_url")
            self.assertNotIn(API_KEY, str(ctx.exception))

        for bad_key in ("", "has space", "line\nbreak"):
            with self.assertRaises(LumenError) as ctx:
                LumenClient(base_url="http://127.0.0.1:8080", api_key=bad_key)
            self.assertEqual(ctx.exception.code, "invalid_key")

        client = LumenClient(base_url="http://127.0.0.1:8080/", api_key=API_KEY)
        self.assertNotIn(API_KEY, repr(client))

    def test_register_stream_upload_path_and_handle_and_poll_output(self) -> None:
        counts = {"posts": 0, "uploads": 0, "reads": 0}
        lock = threading.Lock()

        def dispatch(handler: BaseHTTPRequestHandler) -> None:
            if handler.command == "POST":
                self.assertEqual(handler.path, "/v1/media")
                self.assertEqual(handler.headers.get("Authorization"), PROJECT_AUTH)
                body = json.loads(read_request_body(handler).decode("utf-8"))
                self.assertEqual(body["original_filename"], "clip.mp4")
                self.assertEqual(body["mime_type"], "video/mp4")
                self.assertEqual(body["file_size_bytes"], 4)
                self.assertEqual(body["transcoding"], {"profiles": ["360p"]})
                with lock:
                    counts["posts"] += 1
                send_json(handler, 201, REGISTRATION_PAYLOAD)
                return

            if handler.command == "PUT":
                self.assertEqual(handler.path, REGISTRATION_PAYLOAD["upload_url"])
                self.assertEqual(handler.headers.get("Authorization"), UPLOAD_AUTH)
                self.assertEqual(handler.headers.get("Content-Type"), "video/mp4")
                self.assertEqual(handler.headers.get("Content-Length"), "4")
                self.assertEqual(read_request_body(handler), b"test")
                with lock:
                    counts["uploads"] += 1
                send_json(handler, 200, READY_ASSET)
                return

            self.assertEqual(handler.command, "GET")
            self.assertEqual(handler.path, ASSET_PATH)
            self.assertEqual(handler.headers.get("Authorization"), PROJECT_AUTH)
            with lock:
                counts["reads"] += 1
                read_no = counts["reads"]
            if read_no == 1:
                send_json(handler, 503, {"error": "temporary"})
                return
            rendition_entry = (
                {"profile": "360p", "state": "pending"}
                if read_no == 2
                else {"profile": "360p", "state": "ready", "url": f"{ASSET_PATH}/renditions/360p"}
            )
            send_json(
                handler,
                200,
                {
                    **READY_ASSET,
                    "output_status": {
                        "thumbnail": {"state": "unknown"},
                        "renditions": [rendition_entry],
                    },
                },
            )

        _, client = self._start_fixture(dispatch)
        with tempfile.TemporaryDirectory(prefix="lumen-py-sdk-") as tmp:
            video_path = Path(tmp) / "clip.mp4"
            video_path.write_bytes(b"test")

            reg = client.register_media(
                RegisterMediaInput(
                    original_filename="clip.mp4",
                    file_size_bytes=4,
                    transcoding=TranscodingConfig(profiles=("360p",)),
                )
            )
            self.assertEqual(reg.id, ASSET_ID)
            self.assertNotIn(UPLOAD_TOKEN, repr(reg))

            uploaded_from_path = client.upload_media(reg, video_path)
            self.assertEqual(uploaded_from_path.status, "ready")

            # Stream upload from an in-memory binary handle with explicit byte_length.
            uploaded_from_stream = client.upload_media(reg, BinaryUpload(io.BytesIO(b"test"), 4))
            self.assertEqual(uploaded_from_stream.status, "ready")

            # Mismatched length fails before sending any HTTP request.
            with self.assertRaises(LumenError) as len_err:
                client.upload_media(reg, BinaryUpload(io.BytesIO(b""), 5))
            self.assertEqual(len_err.exception.code, "invalid_upload_length")
            self.assertEqual(len_err.exception.asset_id, ASSET_ID)

            # Text-mode handle fails before sending any HTTP request.
            with self.assertRaises(LumenError) as text_err:
                client.upload_media(reg, BinaryUpload(io.StringIO("test"), 4))  # type: ignore[arg-type]
            self.assertEqual(text_err.exception.code, "invalid_upload_input")

            result = client.wait_for_output(
                ASSET_ID,
                RenditionTarget(profile="360p"),
                timeout=5.0,
                poll_interval=0.01,
            )
            self.assertIsInstance(result, ReadyOutputStatus)
            self.assertEqual(result.state, "ready")

        self.assertEqual(counts, {"posts": 1, "uploads": 2, "reads": 3})

    def test_uncertain_writes_do_not_retry_and_never_leak_credentials(self) -> None:
        methods: list[str] = []

        def dispatch(handler: BaseHTTPRequestHandler) -> None:
            methods.append(handler.command)
            if handler.command == "POST" and handler.path == "/v1/media":
                handler.connection.close()
                return
            if handler.command == "PUT":
                read_request_body(handler)
                send_json(handler, 409, {"error": "upload_in_progress_or_consumed"})
                return
            if handler.command == "POST" and handler.path == f"{ASSET_PATH}/export/confirm":
                read_request_body(handler)
                send_json(handler, 500, {"error": "internal_error"})
                return
            send_json(handler, 404, {"error": "not_found"})

        _, client = self._start_fixture(dispatch)

        with self.assertRaises(LumenError) as reg_err:
            client.register_media(RegisterMediaInput(original_filename="clip.mp4", file_size_bytes=4))
        self.assertEqual(reg_err.exception.code, "outcome_unknown")
        self.assertIsNone(reg_err.exception.asset_id)
        self.assertNotIn(API_KEY, str(reg_err.exception))

        reg = client.register_media if False else None
        _ = reg
        # Construct valid registration fixture to test uncertain upload and export confirm.
        from lumen_media._validation import read_registration  # noqa: E402

        reg_obj = read_registration(REGISTRATION_PAYLOAD)
        with self.assertRaises(LumenError) as up_err:
            client.upload_media(reg_obj, BinaryUpload(io.BytesIO(b"test"), 4))
        self.assertEqual(up_err.exception.code, "outcome_unknown")
        self.assertEqual(up_err.exception.asset_id, ASSET_ID)
        self.assertNotIn(UPLOAD_TOKEN, str(up_err.exception))
        self.assertNotIn(API_KEY, str(up_err.exception))

        with self.assertRaises(LumenError) as confirm_err:
            client.confirm_export_output(ASSET_ID, OUTPUT_ID, 1)
        self.assertEqual(confirm_err.exception.code, "outcome_unknown")
        self.assertEqual(confirm_err.exception.asset_id, ASSET_ID)
        self.assertNotIn(API_KEY, str(confirm_err.exception))

        self.assertEqual(methods, ["POST", "PUT", "POST"])

    def test_short_upload_stream_mid_transfer_raises_outcome_unknown(self) -> None:
        from lumen_media._validation import read_registration  # noqa: E402

        def dispatch(handler: BaseHTTPRequestHandler) -> None:
            self.assertEqual(handler.command, "PUT")
            self.assertEqual(handler.path, REGISTRATION_PAYLOAD["upload_url"])
            try:
                body = read_request_body(handler)
            except (BrokenPipeError, ConnectionAbortedError, ConnectionResetError):
                # Client deliberately closes the socket mid-transfer after short stream EOF.
                handler.close_connection = True
                return
            if len(body) < 4:
                handler.close_connection = True
                return
            send_json(handler, 200, READY_ASSET)

        _, client = self._start_fixture(dispatch)
        reg = read_registration(REGISTRATION_PAYLOAD)
        # Declares 4 bytes, but stream yields only 2 bytes.
        with self.assertRaises(LumenError) as err:
            client.upload_media(reg, BinaryUpload(io.BytesIO(b"ab"), 4))
        self.assertEqual(err.exception.code, "outcome_unknown")
        self.assertEqual(err.exception.asset_id, ASSET_ID)
        self.assertNotIn(UPLOAD_TOKEN, repr(err.exception))

    def test_bounded_polling_terminal_states_and_deadline_enforcement(self) -> None:
        reads = 0

        def dispatch(handler: BaseHTTPRequestHandler) -> None:
            nonlocal reads
            reads += 1
            if reads == 1:
                send_json(handler, 200, READY_ASSET)
                return
            if reads == 2:
                send_json(handler, 401, {"error": "unauthorized"})
                return
            if reads == 3:
                send_json(
                    handler,
                    200,
                    {
                        **READY_ASSET,
                        "output_status": {
                            "thumbnail": {"state": "skipped", "reason": "known_skip"},
                            "renditions": [],
                        },
                    },
                )
                return
            # Simulate a server that stalls longer than the polling deadline.
            time.sleep(0.35)

        _, client = self._start_fixture(dispatch, timeout=5.0)
        target = ThumbnailTarget()

        with self.assertRaises(LumenError) as unsupported:
            client.wait_for_output(ASSET_ID, target)
        self.assertEqual(unsupported.exception.code, "unsupported_backend")

        with self.assertRaises(LumenError) as unauth:
            client.wait_for_output(ASSET_ID, target)
        self.assertEqual(unauth.exception.code, "http_error")
        self.assertEqual(unauth.exception.status, 401)
        self.assertEqual(unauth.exception.api_code, "unauthorized")

        skipped = client.wait_for_output(ASSET_ID, target)
        self.assertEqual(skipped, SkippedOutputStatus(reason="known_skip"))

        start = time.monotonic()
        with self.assertRaises(LumenError) as timed_out:
            client.wait_for_output(ASSET_ID, target, timeout=0.08, poll_interval=0.02, request_timeout=5.0)
        elapsed = time.monotonic() - start
        self.assertEqual(timed_out.exception.code, "wait_timeout")
        self.assertEqual(timed_out.exception.asset_id, ASSET_ID)
        self.assertLess(elapsed, 0.3)

    def test_downloads_atomic_non_overwriting_and_rejects_partial_or_bad_headers(self) -> None:
        scenario = {"mode": "ok_jpeg"}

        def dispatch(handler: BaseHTTPRequestHandler) -> None:
            self.assertEqual(handler.headers.get("Authorization"), PROJECT_AUTH)
            mode = scenario["mode"]
            if mode == "ok_jpeg":
                handler.send_response(200)
                handler.send_header("Content-Type", "image/jpeg; charset=binary")
                handler.send_header("Content-Length", "4")
                handler.end_headers()
                handler.wfile.write(b"jpeg")
                return
            if mode == "ok_mp4":
                handler.send_response(200)
                handler.send_header("Content-Type", "video/mp4")
                handler.send_header("Content-Length", "4")
                handler.end_headers()
                handler.wfile.write(b"mp4!")
                return
            if mode == "partial_eof":
                handler.send_response(200)
                handler.send_header("Content-Type", "video/mp4")
                handler.send_header("Content-Length", "50")
                handler.end_headers()
                handler.wfile.write(b"part")
                handler.wfile.flush()
                handler.connection.close()
                return
            if mode == "wrong_ct":
                handler.send_response(200)
                handler.send_header("Content-Type", "text/plain")
                handler.send_header("Content-Length", "4")
                handler.end_headers()
                handler.wfile.write(b"text")
                return
            if mode == "status_206":
                handler.send_response(206)
                handler.send_header("Content-Type", "video/mp4")
                handler.send_header("Content-Length", "4")
                handler.end_headers()
                handler.wfile.write(b"mp4!")
                return
            if mode == "conflicting_cl":
                handler.send_response(200)
                handler.send_header("Content-Type", "video/mp4")
                handler.send_header("Content-Length", "4")
                handler.send_header("Content-Length", "8")
                handler.end_headers()
                handler.wfile.write(b"mp4!")
                return

        _, client = self._start_fixture(dispatch)
        with tempfile.TemporaryDirectory(prefix="lumen-py-dl-") as tmp:
            tmp_dir = Path(tmp)
            thumb_dest = tmp_dir / "thumbnail.jpg"
            client.download_thumbnail(ASSET_ID, thumb_dest)
            self.assertEqual(thumb_dest.read_bytes(), b"jpeg")

            # Existing destination must not be overwritten.
            with self.assertRaises(FileExistsError):
                client.download_thumbnail(ASSET_ID, thumb_dest)
            self.assertEqual(thumb_dest.read_bytes(), b"jpeg")

            # Stream destination works.
            scenario["mode"] = "ok_mp4"
            sink = io.BytesIO()
            client.download_rendition(ASSET_ID, "360p", sink)
            self.assertEqual(sink.getvalue(), b"mp4!")

            # Partial/truncated response raises transport_error and leaves no staging artifacts.
            scenario["mode"] = "partial_eof"
            incomplete_dest = tmp_dir / "incomplete.mp4"
            with self.assertRaises(LumenError) as partial_err:
                client.download_rendition(ASSET_ID, "360p", incomplete_dest)
            self.assertEqual(partial_err.exception.code, "transport_error")
            self.assertEqual([p.name for p in tmp_dir.iterdir()], ["thumbnail.jpg"])

            # Wrong Content-Type rejected.
            scenario["mode"] = "wrong_ct"
            with self.assertRaises(LumenError) as ct_err:
                client.download_rendition(ASSET_ID, "360p", tmp_dir / "bad_ct.mp4")
            self.assertEqual(ct_err.exception.code, "invalid_response")

            # Unexpected 206 Partial Content rejected.
            scenario["mode"] = "status_206"
            with self.assertRaises(LumenError) as p_err:
                client.download_rendition(ASSET_ID, "360p", tmp_dir / "bad_206.mp4")
            self.assertEqual(p_err.exception.code, "invalid_response")

            # Conflicting Content-Length headers rejected.
            scenario["mode"] = "conflicting_cl"
            with self.assertRaises(LumenError) as cl_err:
                client.download_rendition(ASSET_ID, "360p", tmp_dir / "bad_cl.mp4")
            self.assertEqual(cl_err.exception.code, "invalid_response")

            self.assertEqual([p.name for p in tmp_dir.iterdir()], ["thumbnail.jpg"])

    def test_never_follows_redirects_or_trusts_supplied_urls(self) -> None:
        from lumen_media._validation import read_registration  # noqa: E402

        requested_paths: list[str] = []

        def dispatch(handler: BaseHTTPRequestHandler) -> None:
            requested_paths.append(handler.path)
            if handler.path == ASSET_PATH:
                send_json(
                    handler,
                    200,
                    {
                        **READY_ASSET,
                        "output_status": {
                            "thumbnail": {"state": "ready", "url": "https://evil.example/steal-key"},
                            "renditions": [],
                        },
                    },
                )
                return
            if handler.path == f"{ASSET_PATH}/thumbnail":
                handler.send_response(302)
                handler.send_header("Location", "https://evil.example/redirected")
                handler.send_header("Content-Length", "0")
                handler.end_headers()
                return
            send_json(handler, 404, {"error": "not_found"})

        _, client = self._start_fixture(dispatch)
        asset = client.get_media(ASSET_ID)
        self.assertIsNotNone(asset.output_status)
        assert asset.output_status is not None
        self.assertIsInstance(asset.output_status.thumbnail, ReadyOutputStatus)

        # download_thumbnail ignores output_status.thumbnail.url and uses canonical same-origin path,
        # and does not follow the 302 redirect.
        with self.assertRaises(LumenError) as redir_err:
            client.download_thumbnail(ASSET_ID, io.BytesIO())
        self.assertEqual(redir_err.exception.code, "http_error")
        self.assertEqual(redir_err.exception.status, 302)

        # Untrusted upload_url is rejected before making any network request.
        bad_reg = read_registration(REGISTRATION_PAYLOAD)
        from dataclasses import replace  # noqa: E402

        tampered = replace(bad_reg, upload_url="/redirect-target")
        with self.assertRaises(LumenError) as up_err:
            client.upload_media(tampered, BinaryUpload(io.BytesIO(b"test"), 4))
        self.assertEqual(up_err.exception.code, "invalid_response")
        self.assertEqual(requested_paths, [ASSET_PATH, f"{ASSET_PATH}/thumbnail"])

    def test_project_read_export_confirmation_and_expired_terminal_state(self) -> None:
        confirms = 0

        def dispatch(handler: BaseHTTPRequestHandler) -> None:
            nonlocal confirms
            self.assertEqual(handler.headers.get("Authorization"), PROJECT_AUTH)
            if handler.command == "GET" and handler.path == "/v1/project":
                send_json(
                    handler,
                    200,
                    {"id": PROJECT_ID, "name": "Pilot", "status": "active", "processing_mode": "export"},
                )
                return
            if handler.command == "POST" and handler.path == f"{ASSET_PATH}/export/confirm":
                body = json.loads(read_request_body(handler).decode("utf-8"))
                if body["output_id"] == EXPIRED_OUTPUT_ID:
                    send_json(handler, 410, {"error": "export_expired", "message": "Expired"})
                    return
                if body["version"] == 99:
                    send_json(handler, 409, {"error": "invalid_processing_mode"})
                    return
                confirms += 1
                send_json(
                    handler,
                    200,
                    {
                        "asset_id": ASSET_ID,
                        "output_id": body["output_id"],
                        "version": body["version"],
                        "output_type": "thumbnail",
                        "logical_key": "thumbnail_default",
                        "confirmed_at": "2026-01-01T00:05:00.000Z",
                        "expires_at": "2026-01-02T00:00:00.000Z",
                    },
                )
                return
            if handler.command == "GET" and handler.path == ASSET_PATH:
                send_json(
                    handler,
                    200,
                    {
                        **READY_ASSET,
                        "processing_mode": "export",
                        "export": {
                            "state": "expired",
                            "settled_at": "2026-01-01T00:00:00.000Z",
                            "expires_at": "2026-01-02T00:00:00.000Z",
                            "expired_at": "2026-01-02T00:00:01.000Z",
                            "original_deleted_at": "2026-01-01T00:01:00.000Z",
                            "outputs_deleted_at": None,
                        },
                        "output_status": {
                            "thumbnail": {
                                "state": "expired",
                                "reason": "export_expired",
                                "output_id": EXPIRED_OUTPUT_ID,
                                "version": 1,
                                "confirmed_at": None,
                            },
                            "renditions": [
                                {
                                    "profile": "360p",
                                    "state": "ready",
                                    "url": f"{ASSET_PATH}/renditions/360p",
                                    "output_id": OUTPUT_ID,
                                    "version": 2,
                                    "confirmed_at": None,
                                }
                            ],
                        },
                    },
                )
                return
            if handler.command == "GET" and handler.path == f"{ASSET_PATH}/thumbnail":
                send_json(handler, 410, {"error": "export_expired"})
                return
            send_json(handler, 404, {"error": "not_found"})

        _, client = self._start_fixture(dispatch)
        project = client.get_project()
        self.assertEqual(project.processing_mode, "export")
        self.assertFalse(hasattr(client, "set_project_processing_mode"))

        confirmed = client.confirm_export_output(ASSET_ID, OUTPUT_ID, 2)
        self.assertEqual(confirmed.output_id, OUTPUT_ID)
        self.assertEqual(confirmed.version, 2)
        self.assertEqual(confirms, 1)

        with self.assertRaises(LumenError) as exp_err:
            client.confirm_export_output(ASSET_ID, EXPIRED_OUTPUT_ID, 1)
        self.assertEqual(exp_err.exception.code, "http_error")
        self.assertEqual(exp_err.exception.status, 410)
        self.assertEqual(exp_err.exception.api_code, "export_expired")

        # 409 on export confirm is deterministic invalid_processing_mode, not outcome_unknown.
        with self.assertRaises(LumenError) as mode_err:
            client.confirm_export_output(ASSET_ID, OUTPUT_ID, 99)
        self.assertEqual(mode_err.exception.code, "http_error")
        self.assertEqual(mode_err.exception.status, 409)
        self.assertEqual(mode_err.exception.api_code, "invalid_processing_mode")

        expired_thumb = client.wait_for_output(ASSET_ID, ThumbnailTarget(), poll_interval=0.01)
        self.assertEqual(
            expired_thumb,
            ExpiredOutputStatus(
                reason="export_expired",
                output_id=EXPIRED_OUTPUT_ID,
                version=1,
                confirmed_at=None,
            ),
        )

        with self.assertRaises(LumenError) as dl_err:
            client.download_thumbnail(ASSET_ID, io.BytesIO())
        self.assertEqual(dl_err.exception.code, "http_error")
        self.assertEqual(dl_err.exception.status, 410)
        self.assertEqual(dl_err.exception.api_code, "export_expired")

    def test_per_request_timeouts_and_upload_rejection_handling(self) -> None:
        from lumen_media._validation import read_registration  # noqa: E402

        scenario = {"mode": "stall_read"}
        release_stalls = threading.Event()

        def dispatch(handler: BaseHTTPRequestHandler) -> None:
            mode = scenario["mode"]
            if mode == "stall_read":
                release_stalls.wait(timeout=2.0)
                return
            if mode == "stall_write":
                try:
                    read_request_body(handler)
                except (BrokenPipeError, ConnectionAbortedError, ConnectionResetError):
                    handler.close_connection = True
                    return
                release_stalls.wait(timeout=2.0)
                return
            if mode == "reject_upload_401":
                send_json(handler, 401, {"error": "unauthorized"})
                return

        _, client = self._start_fixture(dispatch, timeout=0.08)
        self.addCleanup(release_stalls.set)

        start = time.monotonic()
        with self.assertRaises(LumenError) as read_timeout:
            client.get_media(ASSET_ID)
        self.assertEqual(read_timeout.exception.code, "transport_error")
        self.assertLess(time.monotonic() - start, 0.5)

        scenario["mode"] = "stall_write"
        with self.assertRaises(LumenError) as write_timeout:
            client.register_media(RegisterMediaInput(original_filename="clip.mp4", file_size_bytes=4))
        self.assertEqual(write_timeout.exception.code, "outcome_unknown")
        self.assertIsNone(write_timeout.exception.asset_id)
        release_stalls.set()

        scenario["mode"] = "reject_upload_401"
        reg = read_registration(REGISTRATION_PAYLOAD)
        with self.assertRaises(LumenError) as up_401:
            client.upload_media(reg, BinaryUpload(io.BytesIO(b"test"), 4), timeout=2.0)
        self.assertEqual(up_401.exception.code, "http_error")
        self.assertEqual(up_401.exception.status, 401)
        self.assertEqual(up_401.exception.api_code, "unauthorized")
        self.assertNotIn(UPLOAD_TOKEN, str(up_401.exception))

    def test_download_binary_stream_write_validation_and_short_writes(self) -> None:
        def dispatch(handler: BaseHTTPRequestHandler) -> None:
            handler.send_response(200)
            handler.send_header("Content-Type", "video/mp4")
            handler.send_header("Content-Length", "4")
            handler.end_headers()
            handler.wfile.write(b"mp4!")

        _, client = self._start_fixture(dispatch)

        class CustomSink:
            def __init__(self, fn: Callable[[bytes], Any]) -> None:
                self._fn = fn

            def write(self, data: bytes) -> Any:
                return self._fn(data)

        for bad_return in (None, 0, -1, True, 5):
            sink = CustomSink(lambda _data, val=bad_return: val)
            with self.assertRaises(LumenError) as err:
                client.download_rendition(ASSET_ID, "360p", sink)  # type: ignore[arg-type]
            self.assertEqual(err.exception.code, "stream_write_error")

        # Stream exception must not leak raw message/traceback.
        def failing_write(_data: bytes) -> int:
            raise RuntimeError(f"write_failure_{API_KEY}")

        with self.assertRaises(LumenError) as exc_err:
            client.download_rendition(ASSET_ID, "360p", CustomSink(failing_write))  # type: ignore[arg-type]
        self.assertEqual(exc_err.exception.code, "stream_write_error")
        formatted = "".join(
            traceback.format_exception(type(exc_err.exception), exc_err.exception, exc_err.exception.__traceback__)
        )
        self.assertNotIn(API_KEY, formatted)
        self.assertNotIn("RuntimeError", formatted)

        # Short-write loop (1 byte per call) writes the complete payload.
        written_parts: list[bytes] = []

        def short_write(data: bytes) -> int:
            written_parts.append(data[:1])
            return 1

        client.download_rendition(ASSET_ID, "360p", CustomSink(short_write))  # type: ignore[arg-type]
        self.assertEqual(b"".join(written_parts), b"mp4!")

    def test_upload_rejects_oversized_read_chunk_before_sending_and_suppresses_stream_trace(self) -> None:
        from lumen_media._validation import read_registration  # noqa: E402

        received_bodies: list[bytes] = []

        class RawRecordingServer:
            def __init__(self) -> None:
                self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self.sock.bind(("127.0.0.1", 0))
                self.sock.listen(4)
                host, port = self.sock.getsockname()
                self.base_url = f"http://{host}:{port}"
                self._stop = threading.Event()
                self.request_recorded = threading.Event()
                self.failures: list[BaseException] = []
                self.thread = threading.Thread(target=self._run, daemon=True)
                self.thread.start()

            def _run(self) -> None:
                while not self._stop.is_set():
                    try:
                        self.sock.settimeout(0.2)
                        conn, _ = self.sock.accept()
                    except TimeoutError:
                        continue
                    except OSError:
                        break
                    with conn:
                        conn.settimeout(1.0)
                        buf = b""
                        rest = b""
                        try:
                            while b"\r\n\r\n" not in buf:
                                try:
                                    chunk = conn.recv(4096)
                                except (BrokenPipeError, ConnectionAbortedError, ConnectionResetError):
                                    break
                                if not chunk:
                                    break
                                buf += chunk
                            if b"\r\n\r\n" in buf:
                                _, _, rest = buf.partition(b"\r\n\r\n")
                                while True:
                                    try:
                                        extra = conn.recv(4096)
                                    except (BrokenPipeError, ConnectionAbortedError, ConnectionResetError):
                                        break
                                    if not extra:
                                        break
                                    rest += extra
                            else:
                                rest = buf
                                self.failures.append(AssertionError(f"Incomplete HTTP headers before close: {buf!r}"))
                        except BaseException as exc:  # pragma: no cover - asserted in cleanup
                            self.failures.append(exc)
                        finally:
                            received_bodies.append(rest)
                            self.request_recorded.set()

            def close(self) -> None:
                self._stop.set()
                self.sock.close()
                self.thread.join(timeout=2.0)

        srv = RawRecordingServer()
        self.addCleanup(lambda: self.assertEqual(srv.failures, []))
        self.addCleanup(srv.close)
        client = LumenClient(base_url=srv.base_url, api_key=API_KEY, timeout=2.0)
        reg = read_registration(REGISTRATION_PAYLOAD)

        class OversizedStream:
            def read(self, _n: int = -1) -> bytes:
                return b"0123456789"

        with self.assertRaises(LumenError) as over_err:
            client.upload_media(reg, BinaryUpload(OversizedStream(), 4))  # type: ignore[arg-type]
        self.assertEqual(over_err.exception.code, "outcome_unknown")
        self.assertEqual(over_err.exception.asset_id, ASSET_ID)
        self.assertTrue(srv.request_recorded.wait(timeout=2.0))
        self.assertEqual(received_bodies, [b""])

        srv.request_recorded.clear()

        class ExplodingStream:
            def read(self, _n: int = -1) -> bytes:
                raise RuntimeError(f"stream_boom_{UPLOAD_TOKEN}")

        with self.assertRaises(LumenError) as boom_err:
            client.upload_media(reg, BinaryUpload(ExplodingStream(), 4))  # type: ignore[arg-type]
        self.assertEqual(boom_err.exception.code, "outcome_unknown")
        self.assertEqual(boom_err.exception.asset_id, ASSET_ID)
        self.assertTrue(srv.request_recorded.wait(timeout=2.0))
        self.assertEqual(received_bodies, [b"", b""])
        formatted = "".join(
            traceback.format_exception(type(boom_err.exception), boom_err.exception, boom_err.exception.__traceback__)
        )
        self.assertNotIn(UPLOAD_TOKEN, formatted)
        self.assertNotIn("RuntimeError", formatted)

    def test_echoed_error_code_and_malformed_status_line_never_leak_in_tracebacks(self) -> None:
        # 1. Raw socket sends a malformed HTTP status line echoing the Bearer secret.
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        sock.listen(4)
        host, port = sock.getsockname()
        stop = threading.Event()

        def serve_malformed() -> None:
            while not stop.is_set():
                try:
                    sock.settimeout(0.2)
                    conn, _ = sock.accept()
                except TimeoutError:
                    continue
                except OSError:
                    break
                with conn:
                    conn.recv(4096)
                    conn.sendall(f"Bearer {API_KEY} 500 Bad\r\n\r\n".encode("ascii"))

        t = threading.Thread(target=serve_malformed, daemon=True)
        t.start()
        self.addCleanup(lambda: (stop.set(), sock.close(), t.join(timeout=2.0)))

        raw_client = LumenClient(base_url=f"http://{host}:{port}", api_key=API_KEY, timeout=2.0)

        with self.assertRaises(LumenError) as read_err:
            raw_client.get_media(ASSET_ID)
        self.assertEqual(read_err.exception.code, "transport_error")
        read_tb = "".join(
            traceback.format_exception(type(read_err.exception), read_err.exception, read_err.exception.__traceback__)
        )
        self.assertNotIn(API_KEY, read_tb)
        self.assertNotIn("BadStatusLine", read_tb)

        with self.assertRaises(LumenError) as write_err:
            raw_client.register_media(RegisterMediaInput(original_filename="clip.mp4", file_size_bytes=4))
        self.assertEqual(write_err.exception.code, "outcome_unknown")
        write_tb = "".join(
            traceback.format_exception(type(write_err.exception), write_err.exception, write_err.exception.__traceback__)
        )
        self.assertNotIn(API_KEY, write_tb)
        self.assertNotIn("BadStatusLine", write_tb)

        # 2. HTTP JSON error body echoing an arbitrary lowercase_underscore secret is suppressed.
        def dispatch(handler: BaseHTTPRequestHandler) -> None:
            if handler.path == ASSET_PATH:
                send_json(handler, 400, {"error": "echoed_fixture_project_secret_key"})
                return
            send_json(handler, 401, {"error": "unauthorized"})

        _, json_client = self._start_fixture(dispatch)
        with self.assertRaises(LumenError) as echo_err:
            json_client.get_media(ASSET_ID)
        self.assertEqual(echo_err.exception.code, "http_error")
        self.assertEqual(echo_err.exception.status, 400)
        self.assertIsNone(echo_err.exception.api_code)

        with self.assertRaises(LumenError) as known_err:
            json_client.get_project()
        self.assertEqual(known_err.exception.code, "http_error")
        self.assertEqual(known_err.exception.status, 401)
        self.assertEqual(known_err.exception.api_code, "unauthorized")

    def test_slow_drip_loopback_enforces_aggregate_request_deadline(self) -> None:
        def dispatch(handler: BaseHTTPRequestHandler) -> None:
            content_type = "application/json" if handler.path == ASSET_PATH else "video/mp4"
            handler.send_response(200)
            handler.send_header("Content-Type", content_type)
            handler.send_header("Content-Length", "100")
            handler.send_header("Connection", "close")
            handler.end_headers()
            for _ in range(50):
                try:
                    handler.wfile.write(b"ab")
                    handler.wfile.flush()
                    time.sleep(0.02)
                except OSError:
                    break

        _, client = self._start_fixture(dispatch, timeout=0.12)

        with tempfile.TemporaryDirectory(prefix="lumen-py-drip-") as tmp:
            tmp_dir = Path(tmp)
            start_dl = time.monotonic()
            with self.assertRaises(LumenError) as dl_err:
                client.download_rendition(ASSET_ID, "360p", tmp_dir / "slow.mp4")
            elapsed_dl = time.monotonic() - start_dl
            self.assertEqual(dl_err.exception.code, "transport_error")
            self.assertLess(elapsed_dl, 0.45)
            self.assertEqual(list(tmp_dir.iterdir()), [])

        start_json = time.monotonic()
        with self.assertRaises(LumenError) as json_err:
            client.get_media(ASSET_ID)
        elapsed_json = time.monotonic() - start_json
        self.assertEqual(json_err.exception.code, "transport_error")
        self.assertLess(elapsed_json, 0.45)

    def test_retry_after_honored_within_deadline_and_no_blind_write_retries(self) -> None:
        from datetime import datetime, timedelta, timezone
        from email.utils import format_datetime

        counts = {"reads": 0, "posts": 0, "uploads": 0, "confirms": 0}
        mode = {"value": "delta"}

        def dispatch(handler: BaseHTTPRequestHandler) -> None:
            if handler.command == "POST" and handler.path == "/v1/media":
                counts["posts"] += 1
                body = json.dumps({"error": "rate_limited", "message": "Too many requests."}).encode("utf-8")
                handler.send_response(429)
                handler.send_header("Content-Type", "application/json")
                handler.send_header("Content-Length", str(len(body)))
                handler.send_header("Retry-After", "2")
                handler.end_headers()
                handler.wfile.write(body)
                return
            if handler.command == "PUT" and handler.path == f"{ASSET_PATH}/upload":
                counts["uploads"] += 1
                body = json.dumps({"error": "rate_limited", "message": "Too many requests."}).encode("utf-8")
                handler.send_response(429)
                handler.send_header("Content-Type", "application/json")
                handler.send_header("Content-Length", str(len(body)))
                handler.send_header("Retry-After", "3")
                handler.end_headers()
                handler.wfile.write(body)
                return
            if handler.command == "POST" and handler.path == f"{ASSET_PATH}/export/confirm":
                counts["confirms"] += 1
                send_json(handler, 503, {"error": "rate_limit_unavailable"})
                return

            counts["reads"] += 1
            if mode["value"] == "delta" and counts["reads"] == 1:
                body = json.dumps({"error": "rate_limited"}).encode("utf-8")
                handler.send_response(429)
                handler.send_header("Content-Type", "application/json")
                handler.send_header("Content-Length", str(len(body)))
                handler.send_header("Retry-After", "1")
                handler.end_headers()
                handler.wfile.write(body)
                return
            if mode["value"] == "date" and counts["reads"] == 1:
                when = format_datetime(datetime.now(timezone.utc) + timedelta(seconds=1.1), usegmt=True)
                body = json.dumps({"error": "rate_limited"}).encode("utf-8")
                handler.send_response(429)
                handler.send_header("Content-Type", "application/json")
                handler.send_header("Content-Length", str(len(body)))
                handler.send_header("Retry-After", when)
                handler.end_headers()
                handler.wfile.write(body)
                return
            if mode["value"] == "exceed":
                body = json.dumps({"error": "rate_limited"}).encode("utf-8")
                handler.send_response(429)
                handler.send_header("Content-Type", "application/json")
                handler.send_header("Content-Length", str(len(body)))
                handler.send_header("Retry-After", "30")
                handler.end_headers()
                handler.wfile.write(body)
                return

            send_json(
                handler,
                200,
                {
                    **READY_ASSET,
                    "output_status": {
                        "thumbnail": {"state": "ready", "url": f"{ASSET_PATH}/thumbnail"},
                        "renditions": [],
                    },
                },
            )

        _, client = self._start_fixture(dispatch, timeout=5.0)

        with self.assertRaises(LumenError) as reg_err:
            client.register_media(
                {"original_filename": "clip.mp4", "mime_type": "video/mp4", "file_size_bytes": 4}
            )
        self.assertEqual(reg_err.exception.code, "http_error")
        self.assertEqual(reg_err.exception.status, 429)
        self.assertEqual(reg_err.exception.api_code, "rate_limited")
        self.assertEqual(reg_err.exception.retry_after, 2.0)

        from lumen_media.types import MediaRegistration

        fake_reg = MediaRegistration(
            id=ASSET_ID,
            project_id=PROJECT_ID,
            status="uploading",
            original_filename="clip.mp4",
            mime_type="video/mp4",
            file_size_bytes=4,
            uploaded_bytes=0,
            created_at="2026-01-01T00:00:00Z",
            upload_token=UPLOAD_TOKEN,
            upload_url=f"{ASSET_PATH}/upload",
            upload_expires_at="2026-01-01T01:00:00Z",
        )
        with self.assertRaises(LumenError) as up_err:
            client.upload_media(fake_reg, BinaryUpload(stream=io.BytesIO(b"test"), byte_length=4))
        self.assertEqual(up_err.exception.code, "http_error")
        self.assertEqual(up_err.exception.status, 429)
        self.assertEqual(up_err.exception.api_code, "rate_limited")
        self.assertEqual(up_err.exception.retry_after, 3.0)

        with self.assertRaises(LumenError) as confirm_err:
            client.confirm_export_output(ASSET_ID, ASSET_ID, 1)
        self.assertEqual(confirm_err.exception.code, "outcome_unknown")
        self.assertEqual(confirm_err.exception.asset_id, ASSET_ID)
        self.assertEqual((counts["posts"], counts["uploads"], counts["confirms"]), (1, 1, 1))

        counts["reads"] = 0
        mode["value"] = "delta"
        start = time.monotonic()
        res = client.wait_for_output(ASSET_ID, ThumbnailTarget(), timeout=5.0, poll_interval=0.01)
        self.assertEqual(res.state, "ready")
        self.assertEqual(counts["reads"], 2)
        self.assertGreaterEqual(time.monotonic() - start, 0.9)

        counts["reads"] = 0
        mode["value"] = "date"
        res_date = client.wait_for_output(ASSET_ID, ThumbnailTarget(), timeout=5.0, poll_interval=0.01)
        self.assertEqual(res_date.state, "ready")
        self.assertEqual(counts["reads"], 2)

        counts["reads"] = 0
        mode["value"] = "exceed"
        start_exceed = time.monotonic()
        with self.assertRaises(LumenError) as exceed_err:
            client.wait_for_output(ASSET_ID, ThumbnailTarget(), timeout=0.12, poll_interval=0.01)
        self.assertEqual(exceed_err.exception.code, "wait_timeout")
        self.assertEqual(counts["reads"], 1)
        self.assertLess(time.monotonic() - start_exceed, 1.0)

    def test_processing_capacity_exceeded_without_retry_after_and_no_upload_retry(self) -> None:
        from lumen_media.types import MediaRegistration

        counts = {"uploads": 0}

        def dispatch(handler: BaseHTTPRequestHandler) -> None:
            if handler.command == "PUT" and handler.path == f"{ASSET_PATH}/upload":
                counts["uploads"] += 1
                send_json(
                    handler,
                    429,
                    {
                        "error": "processing_capacity_exceeded",
                        "message": "Project has reached its active video processing capacity limit",
                    },
                )
                return
            send_json(handler, 404, {"error": "not_found"})

        _, client = self._start_fixture(dispatch, timeout=5.0)
        fake_reg = MediaRegistration(
            id=ASSET_ID,
            project_id=PROJECT_ID,
            status="uploading",
            original_filename="clip.mp4",
            mime_type="video/mp4",
            file_size_bytes=4,
            uploaded_bytes=0,
            created_at="2026-01-01T00:00:00Z",
            upload_token=UPLOAD_TOKEN,
            upload_url=f"{ASSET_PATH}/upload",
            upload_expires_at="2026-01-01T01:00:00Z",
        )
        with self.assertRaises(LumenError) as err:
            client.upload_media(fake_reg, BinaryUpload(stream=io.BytesIO(b"test"), byte_length=4))
        self.assertEqual(err.exception.code, "http_error")
        self.assertEqual(err.exception.status, 429)
        self.assertEqual(err.exception.api_code, "processing_capacity_exceeded")
        self.assertIsNone(err.exception.retry_after)
        self.assertEqual(counts["uploads"], 1)


if __name__ == "__main__":
    unittest.main()
