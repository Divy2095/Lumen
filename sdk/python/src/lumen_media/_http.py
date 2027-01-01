from __future__ import annotations

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import errno
import http.client
import json
import os
import socket
import ssl
import tempfile
import threading
import time
from typing import Any, BinaryIO

from ._validation import (
    DIGITS_RE,
    KNOWN_API_ERROR_CODES,
    ParsedBaseUrl,
    invalid_response,
    is_strict_int,
)
from .errors import LumenError

CHUNK_SIZE = 65_536
MAX_JSON_BYTES = 4 * 1024 * 1024
MAX_ERROR_BYTES = 64 * 1024
MAX_RETRY_AFTER_SECONDS = 2_147_483.647

NO_WRITE = object()


def uncertain_error(asset_id: str | None) -> LumenError:
    if asset_id is None:
        return LumenError(
            "outcome_unknown",
            "Registration was not confirmed. Check for the asset before registering again.",
        )
    return LumenError(
        "outcome_unknown",
        "Write outcome was not confirmed. Check the existing asset before retrying.",
        asset_id=asset_id,
    )


def _remaining(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Request deadline exceeded.")
    return remaining


class _SocketDeadlineGuard:
    """Captures the connected socket before Connection: close detaches conn.sock
    and aborts active socket I/O if the aggregate request deadline expires."""

    def __init__(
        self,
        base_url: ParsedBaseUrl,
        deadline: float,
        ssl_context: ssl.SSLContext | None,
    ) -> None:
        remaining = _remaining(deadline)
        if base_url.scheme == "https":
            self.conn: http.client.HTTPConnection = http.client.HTTPSConnection(
                base_url.host,
                port=base_url.port,
                timeout=remaining,
                context=ssl_context,
            )
        else:
            self.conn = http.client.HTTPConnection(
                base_url.host,
                port=base_url.port,
                timeout=remaining,
            )
        self.deadline = deadline
        self.sock: socket.socket | None = None
        self.timed_out = threading.Event()
        self._timer: threading.Timer | None = None

    def connect(self) -> None:
        self.conn.connect()
        self.sock = self.conn.sock
        remaining = _remaining(self.deadline)
        if self.sock is not None:
            try:
                self.sock.settimeout(remaining)
            except OSError:
                pass
            self._timer = threading.Timer(remaining, self._abort)
            self._timer.daemon = True
            self._timer.start()

    def _abort(self) -> None:
        self.timed_out.set()
        sock = self.sock
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    def sync_timeout(self) -> None:
        if self.timed_out.is_set():
            raise TimeoutError("Request deadline exceeded.")
        remaining = _remaining(self.deadline)
        sock = self.sock
        if sock is not None:
            try:
                sock.settimeout(remaining)
            except OSError:
                pass

    def close(self) -> None:
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None
        try:
            self.conn.close()
        except Exception:
            pass
        if self.sock is not None:
            try:
                self.sock.close()
            except Exception:
                pass
            self.sock = None


def parse_content_length(headers: http.client.HTTPMessage) -> int | None:
    values = headers.get_all("Content-Length")
    if not values:
        return None
    normalized = [v.strip() for v in values]
    if len(set(normalized)) != 1 or not DIGITS_RE.fullmatch(normalized[0]):
        raise invalid_response()
    return int(normalized[0])


def _read_bounded_body(
    guard: _SocketDeadlineGuard,
    response: http.client.HTTPResponse,
    max_bytes: int,
) -> bytes:
    expected_length = parse_content_length(response.headers)
    if expected_length is not None and expected_length > max_bytes:
        raise invalid_response()

    chunks: list[bytes] = []
    total = 0
    while True:
        guard.sync_timeout()
        to_read = min(CHUNK_SIZE, (max_bytes + 1) - total)
        try:
            chunk = response.read(to_read)
        except http.client.IncompleteRead:
            raise LumenError("transport_error", "Lumen response ended prematurely.") from None
        if guard.timed_out.is_set():
            raise TimeoutError("Request deadline exceeded.")
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise invalid_response()
        if expected_length is not None and total > expected_length:
            raise LumenError("transport_error", "Lumen sent more bytes than declared Content-Length.")
        chunks.append(chunk)

    if expected_length is not None and total != expected_length:
        raise LumenError("transport_error", "Lumen response ended before all bytes were received.")

    return b"".join(chunks)


def _read_api_error_code(
    guard: _SocketDeadlineGuard,
    response: http.client.HTTPResponse,
) -> str | None:
    try:
        raw = _read_bounded_body(guard, response, MAX_ERROR_BYTES)
        parsed = json.loads(raw.decode("utf-8"))
        if isinstance(parsed, dict):
            code = parsed.get("error")
            if isinstance(code, str) and code in KNOWN_API_ERROR_CODES:
                return code
    except Exception:
        pass
    return None


def _parse_retry_after(headers: http.client.HTTPMessage) -> float | None:
    raw = headers.get("Retry-After")
    if raw is None:
        return None
    trimmed = raw.strip()
    if not trimmed or trimmed.startswith("-"):
        return None
    if DIGITS_RE.fullmatch(trimmed):
        try:
            seconds = float(int(trimmed))
        except (ValueError, OverflowError):
            return MAX_RETRY_AFTER_SECONDS
        return min(seconds, MAX_RETRY_AFTER_SECONDS)
    try:
        parsed = parsedate_to_datetime(trimmed)
    except (TypeError, ValueError, OverflowError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    delta = (parsed - datetime.now(timezone.utc)).total_seconds()
    return min(max(0.0, delta), MAX_RETRY_AFTER_SECONDS)


def _raise_for_error_status(
    guard: _SocketDeadlineGuard,
    response: http.client.HTTPResponse,
    write_asset_id: Any,
    conflict_is_uncertain: bool,
) -> None:
    status = response.status
    if write_asset_id is not NO_WRITE and (
        status >= 500
        or status == 408
        or (conflict_is_uncertain and write_asset_id is not None and status == 409)
    ):
        raise uncertain_error(write_asset_id)

    retry_after = _parse_retry_after(response.headers) if status in (429, 503) else None
    api_code = _read_api_error_code(guard, response)
    raise LumenError(
        "http_error",
        f"Lumen returned HTTP {status}.",
        status=status,
        api_code=api_code,
        retry_after=retry_after,
    )


def request_json(
    *,
    base_url: ParsedBaseUrl,
    ssl_context: ssl.SSLContext | None,
    method: str,
    canonical_path: str,
    credential: str,
    timeout: float,
    expected_status: int,
    json_body: dict[str, Any] | None = None,
    write_asset_id: Any = NO_WRITE,
    conflict_is_uncertain: bool = True,
) -> Any:
    deadline = time.monotonic() + timeout
    full_path = f"{base_url.base_path}{canonical_path}"
    headers = {
        "Authorization": f"Bearer {credential}",
        "Accept": "application/json",
        "Connection": "close",
    }
    body_bytes: bytes | None = None
    if json_body is not None:
        body_bytes = json.dumps(json_body, separators=(",", ":")).encode("utf-8")
        headers["Content-Type"] = "application/json"

    guard: _SocketDeadlineGuard | None = None
    try:
        guard = _SocketDeadlineGuard(base_url, deadline, ssl_context)
        try:
            guard.connect()
            guard.sync_timeout()
            guard.conn.request(method, full_path, body=body_bytes, headers=headers)
            guard.sync_timeout()
            response = guard.conn.getresponse()
        except Exception:
            if write_asset_id is not NO_WRITE:
                raise uncertain_error(write_asset_id) from None
            raise LumenError("transport_error", "Could not reach Lumen.") from None

        if not (200 <= response.status < 300):
            _raise_for_error_status(
                guard,
                response,
                write_asset_id,
                conflict_is_uncertain,
            )

        if response.status != expected_status:
            if write_asset_id is not NO_WRITE:
                raise uncertain_error(write_asset_id)
            raise invalid_response()

        try:
            raw = _read_bounded_body(guard, response, MAX_JSON_BYTES)
            return json.loads(raw.decode("utf-8"))
        except LumenError as exc:
            if write_asset_id is not NO_WRITE:
                raise uncertain_error(write_asset_id) from None
            raise exc
        except (TimeoutError, OSError, http.client.HTTPException):
            if write_asset_id is not NO_WRITE:
                raise uncertain_error(write_asset_id) from None
            raise LumenError("transport_error", "The Lumen response was interrupted.") from None
        except (UnicodeDecodeError, json.JSONDecodeError):
            if write_asset_id is not NO_WRITE:
                raise uncertain_error(write_asset_id) from None
            raise invalid_response() from None
    finally:
        if guard is not None:
            guard.close()


def stream_upload_json(
    *,
    base_url: ParsedBaseUrl,
    ssl_context: ssl.SSLContext | None,
    canonical_path: str,
    upload_token: str,
    asset_id: str,
    stream: BinaryIO,
    byte_length: int,
    timeout: float,
) -> Any:
    deadline = time.monotonic() + timeout
    full_path = f"{base_url.base_path}{canonical_path}"

    guard: _SocketDeadlineGuard | None = None
    try:
        guard = _SocketDeadlineGuard(base_url, deadline, ssl_context)
        response: http.client.HTTPResponse | None = None
        try:
            guard.connect()
            guard.sync_timeout()
            guard.conn.putrequest("PUT", full_path)
            guard.conn.putheader("Authorization", f"Bearer {upload_token}")
            guard.conn.putheader("Content-Type", "video/mp4")
            guard.conn.putheader("Content-Length", str(byte_length))
            guard.conn.putheader("Accept", "application/json")
            guard.conn.putheader("Connection", "close")
            guard.conn.endheaders()

            sent = 0
            while sent < byte_length:
                to_read = min(CHUNK_SIZE, byte_length - sent)
                try:
                    chunk = stream.read(to_read)
                except Exception:
                    raise uncertain_error(asset_id) from None

                if not isinstance(chunk, (bytes, bytearray)):
                    raise uncertain_error(asset_id)
                chunk_len = len(chunk)
                if chunk_len == 0 or chunk_len > to_read:
                    raise uncertain_error(asset_id)

                guard.sync_timeout()
                try:
                    guard.conn.send(chunk)
                except (BrokenPipeError, ConnectionResetError):
                    if guard.timed_out.is_set():
                        raise uncertain_error(asset_id) from None
                    # Server may have already written an HTTP rejection (e.g. 401/403/409) before closing.
                    try:
                        guard.sync_timeout()
                        response = guard.conn.getresponse()
                        break
                    except Exception:
                        raise uncertain_error(asset_id) from None
                sent += chunk_len

            if response is None:
                guard.sync_timeout()
                response = guard.conn.getresponse()
        except LumenError:
            raise
        except Exception:
            raise uncertain_error(asset_id) from None

        if not (200 <= response.status < 300):
            _raise_for_error_status(
                guard,
                response,
                asset_id,
                conflict_is_uncertain=True,
            )

        if response.status != 200:
            raise uncertain_error(asset_id)

        try:
            raw = _read_bounded_body(guard, response, MAX_JSON_BYTES)
            return json.loads(raw.decode("utf-8"))
        except Exception:
            raise uncertain_error(asset_id) from None
    finally:
        if guard is not None:
            guard.close()


def _write_all_to_stream(destination: BinaryIO, chunk: bytes) -> None:
    offset = 0
    total = len(chunk)
    while offset < total:
        remaining = total - offset
        slice_bytes = chunk if offset == 0 else chunk[offset:]
        try:
            written = destination.write(slice_bytes)
        except Exception:
            raise LumenError(
                "stream_write_error",
                "Destination stream could not write all downloaded bytes.",
            ) from None
        if not is_strict_int(written) or written <= 0 or written > remaining:
            raise LumenError(
                "stream_write_error",
                "Destination stream returned an invalid write byte count.",
            )
        offset += written


def download_stream(
    *,
    base_url: ParsedBaseUrl,
    ssl_context: ssl.SSLContext | None,
    canonical_path: str,
    api_key: str,
    expected_mime_type: str,
    destination: str | os.PathLike[str] | BinaryIO,
    timeout: float,
) -> None:
    is_path = isinstance(destination, (str, os.PathLike))
    dest_path: str | None = None
    if is_path:
        dest_path = os.fspath(destination)
        if os.path.lexists(dest_path):
            raise FileExistsError(errno.EEXIST, os.strerror(errno.EEXIST), dest_path)
    else:
        if not hasattr(destination, "write") or not callable(destination.write):
            raise TypeError("Destination must be a file path or a writable binary stream.")

    deadline = time.monotonic() + timeout
    full_path = f"{base_url.base_path}{canonical_path}"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Accept": expected_mime_type,
        "Connection": "close",
    }

    guard: _SocketDeadlineGuard | None = None
    temp_dir: str | None = None
    staged_path: str | None = None
    staged_file: BinaryIO | None = None
    failed = False

    try:
        guard = _SocketDeadlineGuard(base_url, deadline, ssl_context)
        try:
            guard.connect()
            guard.sync_timeout()
            guard.conn.request("GET", full_path, headers=headers)
            guard.sync_timeout()
            response = guard.conn.getresponse()
        except Exception:
            raise LumenError("transport_error", "Could not reach Lumen.") from None

        if not (200 <= response.status < 300):
            _raise_for_error_status(
                guard,
                response,
                NO_WRITE,
                conflict_is_uncertain=False,
            )

        if response.status != 200:
            raise invalid_response()

        raw_ct = response.getheader("Content-Type")
        media_type = raw_ct.split(";", 1)[0].strip().lower() if raw_ct else ""
        if media_type != expected_mime_type:
            raise invalid_response()

        expected_length = parse_content_length(response.headers)
        if expected_length is not None and expected_length < 1:
            raise invalid_response()

        if dest_path is not None:
            parent_dir = os.path.dirname(os.path.abspath(dest_path)) or "."
            temp_dir = tempfile.mkdtemp(prefix=".lumen-download-", dir=parent_dir)
            staged_path = os.path.join(temp_dir, "output")
            fd = os.open(staged_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o666)
            try:
                staged_file = os.fdopen(fd, "wb")
            except Exception:
                os.close(fd)
                raise

        bytes_received = 0
        while True:
            guard.sync_timeout()
            try:
                chunk = response.read(CHUNK_SIZE)
            except (http.client.IncompleteRead, TimeoutError, OSError, http.client.HTTPException):
                raise LumenError("transport_error", "Lumen download was interrupted.") from None
            if guard.timed_out.is_set():
                raise LumenError("transport_error", "Lumen download timed out.")

            if not chunk:
                break

            bytes_received += len(chunk)
            if expected_length is not None and bytes_received > expected_length:
                raise LumenError(
                    "transport_error",
                    "Lumen sent more bytes than declared Content-Length.",
                )

            if staged_file is not None:
                staged_file.write(chunk)
            else:
                _write_all_to_stream(destination, chunk)  # type: ignore[arg-type]

        if expected_length is not None and bytes_received != expected_length:
            raise LumenError(
                "transport_error",
                "Lumen download ended before all bytes were received.",
            )
        if expected_length is None and bytes_received == 0:
            raise invalid_response()

        if staged_file is not None and staged_path is not None and dest_path is not None:
            staged_file.flush()
            staged_file.close()
            staged_file = None
            os.link(staged_path, dest_path)
    except Exception:
        failed = True
        raise
    finally:
        if staged_file is not None:
            try:
                staged_file.close()
            except Exception:
                if not failed:
                    raise
        if guard is not None:
            guard.close()
        if temp_dir is not None:
            try:
                if staged_path is not None and os.path.lexists(staged_path):
                    os.unlink(staged_path)
                if os.path.isdir(temp_dir):
                    os.rmdir(temp_dir)
            except Exception:
                if not failed:
                    raise
