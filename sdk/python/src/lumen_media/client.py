from __future__ import annotations

import io
import os
import ssl
import stat
import time
from typing import Any, BinaryIO, Mapping

from ._http import download_stream, request_json, stream_upload_json, uncertain_error
from ._validation import (
    asset_path,
    is_strict_int,
    normalize_output_target,
    parse_base_url,
    profile_path,
    read_asset,
    read_confirm_result,
    read_project_settings,
    read_registration,
    serialize_register_input,
    validate_api_key,
    validate_output_id,
    validate_output_version,
    validate_timeout,
    validate_upload_token,
)
from .errors import LumenError
from .types import (
    BinaryUpload,
    ConfirmExportOutputResult,
    MediaAsset,
    MediaOutput,
    MediaRegistration,
    MediaUpload,
    ProjectSettings,
    RegisterMediaInput,
    RenditionProfile,
    TerminalOutputStatus,
)

TRANSIENT_HTTP_STATUSES = frozenset({408, 429, 500, 502, 503, 504})


class LumenClient:
    """Synchronous Python client for the Lumen Media API."""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        timeout: float = 30.0,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        self._base_url = parse_base_url(base_url)
        self._api_key = validate_api_key(api_key)
        self._default_timeout = validate_timeout(timeout)
        if self._base_url.scheme == "https":
            self._ssl_context = ssl_context or ssl.create_default_context()
        else:
            self._ssl_context = None

    def __repr__(self) -> str:
        return f"LumenClient(base_url={self._base_url.canonical!r}, timeout={self._default_timeout!r})"

    def __enter__(self) -> LumenClient:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        """No-op for context manager symmetry; connections are scoped per request."""

    def _effective_timeout(self, timeout: float | None) -> float:
        return self._default_timeout if timeout is None else validate_timeout(timeout)

    def get_project(self, *, timeout: float | None = None) -> ProjectSettings:
        payload = request_json(
            base_url=self._base_url,
            ssl_context=self._ssl_context,
            method="GET",
            canonical_path="/v1/project",
            credential=self._api_key,
            timeout=self._effective_timeout(timeout),
            expected_status=200,
        )
        return read_project_settings(payload)

    def register_media(
        self,
        payload: RegisterMediaInput | Mapping[str, Any],
        *,
        timeout: float | None = None,
    ) -> MediaRegistration:
        body = serialize_register_input(payload)
        raw = request_json(
            base_url=self._base_url,
            ssl_context=self._ssl_context,
            method="POST",
            canonical_path="/v1/media",
            credential=self._api_key,
            timeout=self._effective_timeout(timeout),
            expected_status=201,
            json_body=body,
            write_asset_id=None,
        )
        try:
            return read_registration(raw)
        except LumenError:
            raise uncertain_error(None) from None

    def upload_media(
        self,
        registration: MediaRegistration,
        source: MediaUpload,
        *,
        timeout: float | None = None,
    ) -> MediaAsset:
        canonical_path = f"{asset_path(registration.id)}/upload"
        if registration.upload_url != canonical_path:
            raise LumenError("invalid_response", "Registration upload URL does not match canonical asset path.")
        upload_token = validate_upload_token(registration.upload_token)
        request_timeout = self._effective_timeout(timeout)

        if isinstance(source, (str, os.PathLike)):
            with open(source, "rb") as fh:
                st = os.fstat(fh.fileno())
                if not stat.S_ISREG(st.st_mode):
                    raise LumenError(
                        "invalid_upload_input",
                        "Upload path must point to a regular file.",
                        asset_id=registration.id,
                    )
                if st.st_size <= 0 or st.st_size != registration.file_size_bytes:
                    raise LumenError(
                        "invalid_upload_length",
                        "Upload bytes must match the registered size.",
                        asset_id=registration.id,
                    )
                raw = stream_upload_json(
                    base_url=self._base_url,
                    ssl_context=self._ssl_context,
                    canonical_path=canonical_path,
                    upload_token=upload_token,
                    asset_id=registration.id,
                    stream=fh,
                    byte_length=st.st_size,
                    timeout=request_timeout,
                )
        elif isinstance(source, BinaryUpload):
            if not is_strict_int(source.byte_length) or source.byte_length <= 0 or source.byte_length != registration.file_size_bytes:
                raise LumenError(
                    "invalid_upload_length",
                    "Upload bytes must match the registered size.",
                    asset_id=registration.id,
                )
            if isinstance(source.stream, io.TextIOBase) or not hasattr(source.stream, "read") or not callable(source.stream.read):
                raise LumenError(
                    "invalid_upload_input",
                    "Upload stream must be a readable binary stream.",
                    asset_id=registration.id,
                )
            raw = stream_upload_json(
                base_url=self._base_url,
                ssl_context=self._ssl_context,
                canonical_path=canonical_path,
                upload_token=upload_token,
                asset_id=registration.id,
                stream=source.stream,
                byte_length=source.byte_length,
                timeout=request_timeout,
            )
        else:
            raise LumenError(
                "invalid_upload_input",
                "Provide a file path or BinaryUpload(stream, byte_length).",
                asset_id=registration.id,
            )

        try:
            return read_asset(raw, expected_id=registration.id)
        except LumenError:
            raise uncertain_error(registration.id) from None

    def get_media(self, asset_id: str, *, timeout: float | None = None) -> MediaAsset:
        canonical_path = asset_path(asset_id)
        raw = request_json(
            base_url=self._base_url,
            ssl_context=self._ssl_context,
            method="GET",
            canonical_path=canonical_path,
            credential=self._api_key,
            timeout=self._effective_timeout(timeout),
            expected_status=200,
        )
        return read_asset(raw, expected_id=asset_id)

    def wait_for_output(
        self,
        asset_id: str,
        output: MediaOutput | Mapping[str, Any],
        *,
        timeout: float = 180.0,
        poll_interval: float = 1.0,
        request_timeout: float | None = None,
    ) -> TerminalOutputStatus:
        asset_path(asset_id)
        target = normalize_output_target(output)
        total_timeout = validate_timeout(timeout, code="invalid_wait_options")
        interval = validate_timeout(poll_interval, code="invalid_wait_options")
        per_request_cap = self._effective_timeout(request_timeout)

        deadline = time.monotonic() + total_timeout
        retry_delay = min(interval, 5.0)

        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break

            wait = interval
            try:
                asset = self.get_media(asset_id, timeout=min(per_request_cap, remaining))
                if asset.output_status is None:
                    raise LumenError(
                        "unsupported_backend",
                        "This Lumen backend does not expose output status.",
                    )
                if target.kind == "thumbnail":
                    result = asset.output_status.thumbnail
                else:
                    matched = next(
                        (entry.status for entry in asset.output_status.renditions if entry.profile == target.profile),
                        None,
                    )
                    if matched is None:
                        raise LumenError(
                            "output_not_requested",
                            "This rendition profile was not requested.",
                            asset_id=asset_id,
                        )
                    result = matched

                if result.state != "pending":
                    return result  # type: ignore[return-value]
                retry_delay = min(interval, 5.0)
            except LumenError as exc:
                is_transient = exc.code == "transport_error" or (
                    exc.code == "http_error" and exc.status in TRANSIENT_HTTP_STATUSES
                )
                if not is_transient:
                    raise
                if exc.retry_after is not None and exc.status in (429, 503):
                    wait = max(retry_delay, exc.retry_after)
                else:
                    wait = retry_delay
                retry_delay = min(retry_delay * 2.0, 5.0)

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(wait, remaining))

        raise LumenError(
            "wait_timeout",
            "The output wait expired. Check the same asset again later.",
            asset_id=asset_id,
        )

    def download_thumbnail(
        self,
        asset_id: str,
        destination: str | os.PathLike[str] | BinaryIO,
        *,
        timeout: float | None = None,
    ) -> None:
        canonical_path = f"{asset_path(asset_id)}/thumbnail"
        download_stream(
            base_url=self._base_url,
            ssl_context=self._ssl_context,
            canonical_path=canonical_path,
            api_key=self._api_key,
            expected_mime_type="image/jpeg",
            destination=destination,
            timeout=self._effective_timeout(timeout),
        )

    def download_rendition(
        self,
        asset_id: str,
        profile: RenditionProfile,
        destination: str | os.PathLike[str] | BinaryIO,
        *,
        timeout: float | None = None,
    ) -> None:
        canonical_path = f"{asset_path(asset_id)}{profile_path(profile)}"
        download_stream(
            base_url=self._base_url,
            ssl_context=self._ssl_context,
            canonical_path=canonical_path,
            api_key=self._api_key,
            expected_mime_type="video/mp4",
            destination=destination,
            timeout=self._effective_timeout(timeout),
        )

    def confirm_export_output(
        self,
        asset_id: str,
        output_id: str,
        version: int,
        *,
        timeout: float | None = None,
    ) -> ConfirmExportOutputResult:
        canonical_path = f"{asset_path(asset_id)}/export/confirm"
        valid_output_id = validate_output_id(output_id)
        valid_version = validate_output_version(version)

        raw = request_json(
            base_url=self._base_url,
            ssl_context=self._ssl_context,
            method="POST",
            canonical_path=canonical_path,
            credential=self._api_key,
            timeout=self._effective_timeout(timeout),
            expected_status=200,
            json_body={"output_id": valid_output_id, "version": valid_version},
            write_asset_id=asset_id,
            conflict_is_uncertain=False,
        )
        try:
            return read_confirm_result(raw, asset_id, valid_output_id, valid_version)
        except LumenError:
            raise uncertain_error(asset_id) from None
