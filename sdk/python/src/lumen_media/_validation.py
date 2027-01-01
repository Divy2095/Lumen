from __future__ import annotations

from dataclasses import dataclass
import math
import re
from typing import Any, Mapping
from urllib.parse import urlsplit

from .errors import LumenError
from .types import (
    AssetOutputStatus,
    ExpiredOutputStatus,
    FailedOutputStatus,
    MediaAsset,
    MediaExportInfo,
    MediaOutput,
    MediaRegistration,
    OutputStatus,
    PendingOutputStatus,
    ProjectSettings,
    ReadyOutputStatus,
    RegisterMediaInput,
    RenditionOutputStatus,
    RenditionTarget,
    SkippedOutputStatus,
    ThumbnailTarget,
    TranscodingConfig,
    UnknownOutputStatus,
    ConfirmExportOutputResult,
)

UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
    re.IGNORECASE,
)
TOKEN_RE = re.compile(r"^[\x21-\x7e]+$")
DIGITS_RE = re.compile(r"^[0-9]+$")

KNOWN_API_ERROR_CODES = frozenset(
    {
        "asset_already_uploaded",
        "asset_not_found",
        "bad_request",
        "client_disconnected",
        "client_error",
        "content_length_mismatch",
        "export_expired",
        "internal_error",
        "invalid_content_length",
        "invalid_media_container",
        "invalid_processing_mode",
        "length_required",
        "media_asset_not_found",
        "not_found",
        "output_not_found",
        "payload_too_large",
        "processing_capacity_exceeded",
        "project_inactive",
        "project_not_found",
        "range_not_satisfiable",
        "rate_limit_unavailable",
        "rate_limited",
        "rendition_failed",
        "rendition_not_found",
        "rendition_processing",
        "service_unavailable",
        "stream_byte_mismatch",
        "temporary",
        "thumbnail_not_found",
        "token_expired",
        "too_many_requests",
        "unauthorized",
        "unsupported_media_type",
        "upload_in_progress_or_consumed",
        "upload_timeout",
        "validation_error",
    }
)

SUPPORTED_PROFILES = frozenset({"360p", "480p", "720p", "1080p"})
ASSET_STATES = frozenset({"uploading", "ready", "failed", "deleting", "deleted"})
PROCESSING_MODES = frozenset({"hosted", "export"})
EXPORT_STATES = frozenset({"pending", "available", "expired"})
OUTPUT_TYPES = frozenset({"thumbnail", "rendition"})
MAX_PG_INT32 = 2_147_483_647


@dataclass(frozen=True, slots=True)
class ParsedBaseUrl:
    scheme: str
    host: str
    port: int | None
    base_path: str
    canonical: str


def invalid_response() -> LumenError:
    return LumenError("invalid_response", "Lumen returned an unexpected response.")


def is_strict_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def validate_timeout(value: Any, *, code: str = "invalid_timeout") -> float:
    if (
        not isinstance(value, (int, float))
        or isinstance(value, bool)
        or not math.isfinite(value)
        or value <= 0
    ):
        raise LumenError(code, "Provide a positive finite timeout in seconds.")
    return float(value)


def parse_base_url(base_url: Any) -> ParsedBaseUrl:
    if not isinstance(base_url, str) or not base_url or any(ch.isspace() for ch in base_url):
        raise LumenError(
            "invalid_base_url",
            "Provide an HTTP(S) Lumen base URL without credentials, a query, or a fragment.",
        )
    try:
        parsed = urlsplit(base_url)
        port = parsed.port
    except ValueError:
        raise LumenError(
            "invalid_base_url",
            "Provide an HTTP(S) Lumen base URL without credentials, a query, or a fragment.",
        ) from None

    if (
        parsed.scheme not in ("http", "https")
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query != ""
        or parsed.fragment != ""
    ):
        raise LumenError(
            "invalid_base_url",
            "Provide an HTTP(S) Lumen base URL without credentials, a query, or a fragment.",
        )

    base_path = parsed.path.rstrip("/")
    canonical = f"{parsed.scheme}://{parsed.netloc}{base_path}"
    return ParsedBaseUrl(
        scheme=parsed.scheme,
        host=parsed.hostname,
        port=port,
        base_path=base_path,
        canonical=canonical,
    )


def validate_api_key(api_key: Any) -> str:
    if not isinstance(api_key, str) or not TOKEN_RE.fullmatch(api_key):
        raise LumenError("invalid_key", "Provide a Lumen project API key.")
    return api_key


def validate_upload_token(token: Any) -> str:
    if not isinstance(token, str) or not TOKEN_RE.fullmatch(token):
        raise invalid_response()
    return token


def asset_path(asset_id: Any) -> str:
    if not isinstance(asset_id, str) or not UUID_RE.fullmatch(asset_id):
        raise LumenError("invalid_asset_id", "Provide a valid Lumen asset ID.")
    return f"/v1/media/{asset_id}"


def profile_path(profile: Any) -> str:
    if not isinstance(profile, str) or profile not in SUPPORTED_PROFILES:
        raise LumenError("invalid_profile", "Choose a supported rendition profile.")
    return f"/renditions/{profile}"


def validate_output_id(output_id: Any) -> str:
    if not isinstance(output_id, str) or not UUID_RE.fullmatch(output_id):
        raise LumenError("invalid_output_id", "Provide a valid Lumen output ID.")
    return output_id


def validate_output_version(version: Any) -> int:
    if not is_strict_int(version) or version < 1 or version > MAX_PG_INT32:
        raise LumenError("invalid_output_version", "Provide a positive integer output version.")
    return int(version)


def normalize_output_target(output: Any) -> ThumbnailTarget | RenditionTarget:
    if isinstance(output, ThumbnailTarget):
        return output
    if isinstance(output, RenditionTarget):
        profile_path(output.profile)
        return output
    if isinstance(output, Mapping):
        kind = output.get("kind")
        if kind == "thumbnail":
            return ThumbnailTarget()
        if kind == "rendition":
            profile = output.get("profile")
            profile_path(profile)
            return RenditionTarget(profile=profile)  # type: ignore[arg-type]
    raise LumenError("invalid_output_target", "Specify a thumbnail or supported rendition target.")


def serialize_register_input(payload: RegisterMediaInput | Mapping[str, Any]) -> dict[str, Any]:
    if isinstance(payload, RegisterMediaInput):
        original_filename = payload.original_filename
        mime_type = payload.mime_type
        file_size_bytes = payload.file_size_bytes
        transcoding = payload.transcoding
    elif isinstance(payload, Mapping):
        unknown_keys = set(payload.keys()) - {
            "original_filename",
            "mime_type",
            "file_size_bytes",
            "transcoding",
        }
        if unknown_keys:
            raise LumenError("invalid_upload_input", "Unsupported registration field provided.")
        original_filename = payload.get("original_filename")
        mime_type = payload.get("mime_type")
        file_size_bytes = payload.get("file_size_bytes")
        transcoding = payload.get("transcoding")
    else:
        raise LumenError("invalid_upload_input", "Provide a RegisterMediaInput payload.")

    if not isinstance(original_filename, str) or not (1 <= len(original_filename) <= 255):
        raise LumenError("invalid_upload_input", "Provide an original filename between 1 and 255 characters.")
    if mime_type != "video/mp4":
        raise LumenError("invalid_upload_input", "Only video/mp4 uploads are supported.")
    if not is_strict_int(file_size_bytes) or file_size_bytes < 1:
        raise LumenError("invalid_upload_input", "Provide a positive integer file_size_bytes.")

    body: dict[str, Any] = {
        "original_filename": original_filename,
        "mime_type": mime_type,
        "file_size_bytes": file_size_bytes,
    }

    if transcoding is not None:
        if isinstance(transcoding, TranscodingConfig):
            enabled = transcoding.enabled
            profiles = transcoding.profiles
        elif isinstance(transcoding, Mapping):
            unknown_tx_keys = set(transcoding.keys()) - {"enabled", "profiles"}
            if unknown_tx_keys:
                raise LumenError("invalid_upload_input", "Unsupported transcoding field provided.")
            enabled = transcoding.get("enabled")
            profiles = transcoding.get("profiles")
        else:
            raise LumenError("invalid_upload_input", "Provide a valid transcoding configuration.")

        tx_body: dict[str, Any] = {}
        if enabled is not None:
            if not isinstance(enabled, bool):
                raise LumenError("invalid_upload_input", "transcoding.enabled must be a boolean.")
            tx_body["enabled"] = enabled
        if profiles is not None:
            if isinstance(profiles, (str, bytes)) or not hasattr(profiles, "__iter__"):
                raise LumenError("invalid_upload_input", "transcoding.profiles must be a sequence of profile names.")
            profile_list: list[str] = []
            for p in profiles:
                profile_path(p)
                profile_list.append(p)
            tx_body["profiles"] = profile_list
        body["transcoding"] = tx_body

    return body


def _as_object(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise invalid_response()
    return value


def _read_nullable_timestamp(value: Any) -> str | None:
    if value is None or isinstance(value, str):
        return value
    raise invalid_response()


def _read_output_identity(entry: dict[str, Any]) -> tuple[str | None, int | None, str | None]:
    output_id = entry.get("output_id")
    if output_id is not None and (not isinstance(output_id, str) or not UUID_RE.fullmatch(output_id)):
        raise invalid_response()

    version = entry.get("version")
    if version is not None and (not is_strict_int(version) or version < 1):
        raise invalid_response()

    confirmed_at = _read_nullable_timestamp(entry.get("confirmed_at"))
    return output_id, version, confirmed_at


def read_output_status(value: Any) -> OutputStatus:
    entry = _as_object(value)
    state = entry.get("state")
    if state == "pending":
        return PendingOutputStatus()
    if state == "unknown":
        return UnknownOutputStatus()
    if state == "ready":
        url = entry.get("url")
        if not isinstance(url, str):
            raise invalid_response()
        output_id, version, confirmed_at = _read_output_identity(entry)
        return ReadyOutputStatus(
            url=url,
            output_id=output_id,
            version=version,
            confirmed_at=confirmed_at,
        )
    if state == "expired":
        reason = entry.get("reason")
        if not isinstance(reason, str):
            raise invalid_response()
        output_id, version, confirmed_at = _read_output_identity(entry)
        return ExpiredOutputStatus(
            reason=reason,
            output_id=output_id,
            version=version,
            confirmed_at=confirmed_at,
        )
    if state == "failed":
        reason = entry.get("reason")
        if not isinstance(reason, str):
            raise invalid_response()
        return FailedOutputStatus(reason=reason)
    if state == "skipped":
        reason = entry.get("reason")
        if not isinstance(reason, str):
            raise invalid_response()
        return SkippedOutputStatus(reason=reason)
    raise invalid_response()


def read_export_info(value: Any) -> MediaExportInfo:
    info = _as_object(value)
    state = info.get("state")
    if not isinstance(state, str) or state not in EXPORT_STATES:
        raise invalid_response()
    for ts_field in (
        "settled_at",
        "expires_at",
        "expired_at",
        "original_deleted_at",
        "outputs_deleted_at",
    ):
        if ts_field not in info:
            raise invalid_response()
    return MediaExportInfo(
        state=state,  # type: ignore[arg-type]
        settled_at=_read_nullable_timestamp(info["settled_at"]),
        expires_at=_read_nullable_timestamp(info["expires_at"]),
        expired_at=_read_nullable_timestamp(info["expired_at"]),
        original_deleted_at=_read_nullable_timestamp(info["original_deleted_at"]),
        outputs_deleted_at=_read_nullable_timestamp(info["outputs_deleted_at"]),
    )


def read_project_settings(value: Any) -> ProjectSettings:
    project = _as_object(value)
    project_id = project.get("id")
    name = project.get("name")
    status = project.get("status")
    processing_mode = project.get("processing_mode")
    if (
        not isinstance(project_id, str)
        or not UUID_RE.fullmatch(project_id)
        or not isinstance(name, str)
        or not isinstance(status, str)
        or not isinstance(processing_mode, str)
        or processing_mode not in PROCESSING_MODES
    ):
        raise invalid_response()
    return ProjectSettings(
        id=project_id,
        name=name,
        status=status,
        processing_mode=processing_mode,  # type: ignore[arg-type]
    )


def _parse_asset_fields(value: Any, expected_id: str | None = None) -> tuple[dict[str, Any], MediaAsset]:
    asset = _as_object(value)
    asset_id = asset.get("id")
    status = asset.get("status")
    project_id = asset.get("project_id")
    original_filename = asset.get("original_filename")
    mime_type = asset.get("mime_type")
    created_at = asset.get("created_at")
    file_size_bytes = asset.get("file_size_bytes")
    uploaded_bytes = asset.get("uploaded_bytes")

    if (
        not isinstance(asset_id, str)
        or not UUID_RE.fullmatch(asset_id)
        or (expected_id is not None and asset_id != expected_id)
        or not isinstance(status, str)
        or status not in ASSET_STATES
        or not isinstance(project_id, str)
        or not isinstance(original_filename, str)
        or not isinstance(mime_type, str)
        or not isinstance(created_at, str)
        or not is_strict_int(file_size_bytes)
        or file_size_bytes < 0
        or not is_strict_int(uploaded_bytes)
        or uploaded_bytes < 0
    ):
        raise invalid_response()

    updated_at = asset.get("updated_at")
    if updated_at is not None and not isinstance(updated_at, str):
        raise invalid_response()

    processing_mode = asset.get("processing_mode")
    if processing_mode is not None and (
        not isinstance(processing_mode, str) or processing_mode not in PROCESSING_MODES
    ):
        raise invalid_response()

    export_info: MediaExportInfo | None = None
    if "export" in asset and asset["export"] is not None:
        export_info = read_export_info(asset["export"])

    output_status: AssetOutputStatus | None = None
    if "output_status" in asset and asset["output_status"] is not None:
        outputs = _as_object(asset["output_status"])
        raw_renditions = outputs.get("renditions")
        if not isinstance(raw_renditions, list):
            raise invalid_response()
        seen: set[str] = set()
        renditions: list[RenditionOutputStatus] = []
        for entry in raw_renditions:
            entry_obj = _as_object(entry)
            profile = entry_obj.get("profile")
            if not isinstance(profile, str) or profile not in SUPPORTED_PROFILES or profile in seen:
                raise invalid_response()
            seen.add(profile)
            renditions.append(
                RenditionOutputStatus(
                    profile=profile,  # type: ignore[arg-type]
                    status=read_output_status(entry_obj),
                )
            )
        output_status = AssetOutputStatus(
            thumbnail=read_output_status(outputs.get("thumbnail")),
            renditions=tuple(renditions),
        )

    parsed = MediaAsset(
        id=asset_id,
        project_id=project_id,
        status=status,  # type: ignore[arg-type]
        original_filename=original_filename,
        mime_type=mime_type,
        file_size_bytes=file_size_bytes,
        uploaded_bytes=uploaded_bytes,
        created_at=created_at,
        updated_at=updated_at,
        processing_mode=processing_mode,  # type: ignore[arg-type]
        export=export_info,
        output_status=output_status,
    )
    return asset, parsed


def read_asset(value: Any, expected_id: str | None = None) -> MediaAsset:
    _, parsed = _parse_asset_fields(value, expected_id=expected_id)
    return parsed


def read_registration(value: Any) -> MediaRegistration:
    raw, asset = _parse_asset_fields(value)
    expected_upload_url = f"{asset_path(asset.id)}/upload"
    upload_url = raw.get("upload_url")
    upload_token = raw.get("upload_token")
    upload_expires_at = raw.get("upload_expires_at")

    if (
        upload_url != expected_upload_url
        or not isinstance(upload_token, str)
        or not TOKEN_RE.fullmatch(upload_token)
        or not isinstance(upload_expires_at, str)
    ):
        raise invalid_response()

    return MediaRegistration(
        id=asset.id,
        project_id=asset.project_id,
        status=asset.status,
        original_filename=asset.original_filename,
        mime_type=asset.mime_type,
        file_size_bytes=asset.file_size_bytes,
        uploaded_bytes=asset.uploaded_bytes,
        created_at=asset.created_at,
        upload_token=upload_token,
        upload_url=upload_url,
        upload_expires_at=upload_expires_at,
        updated_at=asset.updated_at,
        processing_mode=asset.processing_mode,
        export=asset.export,
        output_status=asset.output_status,
    )


def read_confirm_result(
    value: Any,
    expected_asset_id: str,
    expected_output_id: str,
    expected_version: int,
) -> ConfirmExportOutputResult:
    obj = _as_object(value)
    asset_id = obj.get("asset_id")
    output_id = obj.get("output_id")
    version = obj.get("version")
    output_type = obj.get("output_type")
    logical_key = obj.get("logical_key")
    confirmed_at = obj.get("confirmed_at")

    if (
        asset_id != expected_asset_id
        or output_id != expected_output_id
        or not is_strict_int(version)
        or version != expected_version
        or not isinstance(output_type, str)
        or output_type not in OUTPUT_TYPES
        or not isinstance(logical_key, str)
        or not isinstance(confirmed_at, str)
    ):
        raise invalid_response()

    expires_at = _read_nullable_timestamp(obj.get("expires_at"))
    return ConfirmExportOutputResult(
        asset_id=asset_id,
        output_id=output_id,
        version=version,
        output_type=output_type,  # type: ignore[arg-type]
        logical_key=logical_key,
        confirmed_at=confirmed_at,
        expires_at=expires_at,
    )
