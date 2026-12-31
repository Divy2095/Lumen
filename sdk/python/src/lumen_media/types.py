from __future__ import annotations

from dataclasses import dataclass, field
import os
from typing import BinaryIO, Literal, Sequence

RenditionProfile = Literal["360p", "480p", "720p", "1080p"]
ProcessingMode = Literal["hosted", "export"]
ExportState = Literal["pending", "available", "expired"]
AssetStatus = Literal["uploading", "ready", "failed", "deleting", "deleted"]
OutputType = Literal["thumbnail", "rendition"]


@dataclass(frozen=True, slots=True)
class TranscodingConfig:
    enabled: bool | None = None
    profiles: Sequence[RenditionProfile] | None = None


@dataclass(frozen=True, slots=True)
class RegisterMediaInput:
    original_filename: str
    file_size_bytes: int
    mime_type: Literal["video/mp4"] = "video/mp4"
    transcoding: TranscodingConfig | None = None


@dataclass(frozen=True, slots=True)
class BinaryUpload:
    stream: BinaryIO = field(repr=False)
    byte_length: int


MediaUpload = str | os.PathLike[str] | BinaryUpload


@dataclass(frozen=True, slots=True)
class ThumbnailTarget:
    kind: Literal["thumbnail"] = "thumbnail"


@dataclass(frozen=True, slots=True)
class RenditionTarget:
    profile: RenditionProfile
    kind: Literal["rendition"] = "rendition"


MediaOutput = ThumbnailTarget | RenditionTarget


@dataclass(frozen=True, slots=True)
class ProjectSettings:
    id: str
    name: str
    status: str
    processing_mode: ProcessingMode


@dataclass(frozen=True, slots=True)
class MediaExportInfo:
    state: ExportState
    settled_at: str | None
    expires_at: str | None
    expired_at: str | None
    original_deleted_at: str | None
    outputs_deleted_at: str | None


@dataclass(frozen=True, slots=True)
class PendingOutputStatus:
    state: Literal["pending"] = "pending"


@dataclass(frozen=True, slots=True)
class UnknownOutputStatus:
    state: Literal["unknown"] = "unknown"


@dataclass(frozen=True, slots=True)
class ReadyOutputStatus:
    url: str
    output_id: str | None = None
    version: int | None = None
    confirmed_at: str | None = None
    state: Literal["ready"] = "ready"


@dataclass(frozen=True, slots=True)
class ExpiredOutputStatus:
    reason: str
    output_id: str | None = None
    version: int | None = None
    confirmed_at: str | None = None
    state: Literal["expired"] = "expired"


@dataclass(frozen=True, slots=True)
class FailedOutputStatus:
    reason: str
    state: Literal["failed"] = "failed"


@dataclass(frozen=True, slots=True)
class SkippedOutputStatus:
    reason: str
    state: Literal["skipped"] = "skipped"


OutputStatus = (
    PendingOutputStatus
    | UnknownOutputStatus
    | ReadyOutputStatus
    | ExpiredOutputStatus
    | FailedOutputStatus
    | SkippedOutputStatus
)

TerminalOutputStatus = (
    UnknownOutputStatus
    | ReadyOutputStatus
    | ExpiredOutputStatus
    | FailedOutputStatus
    | SkippedOutputStatus
)


@dataclass(frozen=True, slots=True)
class RenditionOutputStatus:
    profile: RenditionProfile
    status: OutputStatus


@dataclass(frozen=True, slots=True)
class AssetOutputStatus:
    thumbnail: OutputStatus
    renditions: tuple[RenditionOutputStatus, ...]


@dataclass(frozen=True, slots=True)
class MediaAsset:
    id: str
    project_id: str
    status: AssetStatus
    original_filename: str
    mime_type: str
    file_size_bytes: int
    uploaded_bytes: int
    created_at: str
    updated_at: str | None = None
    processing_mode: ProcessingMode | None = None
    export: MediaExportInfo | None = None
    output_status: AssetOutputStatus | None = None


@dataclass(frozen=True, slots=True)
class MediaRegistration:
    id: str
    project_id: str
    status: AssetStatus
    original_filename: str
    mime_type: str
    file_size_bytes: int
    uploaded_bytes: int
    created_at: str
    upload_token: str = field(repr=False)
    upload_url: str
    upload_expires_at: str
    updated_at: str | None = None
    processing_mode: ProcessingMode | None = None
    export: MediaExportInfo | None = None
    output_status: AssetOutputStatus | None = None


@dataclass(frozen=True, slots=True)
class ConfirmExportOutputResult:
    asset_id: str
    output_id: str
    version: int
    output_type: OutputType
    logical_key: str
    confirmed_at: str
    expires_at: str | None
