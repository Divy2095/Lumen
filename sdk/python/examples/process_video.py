from __future__ import annotations

import os
from pathlib import Path
import sys

from lumen_media import (
    LumenClient,
    LumenError,
    RegisterMediaInput,
    ThumbnailTarget,
    TranscodingConfig,
)


def main(argv: list[str]) -> int:
    if len(argv) < 2:
        print("Usage: python process_video.py <video.mp4> [thumbnail.jpg]", file=sys.stderr)
        return 2

    video_path = Path(argv[1])
    thumbnail_path = Path(argv[2]) if len(argv) > 2 else Path("thumbnail.jpg")
    base_url = os.environ.get("LUMEN_ORIGIN", "").strip()
    api_key = os.environ.get("LUMEN_API_KEY", "").strip()
    if not base_url or not api_key:
        print("Set LUMEN_ORIGIN and LUMEN_API_KEY before running this example.", file=sys.stderr)
        return 2

    with LumenClient(base_url=base_url, api_key=api_key) as client:
        project = client.get_project(timeout=10.0)
        print(f"Project: {project.id} ({project.processing_mode})")

        registration = client.register_media(
            RegisterMediaInput(
                original_filename=video_path.name,
                mime_type="video/mp4",
                file_size_bytes=video_path.stat().st_size,
                transcoding=TranscodingConfig(profiles=("360p",)),
            ),
            timeout=10.0,
        )
        print(f"Asset ID: {registration.id}")

        client.upload_media(registration, video_path, timeout=120.0)

        thumbnail = client.wait_for_output(
            registration.id,
            ThumbnailTarget(),
            timeout=180.0,
            poll_interval=1.0,
        )
        if thumbnail.state != "ready":
            print(f"Thumbnail did not become ready: {thumbnail.state}", file=sys.stderr)
            return 1

        client.download_thumbnail(registration.id, thumbnail_path, timeout=30.0)
        print(f"Saved {thumbnail_path}")

        if (
            project.processing_mode == "export"
            and thumbnail.output_id is not None
            and thumbnail.version is not None
        ):
            confirmed = client.confirm_export_output(
                registration.id,
                thumbnail.output_id,
                thumbnail.version,
                timeout=10.0,
            )
            print(f"Confirmed export output {confirmed.output_id} v{confirmed.version}")

    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv))
    except LumenError as exc:
        print(f"{exc.code}: {exc.message}", file=sys.stderr)
        raise SystemExit(1)
