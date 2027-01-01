from __future__ import annotations


class LumenError(Exception):
    """Structured error raised by the Lumen Python SDK without exposing credentials."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        status: int | None = None,
        api_code: str | None = None,
        asset_id: str | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status
        self.api_code = api_code
        self.asset_id = asset_id
        self.retry_after = retry_after

    def __repr__(self) -> str:
        return (
            f"LumenError(code={self.code!r}, message={self.message!r}, "
            f"status={self.status!r}, api_code={self.api_code!r}, "
            f"asset_id={self.asset_id!r}, retry_after={self.retry_after!r})"
        )
