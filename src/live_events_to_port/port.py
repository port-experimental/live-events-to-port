"""Minimal Port REST client: cached OAuth client-credentials token and entity upsert."""

import logging
import time
from urllib.parse import quote

import httpx

from .retry import parse_retry_after

log = logging.getLogger(__name__)
RETRYABLE_STATUS = {408, 429, 500, 502, 503, 504}
MAX_RETRY_AFTER = 60.0


class PortError(Exception):
    def __init__(
        self, message: str, *, status: int | None, retryable: bool, retry_after: float | None = None
    ):
        super().__init__(message)
        self.status, self.retryable, self.retry_after = status, retryable, retry_after


class PortAuthError(Exception):
    """Port rejected the client credentials. Fatal: fix config, don't DLQ every message."""


class PortConfigError(Exception):
    """Port returned 403/404 on upsert (permissions or missing blueprint). Fatal."""


def error_from_response(resp: httpx.Response) -> PortError:
    status = resp.status_code
    retry_after = parse_retry_after(resp.headers.get("retry-after"))
    if retry_after is None and status == 429:
        retry_after = parse_retry_after(resp.headers.get("x-ratelimit-reset"))
    if retry_after is not None:
        retry_after = min(retry_after, MAX_RETRY_AFTER)
    return PortError(
        f"Port returned {status}: {resp.text[:500]}",
        status=status,
        retryable=status in RETRYABLE_STATUS or status >= 500,
        retry_after=retry_after,
    )


class PortClient:
    def __init__(
        self,
        base_url: str,
        client_id: str,
        client_secret: str,
        http: httpx.Client | None = None,
        clock=time.monotonic,
        refresh_margin: float = 300.0,
    ):
        self._base = base_url.rstrip("/")
        self._creds = {"clientId": client_id, "clientSecret": client_secret}
        self._http = http or httpx.Client(timeout=httpx.Timeout(10.0, connect=5.0))
        self._clock = clock
        self._margin = refresh_margin
        self._token: str | None = None
        self._expires_at = 0.0

    def token(self) -> str:
        """Return a cached token, fetching a new one `refresh_margin` seconds before expiry."""
        if self._token and self._clock() < self._expires_at - self._margin:
            return self._token
        try:
            resp = self._http.post(f"{self._base}/v1/auth/access_token", json=self._creds)
        except httpx.TransportError as exc:
            raise PortError(f"auth request failed: {exc}", status=None, retryable=True) from exc
        if resp.status_code in (400, 401, 403, 404, 422):
            raise PortAuthError(f"Port auth failed with {resp.status_code}: {resp.text[:200]}")
        if not resp.is_success:
            raise error_from_response(resp)
        body = resp.json()
        token, expires_in = body.get("accessToken"), body.get("expiresIn")
        if not isinstance(token, str) or not isinstance(expires_in, (int, float)):
            raise PortError(
                "auth response missing accessToken/expiresIn",
                status=resp.status_code,
                retryable=True,
            )
        self._token, self._expires_at = token, self._clock() + float(expires_in)
        log.info("fetched Port access token, expires in %ss", expires_in)
        return token

    def upsert(self, blueprint: str, entity: dict) -> None:
        """Create or merge-update one entity. Same input, same result: safe to repeat."""
        url = f"{self._base}/v1/blueprints/{quote(blueprint, safe='')}/entities"
        params = {"upsert": "true", "merge": "true", "create_missing_related_entities": "true"}
        try:
            resp = self._http.post(
                url, params=params, json=entity, headers={"Authorization": f"Bearer {self.token()}"}
            )
        except httpx.TransportError as exc:
            raise PortError(f"upsert request failed: {exc}", status=None, retryable=True) from exc
        if resp.status_code == 401:
            self._token = None  # revoked or expired early: refetch on the next attempt
            raise PortError("Port returned 401, token refreshed", status=401, retryable=True)
        if resp.status_code in (403, 404):
            raise PortConfigError(
                f"Port upsert failed with {resp.status_code} (check permissions/blueprints): "
                f"{resp.text[:200]}"
            )
        if not resp.is_success:
            raise error_from_response(resp)
