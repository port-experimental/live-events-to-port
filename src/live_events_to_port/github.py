"""GitHub REST client for outbound polling: conditional requests, rate limits, App auth."""

import time
from dataclasses import dataclass
from datetime import datetime

import httpx
import jwt

API_VERSION = "2022-11-28"


class GitHubError(Exception):
    pass


class RateLimited(GitHubError):
    def __init__(self, wait: float):
        super().__init__(f"GitHub rate limit hit, waiting {wait:.0f}s")
        self.wait = wait


@dataclass
class Page:
    status: int
    body: object
    etag: str | None
    poll_interval: int | None
    next_url: str | None


class StaticToken:
    """Personal access token. Fine for local tests; prefer a GitHub App in production."""

    def __init__(self, token: str):
        self._token = token

    def __call__(self) -> str:
        return self._token


class AppInstallationToken:
    """GitHub App installation token (1h lifetime), refreshed 5 minutes before expiry."""

    def __init__(
        self,
        api_url: str,
        app_id: str,
        installation_id: str,
        private_key: str,
        http: httpx.Client,
        clock=time.time,
    ):
        self._url = f"{api_url.rstrip('/')}/app/installations/{installation_id}/access_tokens"
        self._app_id, self._key, self._http, self._clock = app_id, private_key, http, clock
        self._token: str | None = None
        self._expires_at = 0.0

    def __call__(self) -> str:
        now = self._clock()
        if self._token and now < self._expires_at - 300:
            return self._token
        app_jwt = jwt.encode(
            {"iat": int(now) - 60, "exp": int(now) + 540, "iss": self._app_id},
            self._key,
            algorithm="RS256",
        )
        try:
            resp = self._http.post(
                self._url,
                headers={
                    "Authorization": f"Bearer {app_jwt}",
                    "Accept": "application/vnd.github+json",
                    "X-GitHub-Api-Version": API_VERSION,
                },
            )
        except httpx.TransportError as exc:
            raise GitHubError(f"installation token request failed: {exc}") from exc
        if resp.status_code != 201:
            raise GitHubError(f"installation token request failed: {resp.status_code}")
        body = resp.json()
        self._token = body["token"]
        expires = datetime.fromisoformat(body["expires_at"].replace("Z", "+00:00"))
        self._expires_at = expires.timestamp()
        return self._token


class GitHubClient:
    def __init__(self, api_url: str, token, http: httpx.Client, clock=time.time):
        self._api, self._token, self._http, self._clock = api_url.rstrip("/"), token, http, clock

    def get(self, path_or_url: str, params: dict | None = None, etag: str | None = None) -> Page:
        url = path_or_url if path_or_url.startswith("http") else self._api + path_or_url
        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": API_VERSION,
            "Authorization": f"Bearer {self._token()}",
        }
        if etag:
            headers["If-None-Match"] = etag
        try:
            resp = self._http.get(url, params=params, headers=headers)
        except httpx.TransportError as exc:
            raise GitHubError(f"GET {url} failed: {exc}") from exc

        poll = resp.headers.get("x-poll-interval")
        poll_interval = int(poll) if poll and poll.isdigit() else None
        if resp.status_code == 304:
            return Page(304, None, etag, poll_interval, None)
        if resp.status_code in (403, 429):
            wait = self._rate_limit_wait(resp)
            if wait is not None:
                raise RateLimited(wait)
        if not resp.is_success:
            raise GitHubError(f"GET {url} returned {resp.status_code}: {resp.text[:200]}")
        next_url = resp.links.get("next", {}).get("url")
        return Page(
            resp.status_code, resp.json(), resp.headers.get("etag"), poll_interval, next_url
        )

    def _rate_limit_wait(self, resp: httpx.Response) -> float | None:
        retry_after = resp.headers.get("retry-after")
        if retry_after and retry_after.isdigit():
            return float(retry_after)  # secondary rate limit
        if resp.headers.get("x-ratelimit-remaining") == "0":
            reset = resp.headers.get("x-ratelimit-reset", "")
            if reset.isdigit():
                return max(1.0, int(reset) - self._clock())
            return 60.0
        if resp.status_code == 429:
            return 60.0
        return None  # a plain 403 is a permission problem, not a rate limit
