import json

import httpx
import pytest

from live_events_to_port.port import PortAuthError, PortClient, PortConfigError, PortError

ENTITY = {"identifier": "acme/api", "title": "api", "properties": {}, "relations": {}}


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def make(handler, clock=None):
    http = httpx.Client(transport=httpx.MockTransport(handler))
    return PortClient(
        "https://api.port.io/",
        "id",
        "secret",
        http=http,
        clock=clock or Clock(),
        refresh_margin=300,
    )


def test_upsert_request_shape_and_token_cached():
    calls = []

    def handler(req):
        calls.append(req)
        if req.url.path == "/v1/auth/access_token":
            assert json.loads(req.content) == {"clientId": "id", "clientSecret": "secret"}
            return httpx.Response(
                200,
                json={"ok": True, "accessToken": "t1", "expiresIn": 10800, "tokenType": "Bearer"},
            )
        return httpx.Response(201, json={"ok": True})

    port = make(handler)
    port.upsert("githubRepository", ENTITY)
    port.upsert("githubRepository", ENTITY)
    assert [c.url.path for c in calls].count("/v1/auth/access_token") == 1
    up = calls[1]
    assert up.method == "POST"
    assert up.url.path == "/v1/blueprints/githubRepository/entities"
    assert up.url.params["upsert"] == "true" and up.url.params["merge"] == "true"
    assert up.headers["authorization"] == "Bearer t1"
    assert json.loads(up.content) == ENTITY


def test_token_refreshed_before_expiry():
    clock, issued = Clock(), []

    def handler(req):
        if req.url.path == "/v1/auth/access_token":
            issued.append(1)
            return httpx.Response(
                200,
                json={"accessToken": f"t{len(issued)}", "expiresIn": 3600, "tokenType": "Bearer"},
            )
        return httpx.Response(201, json={"ok": True})

    port = make(handler, clock)
    assert port.token() == "t1"
    clock.t += 3600 - 301
    assert port.token() == "t1"
    clock.t += 2  # inside the 300s refresh margin
    assert port.token() == "t2"


def test_401_on_upsert_drops_token_and_is_retryable():
    issued = []

    def handler(req):
        if req.url.path == "/v1/auth/access_token":
            issued.append(1)
            return httpx.Response(
                200,
                json={"accessToken": f"t{len(issued)}", "expiresIn": 3600, "tokenType": "Bearer"},
            )
        if req.headers["authorization"] == "Bearer t1":
            return httpx.Response(401, json={"ok": False})
        return httpx.Response(201, json={"ok": True})

    port = make(handler)
    with pytest.raises(PortError) as err:
        port.upsert("bp", ENTITY)
    assert err.value.retryable and err.value.status == 401
    port.upsert("bp", ENTITY)
    assert len(issued) == 2


def test_bad_credentials_are_fatal():
    port = make(lambda req: httpx.Response(401, json={"ok": False, "error": "unauthorized"}))
    with pytest.raises(PortAuthError):
        port.upsert("bp", ENTITY)


def _with_upsert_response(resp_or_exc):
    def handler(req):
        if req.url.path == "/v1/auth/access_token":
            return httpx.Response(
                200, json={"accessToken": "t", "expiresIn": 3600, "tokenType": "Bearer"}
            )
        if isinstance(resp_or_exc, Exception):
            raise resp_or_exc
        return resp_or_exc

    return make(handler)


@pytest.mark.parametrize(
    "status,headers,retryable,retry_after",
    [
        (429, {"Retry-After": "3"}, True, 3.0),
        (429, {"x-ratelimit-reset": "12"}, True, 12.0),
        (429, {"Retry-After": "9999"}, True, 60.0),
        (503, {}, True, None),
        (500, {}, True, None),
        (400, {}, False, None),
        (422, {}, False, None),
    ],
)
def test_status_classification(status, headers, retryable, retry_after):
    port = _with_upsert_response(httpx.Response(status, headers=headers, json={"ok": False}))
    with pytest.raises(PortError) as err:
        port.upsert("bp", ENTITY)
    assert err.value.status == status
    assert err.value.retryable is retryable
    assert err.value.retry_after == retry_after


@pytest.mark.parametrize("status", [403, 404])
def test_upsert_403_and_404_are_fatal_config_errors(status):
    port = _with_upsert_response(httpx.Response(status, json={"ok": False}))
    with pytest.raises(PortConfigError):
        port.upsert("bp", ENTITY)


def test_network_error_is_retryable():
    port = _with_upsert_response(httpx.ConnectError("boom"))
    with pytest.raises(PortError) as err:
        port.upsert("bp", ENTITY)
    assert err.value.retryable and err.value.status is None


def test_apply_blueprints_honors_overrides():
    from port.apply_blueprints import load_blueprint

    bp = load_blueprint("githubPullRequest", "customPr", "customRepo")
    assert bp["identifier"] == "customPr"
    assert bp["relations"]["repository"]["target"] == "customRepo"
