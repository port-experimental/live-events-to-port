import threading

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from live_events_to_port.github import (
    AppInstallationToken,
    GitHubClient,
    GitHubError,
    Page,
    RateLimited,
    StaticToken,
)
from live_events_to_port.poller import (
    Checkpoints,
    DeliveryError,
    Poller,
    repo_endpoints,
    repos_endpoint,
)

PULLS = "/repos/acme/payments-api/pulls"


class FakeGitHub:
    """Serves canned pages per path; records the etag sent."""

    def __init__(self, pages):
        self.pages, self.calls = pages, []

    def get(self, path, params=None, etag=None):
        self.calls.append((path, etag))
        page = self.pages[path]
        if etag and etag == page.etag:
            return Page(304, None, etag, page.poll_interval, None)
        return page


class Sink:
    def __init__(self, fail=False):
        self.records, self.fail = [], fail

    def emit(self, kind, key, record):
        self.records.append(key)

    def flush(self):
        if self.fail:
            raise DeliveryError("1 undelivered")


def make_poller(gh, tmp_path, sink, repos=("acme/payments-api",), clock=lambda: 0.0):
    return Poller(
        gh,
        sink.emit,
        sink.flush,
        Checkpoints(str(tmp_path / "cp.json")),
        "acme",
        list(repos),
        interval=60,
        backfill_since="2026-01-01T00:00:00Z",
        stop=threading.Event(),
        clock=clock,
    )


def pulls_page(gh_fixture, items=None, etag='"v1"', poll=None):
    return Page(200, items if items is not None else gh_fixture(PULLS[1:]), etag, poll, None)


def pulls_ep():
    return repo_endpoints("acme/payments-api")[0]


def test_first_poll_emits_and_checkpoints(tmp_path, gh_fixture):
    gh, sink = FakeGitHub({PULLS: pulls_page(gh_fixture)}), Sink()
    assert make_poller(gh, tmp_path, sink).poll(pulls_ep()) == 3
    assert sink.records[0] == "acme/payments-api/pull/42"
    state = Checkpoints(str(tmp_path / "cp.json")).get("acme/payments-api:pulls")
    assert state == {"etag": '"v1"', "since": "2026-12-28T10:10:00Z", "seen": [5042]}


def test_304_sends_etag_and_emits_nothing(tmp_path, gh_fixture):
    gh, sink = FakeGitHub({PULLS: pulls_page(gh_fixture)}), Sink()
    poller = make_poller(gh, tmp_path, sink)
    poller.poll(pulls_ep())
    assert poller.poll(pulls_ep()) == 0
    assert gh.calls[-1] == (PULLS, '"v1"')


def test_restart_does_not_reemit(tmp_path, gh_fixture):
    make_poller(FakeGitHub({PULLS: pulls_page(gh_fixture)}), tmp_path, Sink()).poll(pulls_ep())
    # New process, ETag changed (e.g. expired), same data: nothing re-sent.
    gh = FakeGitHub({PULLS: pulls_page(gh_fixture, etag='"v2"')})
    sink = Sink()
    assert make_poller(gh, tmp_path, sink).poll(pulls_ep()) == 0


def test_same_timestamp_new_id_is_not_lost(tmp_path, gh_fixture):
    items = gh_fixture(PULLS[1:])
    make_poller(FakeGitHub({PULLS: pulls_page(gh_fixture, items)}), tmp_path, Sink()).poll(
        pulls_ep()
    )
    twin = dict(
        items[0], id=5043, number=43, html_url="https://github.com/acme/payments-api/pull/43"
    )
    gh = FakeGitHub({PULLS: pulls_page(gh_fixture, [twin] + items, etag='"v2"')})
    sink = Sink()
    assert make_poller(gh, tmp_path, sink).poll(pulls_ep()) == 1
    assert sink.records == ["acme/payments-api/pull/43"]


def test_same_second_workflow_run_status_change_is_emitted(tmp_path, gh_fixture):
    ep = repo_endpoints("acme/payments-api")[1]
    runs = gh_fixture("repos/acme/payments-api/actions/runs")["workflow_runs"]
    in_prog = dict(runs[1], status="in_progress", conclusion=None)
    done = dict(runs[1], status="completed", conclusion="success")
    gh = FakeGitHub({ep.path: Page(200, {"workflow_runs": [in_prog]}, '"r1"', None, None)})
    sink = Sink()
    poller = make_poller(gh, tmp_path, sink)
    assert poller.poll(ep) == 1
    gh.pages[ep.path] = Page(200, {"workflow_runs": [done]}, '"r2"', None, None)
    assert poller.poll(ep) == 1


def test_failed_delivery_keeps_cursor(tmp_path, gh_fixture):
    gh = FakeGitHub({PULLS: pulls_page(gh_fixture)})
    with pytest.raises(DeliveryError):
        make_poller(gh, tmp_path, Sink(fail=True)).poll(pulls_ep())
    assert Checkpoints(str(tmp_path / "cp.json")).get("acme/payments-api:pulls") is None
    sink = Sink()
    assert make_poller(gh, tmp_path, sink).poll(pulls_ep()) == 3


def test_x_poll_interval_overrides_shorter_interval(tmp_path, gh_fixture):
    gh = FakeGitHub({PULLS: pulls_page(gh_fixture, poll=120)})
    poller = make_poller(gh, tmp_path, Sink(), clock=lambda: 1000.0)
    poller.poll(pulls_ep())
    assert poller.next_due["acme/payments-api:pulls"] == 1120.0


def test_paging_stops_at_already_delivered_items(tmp_path, gh_fixture):
    items = gh_fixture(PULLS[1:])
    p1 = Page(200, items[:1], '"p1"', None, "https://api.github.com/page2")
    p2 = Page(200, items[1:], None, None, "https://api.github.com/page3")
    gh = FakeGitHub({PULLS: p1, "https://api.github.com/page2": p2})
    poller = make_poller(gh, tmp_path, Sink())
    poller.checkpoints.put(
        "acme/payments-api:pulls", {"etag": None, "since": "2026-12-27T00:00:00Z", "seen": []}
    )
    assert poller.poll(pulls_ep()) == 2
    assert [c[0] for c in gh.calls] == [PULLS, "https://api.github.com/page2"]


def test_repo_discovery_skips_archived(tmp_path, gh_fixture):
    path = "/orgs/acme/repos"
    gh = FakeGitHub({path: Page(200, gh_fixture(path[1:]), '"r1"', None, None)})
    sink = Sink()
    poller = make_poller(gh, tmp_path, sink, repos=())
    # All repos (including quiet/archived ones older than backfill_since) are emitted once.
    assert poller.poll(repos_endpoint("acme")) == 3
    assert "acme/legacy-batch" in sink.records
    assert poller.repos == ["acme/payments-api", "acme/web-portal"]
    assert len(poller.endpoints()) == 5


def test_explicit_repos_filters_repository_emissions(tmp_path, gh_fixture):
    path = "/orgs/acme/repos"
    gh = FakeGitHub({path: Page(200, gh_fixture(path[1:]), '"r1"', None, None)})
    sink = Sink()
    poller = make_poller(gh, tmp_path, sink, repos=("acme/payments-api",))
    assert poller.poll(repos_endpoint("acme")) == 1
    assert sink.records == ["acme/payments-api"]


def test_unexpected_shape_raises(tmp_path):
    ep = repo_endpoints("acme/payments-api")[1]
    gh = FakeGitHub({ep.path: Page(200, {"message": "nope"}, None, None, None)})
    with pytest.raises(GitHubError):
        make_poller(gh, tmp_path, Sink()).poll(ep)


# --- GitHubClient ------------------------------------------------------------


def client(handler, now=1_000_000.0):
    http = httpx.Client(transport=httpx.MockTransport(handler))
    return GitHubClient("https://api.github.com", StaticToken("t"), http, clock=lambda: now)


def test_client_conditional_request_and_poll_interval():
    def handler(req):
        assert req.headers["authorization"] == "Bearer t"
        assert req.headers["if-none-match"] == '"abc"'
        return httpx.Response(304, headers={"x-poll-interval": "60"})

    page = client(handler).get("/orgs/acme/events", etag='"abc"')
    assert page.status == 304 and page.poll_interval == 60 and page.etag == '"abc"'


def test_client_primary_rate_limit_waits_until_reset():
    def handler(req):
        return httpx.Response(
            403, headers={"x-ratelimit-remaining": "0", "x-ratelimit-reset": "1000120"}
        )

    with pytest.raises(RateLimited) as err:
        client(handler).get("/x")
    assert err.value.wait == 120


def test_client_secondary_rate_limit_uses_retry_after():
    with pytest.raises(RateLimited) as err:
        client(lambda r: httpx.Response(429, headers={"retry-after": "30"})).get("/x")
    assert err.value.wait == 30


def test_client_plain_403_is_an_error_not_a_rate_limit():
    with pytest.raises(GitHubError) as err:
        client(lambda r: httpx.Response(403, json={"message": "forbidden"})).get("/x")
    assert not isinstance(err.value, RateLimited)


def test_client_follows_link_header():
    def handler(req):
        return httpx.Response(
            200,
            json=[],
            headers={"etag": '"e"', "link": '<https://api.github.com/x?page=2>; rel="next"'},
        )

    page = client(handler).get("/x")
    assert page.next_url == "https://api.github.com/x?page=2" and page.etag == '"e"'


def test_app_installation_token_is_cached_until_near_expiry():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    ).decode()
    now = {"t": 1_800_000_000.0}
    minted = []

    def handler(req):
        assert req.url.path == "/app/installations/42/access_tokens"
        assert req.headers["authorization"].startswith("Bearer ey")
        minted.append(1)
        return httpx.Response(
            201, json={"token": f"ghs_{len(minted)}", "expires_at": "2027-01-15T09:00:00Z"}
        )

    http = httpx.Client(transport=httpx.MockTransport(handler))
    tok = AppInstallationToken(
        "https://api.github.com", "123", "42", pem, http, clock=lambda: now["t"]
    )
    expiry = 1_800_000_000.0 + 3600
    assert tok() == "ghs_1"
    assert tok() == "ghs_1"
    now["t"] = expiry - 200
    assert tok() == "ghs_2"


def test_app_installation_token_network_error_raises_github_error():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    ).decode()

    def handler(req):
        raise httpx.ConnectError("transient network failure")

    http = httpx.Client(transport=httpx.MockTransport(handler))
    tok = AppInstallationToken("https://api.github.com", "123", "42", pem, http)
    with pytest.raises(GitHubError):
        tok()
