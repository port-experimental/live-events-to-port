import threading
from datetime import UTC, datetime
from email.utils import format_datetime

import pytest

from live_events_to_port.retry import Stopped, TokenBucket, backoff_delay, parse_retry_after


def test_backoff_grows_and_caps():
    assert backoff_delay(0, 0.5, 30, rng=lambda: 1.0) == 0.5
    assert backoff_delay(3, 0.5, 30, rng=lambda: 1.0) == 4.0
    assert backoff_delay(20, 0.5, 30, rng=lambda: 1.0) == 30
    assert backoff_delay(5, 0.5, 30, rng=lambda: 0.0) == 0.0


def test_parse_retry_after_forms():
    assert parse_retry_after("7") == 7.0
    assert parse_retry_after(None) is None
    assert parse_retry_after("soon") is None
    now = datetime(2026, 1, 1, tzinfo=UTC).timestamp()
    date = format_datetime(datetime(2026, 1, 1, 0, 0, 30, tzinfo=UTC), usegmt=True)
    assert parse_retry_after(date, now=now) == pytest.approx(30)


class FakeClock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def test_token_bucket_burst_then_rate():
    clock = FakeClock()
    bucket = TokenBucket(rate=2, burst=3, clock=clock)
    assert [bucket.try_acquire() for _ in range(3)] == [0, 0, 0]
    assert bucket.try_acquire() == pytest.approx(0.5)
    clock.t += 0.5
    assert bucket.try_acquire() == 0


def test_token_bucket_acquire_stops_on_shutdown():
    bucket = TokenBucket(rate=0.001, burst=1)
    bucket.try_acquire()
    stop = threading.Event()
    stop.set()
    with pytest.raises(Stopped):
        bucket.acquire(stop)


def test_token_bucket_rejects_bad_config():
    with pytest.raises(ValueError):
        TokenBucket(rate=0, burst=1)
