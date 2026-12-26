"""The circuit breaker by itself, with a clock that the test moves."""
import time

import pytest

from travel_a2a.breaker import BreakerBoard, CircuitBreaker, CircuitOpen


class Clock:
    now = 0.0

    def __call__(self):
        return self.now


def make(**kw):
    clock, seen = Clock(), []
    b = CircuitBreaker("hotel", failures=3, pause=10, clock=clock,
                       on_change=lambda x: seen.append(x.state), **kw)
    return b, clock, seen


def fail(b, times=1):
    for _ in range(times):
        b.failed(b.enter())


def refused(b):
    with pytest.raises(CircuitOpen) as e:
        b.enter()
    return e.value.retry_in


def test_opens_after_failures_in_a_row_only():
    b, _, seen = make()
    fail(b, 2)
    b.succeeded(b.enter())
    fail(b, 2)
    assert b.state == "closed"
    fail(b)
    assert refused(b) == 10 and seen == ["open"]


def test_failed_tries_on_other_workers_count():
    b, _, _ = make()
    b.failed(b.enter(), in_a_row=2)
    assert b.state == "closed"
    b.failed(b.enter(), in_a_row=3)
    refused(b)


def test_quick_failures_at_the_same_moment_count_once():
    b, clock, _ = make()
    for clock.now in (0, 0.1, 0.1, 0.2, 1.9):       # many travellers, one hiccup
        b.failed(b.enter(), after=0.1)
    assert b.state == "closed"
    for clock.now in (3, 6):                        # but it goes on
        b.failed(b.enter(), after=0.1)
    refused(b)


def test_calls_that_hang_count_one_by_one():
    b, _, _ = make()
    for _ in range(3):
        b.failed(b.enter(), after=5)
    refused(b)


def test_one_test_call_decides():
    b, clock, seen = make()
    fail(b, 3)
    clock.now = 10
    test = b.enter()
    assert test is True and refused(b) == 1         # everyone else waits for its result
    b.failed(test)
    assert refused(b) == 10
    clock.now = 20
    b.succeeded(b.enter())
    assert b.enter() is False and seen == ["open", "open", "closed"]


def test_a_test_call_without_a_result_frees_its_place():
    b, clock, _ = make()
    fail(b, 3)
    clock.now = 10
    b.left(b.enter())
    assert b.enter() is True


def test_nobody_tests_an_agent_that_the_probe_cannot_reach():
    works, probes = [], []

    def probe():
        probes.append(1)
        if not works:
            raise OSError("dead")
    b = CircuitBreaker("hotel", failures=1, pause=0.05, probe=probe)
    fail(b)
    until = time.monotonic() + 5
    while len(probes) < 4 and time.monotonic() < until:
        refused(b)
        time.sleep(0.01)
    assert len(probes) >= 4
    works.append(1)
    while b.state == "open" and time.monotonic() < until:
        time.sleep(0.01)
    test = b.enter()
    assert test is True             # the probe only proves that somebody answers
    b.failed(test)
    refused(b)                      # and probing begins again
    while b.state == "open" and time.monotonic() < until:
        time.sleep(0.01)
    b.succeeded(b.enter())
    assert b.state == "closed"
    b.close()


def test_late_replies_change_nothing():
    b, clock, _ = make()
    early = b.enter()
    fail(b, 3)
    b.succeeded(early)
    refused(b)
    clock.now = 10
    test = b.enter()
    b.failed(early)
    b.succeeded(test)
    assert b.state == "closed"


def test_zero_failures_switches_it_off():
    b = CircuitBreaker("hotel", failures=0)
    fail(b, 50)
    b.hear(5)
    assert b.state == "closed"


def test_workers_listen_to_each_other():
    b, clock, seen = make()
    b.hear(8)
    assert refused(b) == 8 and seen == []       # it doesn't repeat what it only heard
    b.hear(None)                                # another worker got through
    assert b.enter() is True
    b.failed(True)
    b.hear(None)                                # its own experience counts more
    assert refused(b) == 10


def test_no_test_call_is_needed_when_it_works_for_another_worker():
    now = [0.0]
    breaker = CircuitBreaker("hotel", failures=1, pause=10, clock=lambda: now[0], probe=lambda: None)
    breaker.failed(breaker.enter())
    now[0] = 11
    until = time.monotonic() + 5
    while breaker.state != "half-open" and time.monotonic() < until:
        time.sleep(0.02)
    breaker.hear(-1.0)                          # nobody has got through yet
    assert breaker.state == "half-open"
    test = breaker.enter()
    breaker.hear(None)                          # its own test call decides
    with pytest.raises(CircuitOpen):
        breaker.enter()
    breaker.left(test)
    breaker.hear(None)
    assert breaker.state == "closed" and [breaker.enter() for _ in range(3)] == [False] * 3
    breaker.failed(False)
    breaker.hear(None)                          # open: only the probe or the pause ends that
    assert breaker.state == "open"
    breaker.close()


def test_board(database_url):
    one, two = BreakerBoard(database_url), BreakerBoard(database_url)
    assert two.read() == {}
    b = CircuitBreaker("hotel", failures=1, pause=10)
    fail(b)
    one.publish(b)
    assert 8 < two.read()["hotel"] <= 10
    b.state = "closed"
    two.publish(b)
    assert one.read() == {}
