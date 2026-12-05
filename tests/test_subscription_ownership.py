"""Subscription ownership contract for nested temporary event scopes.

The report service lends one long-lived listener to nested
:meth:`Signal.connected_to` scopes, while the same listener also backs the
service's long-term subscription. The contract encoded by these tests is:

* A temporary scope owns only the subscription relationships it introduced.
* When a scope exits -- including an exit driven by an exception -- the
  relationships still held by an enclosing scope or by a long-term
  :meth:`Signal.connect` registration keep delivering events.
* A scope's own temporary relationship is removed on exit, so a sender only
  addressed by that relationship stops reaching the listener.
* The strong reference held for the duration of a ``connected_to`` scope is
  temporary. After every nested scope has closed, the signal must not turn
  that hold into permanent keep-alive of a listener tracked through Blinker's
  public weak subscription default (``weak=True``).

The tests use only Blinker's public ``Signal`` API and observable reference
lifetimes. They fail against the current implementation, where exiting any
``connected_to`` scope disconnects the shared receiver identity from every
sender and drops its receiver entry.
"""

from __future__ import annotations

import gc
import typing as t
import weakref

import pytest

from blinker import Signal


class ReportListener:
    """A callable report listener shared by the service and temp scopes."""

    def __init__(self, events: list[t.Any]) -> None:
        self.events = events

    def __call__(self, sender: t.Any, **kwargs: t.Any) -> None:
        self.events.append(sender)


class ReportService:
    """The long-lived report service owning a bound-method listener."""

    def __init__(self, events: list[t.Any]) -> None:
        self.events = events

    def handle_report_event(self, sender: t.Any, **kwargs: t.Any) -> None:
        self.events.append(sender)


class ScopeFailure(Exception):
    """A regular failure raised inside a temporary scope."""


class ScopeBaseFailure(BaseException):
    """A non-``Exception`` failure, matching the ``BaseException`` cleanup contract."""


def collect_garbage() -> None:
    """Force cleanup of cyclic and refcounted garbage.

    CPython releases refcounted objects immediately; ``gc.collect`` covers
    cyclic references and alternative implementations such as PyPy.
    """
    gc.collect()


def receivers_for(signal: Signal, sender: t.Any) -> list[t.Callable[..., t.Any]]:
    return list(signal.receivers_for(sender))


def test_nested_any_scopes_preserve_long_term_subscription() -> None:
    events: list[t.Any] = []
    signal = Signal()
    listener = ReportListener(events)

    # The report service's long-term subscription uses Blinker's public
    # default: the receiver is tracked with a weak reference.
    signal.connect(listener)

    signal.send("boot")
    assert events == ["boot"]

    with signal.connected_to(listener):  # outer temporary scope, sender=ANY
        signal.send("outer-active")
        assert events == ["boot", "outer-active"]

        with signal.connected_to(listener):  # inner temporary scope, sender=ANY
            signal.send("inner-active")
            assert events == ["boot", "outer-active", "inner-active"]

        # The inner scope released only its own ownership. The outer scope and
        # the long-term registration still hold the shared listener edge.
        signal.send("outer-still-active")
        assert events == [
            "boot",
            "outer-active",
            "inner-active",
            "outer-still-active",
        ]
        assert listener in receivers_for(signal, "outer-still-active")

    # Every temporary scope has closed; the independently owned long-term
    # subscription must still deliver.
    signal.send("long-term-still-delivers")
    assert events == [
        "boot",
        "outer-active",
        "inner-active",
        "outer-still-active",
        "long-term-still-delivers",
    ]
    assert bool(signal.receivers)
    assert listener in receivers_for(signal, "long-term-still-delivers")


def test_nested_sender_scopes_release_only_their_own_edges() -> None:
    events: list[t.Any] = []
    signal = Signal()
    listener = ReportListener(events)

    durable = "report:durable"
    batch = "report:batch-a"
    page = "report:batch-a:page-1"

    # Long-term registration filtered to the durable report channel.
    signal.connect(listener, sender=durable)

    signal.send(durable)
    assert events == [durable]
    signal.send(batch)  # no relationship addresses this sender yet
    assert events == [durable]

    with signal.connected_to(listener, sender=batch):  # outer owns the batch edge
        with signal.connected_to(listener, sender=page):  # inner owns the page edge
            signal.send(page)
            signal.send(batch)
            signal.send(durable)
            assert events == [durable, page, batch, durable]

        # Inner scope exited through normal completion: its page relationship
        # is removed, while the outer batch edge and long-term durable edge
        # must remain functional.
        assert receivers_for(signal, page) == []
        signal.send(page)
        assert events == [durable, page, batch, durable]

        assert listener in receivers_for(signal, batch)
        assert listener in receivers_for(signal, durable)
        signal.send(batch)
        signal.send(durable)
        assert events == [durable, page, batch, durable, batch, durable]

    # Outer scope exited: its batch edge is gone, the long-term durable edge
    # still delivers.
    assert receivers_for(signal, batch) == []
    signal.send(batch)
    signal.send(durable)
    assert events == [
        durable,
        page,
        batch,
        durable,
        batch,
        durable,
        durable,
    ]
    assert bool(signal.receivers)
    assert listener in receivers_for(signal, durable)


@pytest.mark.parametrize("exc_type", [ScopeFailure, ScopeBaseFailure])
def test_inner_scope_exception_preserves_enclosing_and_long_term(
    exc_type: type[BaseException],
) -> None:
    events: list[t.Any] = []
    signal = Signal()
    listener = ReportListener(events)
    signal.connect(listener)  # long-term weak ANY subscription

    with signal.connected_to(listener):  # enclosing temporary scope
        signal.send("outer-before-failure")
        assert events == ["outer-before-failure"]

        with pytest.raises(exc_type):
            with signal.connected_to(listener):  # nested scope that fails
                signal.send("inner-before-failure")
                raise exc_type("nested scope failed")

        # The nested scope ran its exit cleanup on the exception path. The
        # enclosing scope and the long-term registration are other owners and
        # must continue to receive actual deliveries.
        signal.send("outer-after-inner-failure")

    signal.send("long-term-after-failure")

    assert events == [
        "outer-before-failure",
        "inner-before-failure",
        "outer-after-inner-failure",
        "long-term-after-failure",
    ]
    assert bool(signal.receivers)
    assert listener in receivers_for(signal, "after-failure-sender")


@pytest.mark.parametrize("exc_type", [ScopeFailure, ScopeBaseFailure])
def test_exception_unwinding_all_nested_scopes_preserves_long_term(
    exc_type: type[BaseException],
) -> None:
    events: list[t.Any] = []
    signal = Signal()
    listener = ReportListener(events)
    signal.connect(listener)  # long-term weak ANY subscription

    with pytest.raises(exc_type):
        with signal.connected_to(listener, sender="outer-scope"):
            with signal.connected_to(listener, sender="inner-scope"):
                signal.send("before-unwind")
                raise exc_type("boom")

    # Both temporary scopes unwound through the exception path. Their
    # relationships are gone, but the independently owned long-term
    # subscription must still deliver after the abnormal exit.
    signal.send("after-unwind")

    assert events == ["before-unwind", "after-unwind"]
    assert bool(signal.receivers)
    assert listener in receivers_for(signal, "after-unwind")


def test_overlapping_any_and_sender_edges_deliver_shared_listener_once() -> None:
    events: list[t.Any] = []
    signal = Signal()
    listener = ReportListener(events)
    signal.connect(listener)  # long-term ANY edge

    with signal.connected_to(listener, sender="report:batch"):
        # The listener is reachable through both the ANY edge and the
        # sender-specific edge. Blinker's public dispatch deduplicates the
        # shared receiver identity for a single send.
        signal.send("report:batch")
        signal.send("report:other")

    assert events == ["report:batch", "report:other"]


def test_open_temp_scope_strongly_keeps_borrowed_listener_alive() -> None:
    events: list[t.Any] = []
    signal = Signal()
    listener = ReportListener(events)
    listener_ref = weakref.ref(listener)
    signal.connect(listener)  # weak long-term subscription does not own lifetime

    with signal.connected_to(listener, sender="outer"):
        with signal.connected_to(listener, sender="inner"):
            # The report service drops its own strong reference while the
            # nested scopes are still open. The temporary strong holds kept
            # by the active scopes must keep the borrowed listener alive and
            # delivering.
            del listener
            collect_garbage()
            assert listener_ref() is not None
            signal.send("inner-delivery")
            assert events == ["inner-delivery"]

    collect_garbage()
    # After the nested calls complete, the temporary strong references must
    # not survive as permanent keep-alive.
    assert listener_ref() is None


def test_completed_nested_scopes_do_not_permanently_pin_listener() -> None:
    events: list[t.Any] = []
    signal = Signal()
    listener = ReportListener(events)
    listener_ref = weakref.ref(listener)
    finalized: list[bool] = []
    weakref.finalize(listener, finalized.append, True)

    # The long-term subscription follows Blinker's weak default; the report
    # service itself is the strong owner of the listener.
    signal.connect(listener)

    with signal.connected_to(listener, sender="outer"):
        with signal.connected_to(listener, sender="inner"):
            signal.send("while-nested")

    # The nested calls completed; the report service still owns the listener.
    assert listener_ref() is listener

    # The service releases the listener (for example during report shutdown).
    del listener
    collect_garbage()

    # Neither the weak long-term subscription nor the scopes' former strong
    # holds may keep the listener alive.
    assert listener_ref() is None
    assert finalized == [True]


def test_bound_method_service_listener_shared_across_nested_scopes() -> None:
    events: list[t.Any] = []
    signal = Signal()
    service = ReportService(events)
    service_ref = weakref.ref(service)
    finalized: list[bool] = []
    weakref.finalize(service, finalized.append, True)

    # Long-term subscription to the service's bound listener. Blinker tracks
    # bound methods via WeakMethod and stable (function, instance) identity.
    signal.connect(service.handle_report_event)

    with signal.connected_to(service.handle_report_event, sender="run-outer"):
        with signal.connected_to(service.handle_report_event, sender="run-inner"):
            signal.send("run-inner")
        # Inner scope exited; the outer scope still owns its relationship.
        signal.send("run-outer")

    # Both scopes closed; the long-term bound-method subscription survives.
    signal.send("long-term")

    assert events == ["run-inner", "run-outer", "long-term"]
    assert service_ref() is service
    assert bool(signal.receivers)
    assert service.handle_report_event in receivers_for(signal, "long-term")

    # Releasing the service must not be blocked by a leftover strong reference
    # from the completed temporary scopes.
    del service
    collect_garbage()
    assert service_ref() is None
    assert finalized == [True]
