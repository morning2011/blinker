"""Tests for scoped restoration and cross-signal isolation of
:meth:`blinker.Signal.muted`.

An offline import may trigger nested ``muted()`` scopes on the same signal.
When an inner scope exits -- normally or via an exception -- the outer
scope's muted state must be restored layer by layer, and other signals
must not be affected.
"""

from __future__ import annotations

import typing as t

import pytest

import blinker


class Trace(list):  # type: ignore[type-arg]
    """Records every receiver invocation as (key, sender) tuples."""

    def make_receiver(self, key: str) -> t.Callable[..., None]:
        def receiver(sender: t.Any, **kw: t.Any) -> None:
            self.append((key, sender))

        return receiver


def test_muted_normal_exit_restores_receivers() -> None:
    trace = Trace()
    sig = blinker.Signal()
    sig.connect(trace.make_receiver("r"), weak=False)

    sig.send("before")
    with sig.muted():
        sig.send("during")
    sig.send("after")

    assert trace == [("r", "before"), ("r", "after")]
    assert not sig.is_muted


def test_muted_exception_exit_restores_receivers() -> None:
    trace = Trace()
    sig = blinker.Signal()
    sig.connect(trace.make_receiver("r"), weak=False)

    class Boom(Exception):
        pass

    with pytest.raises(Boom):
        with sig.muted():
            sig.send("during")
            raise Boom()

    # state restored despite the exception
    assert not sig.is_muted
    sig.send("after")
    assert trace == [("r", "after")]


def test_muted_nested_scopes_restore_layer_by_layer() -> None:
    trace = Trace()
    sig = blinker.Signal()
    sig.connect(trace.make_receiver("r"), weak=False)

    with sig.muted():
        sig.send("outer")
        with sig.muted():
            sig.send("inner")
        # inner scope exited, but the outer scope must still be muted
        assert sig.is_muted
        sig.send("outer-again")

    assert not sig.is_muted
    sig.send("after")
    assert trace == [("r", "after")]


def test_muted_inner_exception_keeps_outer_muted() -> None:
    trace = Trace()
    sig = blinker.Signal()
    sig.connect(trace.make_receiver("r"), weak=False)

    class Boom(Exception):
        pass

    with sig.muted():
        with pytest.raises(Boom):
            with sig.muted():
                raise Boom()
        # the inner scope's exceptional exit must not unmute the outer scope
        assert sig.is_muted
        sig.send("outer")

    assert not sig.is_muted
    sig.send("after")
    assert trace == [("r", "after")]


def test_muted_does_not_leak_into_other_signal() -> None:
    trace = Trace()
    sig_a = blinker.Signal()
    sig_b = blinker.Signal()
    sig_a.connect(trace.make_receiver("a"), weak=False)
    sig_b.connect(trace.make_receiver("b"), weak=False)

    with sig_a.muted():
        sig_a.send("a1")
        sig_b.send("b1")

    sig_a.send("a2")
    sig_b.send("b2")

    # sig_b fired inside sig_a's muted scope; sig_a only fired outside it
    assert trace == [("b", "b1"), ("a", "a2"), ("b", "b2")]
    assert not sig_a.is_muted
    assert not sig_b.is_muted


def test_muted_callback_trace_across_nested_and_sibling_signals() -> None:
    """Full callback trace: nested mute on one signal interleaved with
    sends on another signal, including an exceptional inner exit."""
    trace = Trace()
    sig_a = blinker.Signal()
    sig_b = blinker.Signal()
    sig_a.connect(trace.make_receiver("a"), weak=False)
    sig_b.connect(trace.make_receiver("b"), weak=False)

    class Boom(Exception):
        pass

    sig_a.send(1)
    with sig_a.muted():
        sig_a.send(2)  # muted
        sig_b.send(3)  # sibling signal unaffected
        with sig_a.muted():
            sig_a.send(4)  # muted by inner scope
            sig_b.send(5)  # still unaffected
        sig_a.send(6)  # inner exited, outer still muted
        with pytest.raises(Boom):
            with sig_a.muted():
                sig_b.send(7)
                raise Boom()
        sig_a.send(8)  # exceptional inner exit must not unmute outer
        sig_b.send(9)
    sig_a.send(10)
    sig_b.send(11)

    assert trace == [
        ("a", 1),
        ("b", 3),
        ("b", 5),
        ("b", 7),
        ("b", 9),
        ("a", 10),
        ("b", 11),
    ]
    assert not sig_a.is_muted
    assert not sig_b.is_muted
