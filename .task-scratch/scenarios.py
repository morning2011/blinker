"""Empirical verification for blinker-receiver-connect-failure.md

Runs against the workspace source (PYTHONPATH=src). All output is printed
with section markers so the report can quote observed behavior.
"""
from __future__ import annotations

import sys
import traceback
from inspect import iscoroutinefunction

sys.path.insert(0, "/srv/fb2/morning2011/0177-blinker-5-5a69f36c/src")

import blinker
from blinker.base import ANY_ID, make_id

SEP = "=" * 78


def section(title: str) -> None:
    print(f"\n{SEP}\n## {title}\n{SEP}")


def show_state(bus: blinker.Signal, label: str) -> None:
    print(f"[{label}]")
    print("  receivers ids      :", list(bus.receivers.keys()))
    print("  _by_sender         :", {k: sorted(v) for k, v in bus._by_sender.items()})
    print("  _by_receiver       :", {k: sorted(v) for k, v in bus._by_receiver.items()})


def pair_present(bus: blinker.Signal, receiver, sender=blinker.ANY) -> bool:
    """Exact (receiver, sender) pair membership, mirroring connect() keys."""
    rid = make_id(receiver)
    sid = ANY_ID if sender is blinker.ANY else make_id(sender)
    return (
        rid in bus.receivers
        and rid in bus._by_sender.get(sid, set())
        and sid in bus._by_receiver.get(rid, set())
    )


def capture_connect(bus, receiver, sender=blinker.ANY, weak=True):
    """Mimic the plugin manager's catch-and-classify."""
    try:
        ret = bus.connect(receiver, sender=sender, weak=weak)
        return ("returned", ret, None)
    except BaseException as e:  # noqa: BLE001 - the scenario catches everything
        return ("raised", e, traceback.format_exc())


# ---------------------------------------------------------------------------
# S0: send() aborts the fan-out at the first raising receiver (deterministic
# order via Blinker's documented set_class extension point).
# ---------------------------------------------------------------------------
class OrderedSet(set):
    """Insertion-ordered set sufficient for Blinker's bucket operations."""

    def __init__(self, iterable=()):
        super().__init__()
        self._order: list = []
        for x in iterable:
            self.add(x)

    def add(self, x):
        if x not in self:
            self._order.append(x)
        super().add(x)

    def discard(self, x):
        if x in self:
            self._order.remove(x)
        super().discard(x)

    def __iter__(self):
        return iter(self._order)

    def copy(self):
        return OrderedSet(self._order)

    def __or__(self, other):
        r = OrderedSet(self._order)
        for x in other:
            r.add(x)
        return r


class OrderedSignal(blinker.Signal):
    set_class = OrderedSet


section("S0  send() fan-out aborts at first exception (ordered dispatch)")
s0 = OrderedSignal()
log0: list[str] = []


def s0_a(sender, **kw):
    log0.append("a")


def s0_boom(sender, **kw):
    log0.append("boom")
    raise RuntimeError("boom from lifecycle observer")


def s0_b(sender, **kw):
    log0.append("b")


s0.connect(s0_a, weak=False)
s0.connect(s0_boom, weak=False)
s0.connect(s0_b, weak=False)
try:
    s0.send("evt")
except Exception as e:  # noqa: BLE001
    print("send raised:", type(e).__name__, e)
print("call order observed:", log0, "-> receiver b ran?", "b" in log0)


# ---------------------------------------------------------------------------
# S1: non-TypeError from receiver_connected -> NO library rollback; the new
# receiver is already live; notification was partial; same-object retry is
# map-idempotent but re-fires notifications (duplicate side effects).
# ---------------------------------------------------------------------------
section("S1  RuntimeError in receiver_connected: registration stays effective")
bus1 = blinker.Signal()
side_effects: list[str] = []
delivery_target: list[str] = []
delivery_old: list[str] = []
other_bus = blinker.Signal()
other_calls: list[str] = []


def old_subscriber(sender, **kw):
    delivery_old.append(str(sender))


def lc_before(signal, **kw):
    r = kw["receiver"]
    side_effects.append(f"lc_before:{getattr(r, '__name__', r)}")


def lc_boom(signal, **kw):
    r = kw["receiver"]
    side_effects.append(f"lc_boom:side-effect-for:{getattr(r, '__name__', r)}")
    # observer side effect: mutate a DIFFERENT signal's subscriptions
    other_bus.connect(other_observer, sender="other-sender", weak=False)
    raise RuntimeError("connect-hook failed (not TypeError)")


def lc_after(signal, **kw):
    side_effects.append("lc_after:SHOULD-NOT-RUN-IF-ORDER-ALLOW")


def target_observer(sender, **kw):
    delivery_target.append(str(sender))


def other_observer(sender, **kw):
    other_calls.append(str(sender))


# establish the pre-existing ANY subscription on a clean bus first
bus1.connect(old_subscriber, weak=False)

bus1.receiver_connected.connect(lc_before, weak=False)
bus1.receiver_connected.connect(lc_boom, weak=False)
bus1.receiver_connected.connect(lc_after, weak=False)

print("--- naive plugin-manager attempt 1 (same target object) ---")
status1 = capture_connect(bus1, target_observer)
print("connect outcome:", status1[0], type(status1[1]).__name__ if status1[1] else "")
print("exception:", repr(status1[1]))
print("pair present after failed connect?", pair_present(bus1, target_observer))
show_state(bus1, "bus1 after failed attempt 1")
print("side effects so far:", side_effects)

print("--- subsequent delivery bus1.send('evt') ---")
bus1.send("evt")
print("target deliveries:", delivery_target)
print("old subscriber deliveries:", delivery_old)
other_bus.send("other-sender")
print("observer side-effect subscription on other_bus deliveries:", other_calls)

print("--- naive retry attempt 2 (SAME observer object, as a careful manager would) ---")
status2 = capture_connect(bus1, target_observer)
print("connect outcome:", status2[0], type(status2[1]).__name__ if status2[1] else "")
print("pair present after retry?", pair_present(bus1, target_observer))
show_state(bus1, "bus1 after retry")
bus1.send("evt2")
print("target deliveries after two connects + one send:", delivery_target,
      "(one entry per send expected => no duplicate dispatch)")
print("old subscriber deliveries:", delivery_old)
print("lifecycle side-effect ledger (hook ran per connect attempt):", side_effects)


# ---------------------------------------------------------------------------
# S2a: TypeError from a mis-signatured lifecycle callback -> Blinker's only
# built-in compensation: disconnect(receiver, sender) + receiver_disconnected.
# ---------------------------------------------------------------------------
section("S2a  TypeError in receiver_connected triggers library disconnect()")
bus2 = blinker.Signal()
disc_notes: list[dict] = []


def disc_log(signal, **kw):
    disc_notes.append({k: getattr(v, "__name__", v) for k, v in kw.items()})


def bad_signature_hook(receiver, sender, weak):  # missing the signal positional
    return None


def t2(sender, **kw):
    return "t2"


bus2.receiver_disconnected.connect(disc_log, weak=False)
bus2.receiver_connected.connect(bad_signature_hook, weak=False)

st = capture_connect(bus2, t2)
print("connect outcome:", st[0], type(st[1]).__name__, "->", st[1])
print("pair present?", pair_present(bus2, t2))
show_state(bus2, "bus2 after TypeError path")
print("receiver_disconnected notifications observed:", disc_notes)
print("send after rollback -> results:", bus2.send("x"))


# ---------------------------------------------------------------------------
# S2b: the TypeError compensation uses disconnect(receiver, sender); with
# sender=ANY it removes the receiver from EVERY sender bucket, destroying a
# pre-existing explicit-sender subscription of the SAME callable.
# ---------------------------------------------------------------------------
section("S2b  ANY-rollback over-removes same receiver's sibling sender subscription")
bus2b = blinker.Signal()
shared_calls: list[str] = []


def shared(sender, **kw):
    shared_calls.append(str(sender))


# establish a pre-existing explicit-sender subscription BEFORE the bad hook exists
bus2b.connect(shared, sender="channel-A", weak=False)
bus2b.send("channel-A")
print("pre-existing channel-A delivery before bad hook:", shared_calls)

bus2b.receiver_connected.connect(bad_signature_hook, weak=False)
st = capture_connect(bus2b, shared, sender=blinker.ANY)  # second connect, ANY
print("failed ANY connect outcome:", st[0], type(st[1]).__name__)
print("shared pair for channel-A still present?", pair_present(bus2b, shared, "channel-A"))
print("shared pair for ANY still present?", pair_present(bus2b, shared, blinker.ANY))
show_state(bus2b, "bus2b after compensated failed ANY connect")
bus2b.send("channel-A")
print("channel-A deliveries after rollback:", shared_calls,
      "-> pre-existing subscription was", "DESTROYED" if len(shared_calls) == 1 else "kept")


# ---------------------------------------------------------------------------
# S2c: receiver_disconnected hook itself raises -> masks original error;
# map cleanup already happened before the notification.
# ---------------------------------------------------------------------------
section("S2c  raising receiver_disconnected masks the connect error")
bus2c = blinker.Signal()


def disc_boom(signal, **kw):
    raise RuntimeError("disconnect notification hook failed")


def t2c(sender, **kw):
    return None


bus2c.receiver_connected.connect(bad_signature_hook, weak=False)
bus2c.receiver_disconnected.connect(disc_boom, weak=False)
st = capture_connect(bus2c, t2c)
print("caller sees:", type(st[1]).__name__, "-", st[1])
print("original TypeError preserved as __context__:",
      type(st[1].__context__).__name__ if st[1] is not None else None)
print("pair present (map cleanup ran before the failing disconnect notify)?",
      pair_present(bus2c, t2c))


# ---------------------------------------------------------------------------
# S3: retry with a FRESH wrapper object per attempt -> distinct receiver ids;
# the orphaned first registration stays live (weak=False) -> duplicate delivery.
# ---------------------------------------------------------------------------
section("S3  Retry with fresh wrapper each time => orphan registration + duplicate delivery")
bus3 = blinker.Signal()
calls3: list[str] = []
fail_counter = {"n": 0}


def flaky_hook(signal, **kw):
    fail_counter["n"] += 1
    if fail_counter["n"] == 1:
        raise RuntimeError("first attempt hook transiently fails")


def make_observer(tag):
    def observer(sender, **kw):
        calls3.append(tag)
    return observer


bus3.receiver_connected.connect(flaky_hook, weak=False)

obs1 = make_observer("plugin-observer")
st1 = capture_connect(bus3, obs1, weak=False)
print("attempt 1 (obs1):", st1[0], type(st1[1]).__name__ if st1[1] else "ok",
      "| obs1 registered despite failure?", pair_present(bus3, obs1))

# manager retries by rebuilding the observer (common with factory/wrappers)
obs2 = make_observer("plugin-observer")
st2 = capture_connect(bus3, obs2, weak=False)
print("attempt 2 (obs2):", st2[0], type(st2[1]).__name__ if st2[1] else "ok",
      "| obs2 registered?", pair_present(bus3, obs2))
print("distinct ids?", make_id(obs1) != make_id(obs2),
      "| receivers count:", len(bus3.receivers))

bus3.send("evt")
print("deliveries after send:", calls3, "=> business effect applied", len(calls3), "times")


# ---------------------------------------------------------------------------
# S4: observer callbacks mutate other subscriptions; those mutations are
# committed side effects the library never compensates.
# ---------------------------------------------------------------------------
section("S4  Callback-driven subscription mutations survive the outer failure")
bus4 = blinker.Signal()
other4 = blinker.Signal()
state_log: list[str] = []


def keeper(sender, **kw):
    state_log.append("keeper-delivered")


def companion4(sender, **kw):
    state_log.append("companion-delivered")


def mutating_hook(signal, **kw):
    # the connect hook changes OTHER subscriptions:
    bus4.disconnect(keeper)                 # removes a pre-existing receiver
    other4.connect(companion4, sender="c", weak=False)  # adds on another signal
    raise RuntimeError("mutating hook fails")


def target4(sender, **kw):
    state_log.append("target4-delivered")


# establish the pre-existing subscription on a clean bus FIRST (no hook yet)
bus4.connect(keeper, weak=False)
bus4.send("warmup")
state_log.clear()
# now install the mutating lifecycle observer; subscribing to the lifecycle
# signal itself does not invoke the hook.
bus4.receiver_connected.connect(mutating_hook, weak=False)
st = capture_connect(bus4, target4, weak=False)
print("connect raised:", type(st[1]).__name__ if st[1] else None)
print("target4 registered (no rollback for RuntimeError)?", pair_present(bus4, target4))
print("keeper still registered?", pair_present(bus4, keeper))
print("companion on other4 registered?", pair_present(other4, companion4, "c"))
bus4.send("evt")
other4.send("c")
print("delivery log:", state_log)
print("=> keeper subscription stayed disconnected; companion stayed connected; target live")


# ---------------------------------------------------------------------------
# S5: recommended recovery pattern — SafeLifecycleSignal (per-receiver
# exception isolation) + keyed manager ledger, state-first reconciliation,
# same-object bounded retry, verified compensation, idempotent hook effects.
# ---------------------------------------------------------------------------
section("S5  Recovery pattern: isolated lifecycle dispatch + reconcile + stable retry")


class SafeLifecycleSignal(blinker.Signal):
    """Lifecycle signal whose fan-out isolates one bad observer from the rest."""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.errors: list[tuple[object, BaseException]] = []

    def send(self, sender=None, /, *, _async_wrapper=None, **kwargs):
        if self.is_muted:
            return []
        results = []
        for receiver in self.receivers_for(sender):
            try:
                if iscoroutinefunction(receiver):
                    raise RuntimeError("async lifecycle receivers not supported in demo")
                results.append((receiver, receiver(sender, **kwargs)))
            except Exception as e:  # noqa: BLE001 - containment is the point
                self.errors.append((getattr(receiver, "__name__", receiver), e))
        return results


class PluginManager:
    def __init__(self, bus: blinker.Signal):
        self.bus = bus
        self.ledger: dict[str, dict] = {}
        self.audit: list[str] = []
        self.wiring_done: set[tuple] = set()
        # Install isolated lifecycle signals BEFORE any lifecycle listener exists.
        bus.__dict__["receiver_connected"] = SafeLifecycleSignal(doc="safe connected")
        bus.__dict__["receiver_disconnected"] = SafeLifecycleSignal(doc="safe disconnected")
        bus.receiver_connected.connect(self._idempotent_wiring, weak=False)

    def _idempotent_wiring(self, signal, **kw):
        r = kw["receiver"]
        key = (make_id(r), ANY_ID if kw["sender"] is blinker.ANY else make_id(kw["sender"]))
        if key in self.wiring_done:
            self.audit.append(f"wiring deduped for {getattr(r, '__name__', r)}")
            return
        self.wiring_done.add(key)
        self.audit.append(f"wiring APPLIED for {getattr(r, '__name__', r)}")

    def _pair_present(self, observer, sender):
        return pair_present(self.bus, observer, sender)

    def _verified_remove(self, observer, sender):
        """Compensate the exact pair and verify map state, regardless of
        whether the disconnect notification itself raises."""
        rid = make_id(observer)
        sid = ANY_ID if sender is blinker.ANY else make_id(sender)
        try:
            self.bus.disconnect(observer, sender)  # public inverse; may raise in notify
        except Exception as e:  # noqa: BLE001
            self.audit.append(f"disconnect notification raised {type(e).__name__}; checking maps")
        # _disconnect runs before the disconnect notification, but verify anyway:
        if self._pair_present(observer, sender):
            self.bus._disconnect(rid, sid)  # last-resort exact bookkeeping removal
        return not self._pair_present(observer, sender)

    def connect_observer(self, key, observer, sender=blinker.ANY, weak=True, max_attempts=3):
        self.ledger[key] = {"observer": observer, "sender": sender, "weak": weak}
        last = None
        for attempt in range(1, max_attempts + 1):
            try:
                self.bus.connect(observer, sender=sender, weak=weak)
            except Exception as e:  # noqa: BLE001
                last = e
                self.audit.append(f"attempt {attempt}: connect raised {type(e).__name__}")
                if self._pair_present(observer, sender):
                    # Notification-class failure with committed registration:
                    # compensate to a clean boundary before retrying.
                    ok = self._verified_remove(observer, sender)
                    self.audit.append(f"reconcile removed committed pair verified={ok}")
                continue
            if self._pair_present(observer, sender):
                self.ledger[key]["status"] = "connected"
                self.audit.append(f"attempt {attempt}: connected cleanly")
                return {"ok": True, "attempts": attempt}
            last = RuntimeError("connect returned but pair absent")
        self.ledger[key]["status"] = "failed"
        return {"ok": False, "error": repr(last),
                "registered": self._pair_present(observer, sender)}


mgr_bus = blinker.Signal()
mgr = PluginManager(mgr_bus)
calls5: list[str] = []


def good_observer(sender, **kw):
    calls5.append("good")


def toxic_hook(signal, **kw):
    # a third-party lifecycle observer that always fails; contained by SafeLifecycle
    raise ValueError("toxic lifecycle observer")


mgr_bus.receiver_connected.connect(toxic_hook, weak=False)
# a pre-existing business subscription that must survive
mgr_bus.connect(lambda sender, **kw: calls5.append("existing"), weak=False)

result = mgr.connect_observer("plugin-a", good_observer, weak=False)
print("manager result:", result)
print("lifecycle signal captured errors:",
      [(name, type(e).__name__) for name, e in mgr_bus.receiver_connected.errors])
print("pair registered?", mgr._pair_present(good_observer, blinker.ANY))
mgr_bus.send("evt")
print("deliveries (existing + good, each once):", calls5)
print("manager audit:", mgr.audit)

# Retry the SAME key/object (e.g. manager re-driving) must not duplicate delivery
result2 = mgr.connect_observer("plugin-a", good_observer, weak=False)
print("second drive result:", result2)
mgr_bus.send("evt2")
print("deliveries after re-drive:", calls5)
print("wiring audit (idempotent hook effects):", mgr.audit)

# Genuine permanent failure: unweakable callable with weak=True -> TypeError
class Unweakable:
    __slots__ = ()

    def __call__(self, sender, **kw):
        return None


uw = Unweakable()
res_bad = mgr.connect_observer("plugin-b", uw, weak=True, max_attempts=2)
print("unweakable result:", res_bad)
print("unweakable pair present (must be False):", mgr._pair_present(uw, blinker.ANY))
print("audit tail:", mgr.audit[-4:])

print(f"\n{SEP}\nDONE\n{SEP}")
