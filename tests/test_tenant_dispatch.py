"""Tenant-scoped event dispatch tests for the plugin-directory scenario.

场景：插件目录按租户分发事件
----------------------------
插件目录维护两类订阅范围：

* 全局范围（global scope）：对应同一个 :class:`blinker.Signal` 上以
  :data:`blinker.ANY` 为 sender 的订阅，或独立的全局总线；
* 租户范围（tenant scope）：以某个租户对象为 sender 的订阅，或每个租户
  独立的租户总线。

同一个插件接收器可能同时挂在全局发件人和某个租户发件人上。一条业务事件
在整次投递中只能产生一次回调、一份回执（``Signal.send`` 返回的
``(receiver, return_value)`` 集合）；解除租户订阅后，全局订阅仍须收到
该租户的事件。

本模块覆盖任务要求的四个方面：

1. 全局与局部订阅的去重：``test_dual_scope_*`` / ``test_distinct_*`` 等；
2. 解除订阅的顺序：``test_unsubscribe_*`` 系列；
3. 多个发件人（租户）交错投递：``test_interleaved_*`` /
   ``test_raw_interleaved_*``；
4. receiver 的返回集合与回调次数稳定：
   ``test_receipt_set_and_callback_counts_stable_over_rounds`` 与
   ``test_returned_receipts_match_recorded_callbacks``。

两套目录实现共用同一份契约测试（``directory`` fixture 参数化）：

* :class:`SingleBusPluginDirectory`：单个 :class:`blinker.Signal`，
  靠 ``_by_sender[ANY_ID] | _by_sender[sender_id]`` 的接收器 id 集合并集
  完成原生去重；
* :class:`MultiBusPluginDirectory`：全局总线与每租户总线相互独立，
  由目录在投递时按接收器稳定身份合并去重。
"""

from __future__ import annotations

import collections.abc as c
import typing as t
from dataclasses import dataclass
from dataclasses import field

import pytest

import blinker
from blinker._utilities import make_id

T = t.TypeVar("T")

Receiver = c.Callable[..., t.Any]
Results = list[tuple[Receiver, t.Any]]


@dataclass(frozen=True)
class Tenant:
    """A tenant sender identity.

    Tenants are compared by identity (they are neither ``str`` nor ``int``,
    so :func:`blinker._utilities.make_id` uses ``id()``). The directory keeps
    one canonical instance per tenant id so routing stays consistent.
    """

    id: str
    display_name: str = ""

    def __post_init__(self) -> None:
        if not self.display_name:
            object.__setattr__(self, "display_name", self.id)

    def __repr__(self) -> str:
        return f"Tenant(id={self.id!r})"


@dataclass(frozen=True)
class CallRecord:
    """One recorded receiver invocation."""

    receiver: str
    tenant: str
    event_id: str
    sequence: int
    payload: dict[str, t.Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Receipt:
    """One acknowledgment produced by a receiver for one business event."""

    receiver: str
    tenant: str
    event_id: str
    sequence: int


class RecordingReceiver:
    """A plugin receiver that counts calls and returns a stable receipt.

    Every invocation appends a :class:`CallRecord` and returns a
    :class:`Receipt` carrying the per-receiver invocation sequence, so the
    returned collection from a dispatch can be compared against the recorded
    callback history exactly.
    """

    def __init__(self, name: str) -> None:
        self.name = name
        self.calls: list[CallRecord] = []
        self.receipts: list[Receipt] = []
        self._sequence = 0

    def __call__(self, sender: t.Any, *, event_id: str, **payload: t.Any) -> Receipt:
        self._sequence += 1
        tenant_id = sender.id if isinstance(sender, Tenant) else str(sender)
        record = CallRecord(
            receiver=self.name,
            tenant=tenant_id,
            event_id=event_id,
            sequence=self._sequence,
            payload=dict(payload),
        )
        self.calls.append(record)
        receipt = Receipt(
            receiver=self.name,
            tenant=tenant_id,
            event_id=event_id,
            sequence=self._sequence,
        )
        self.receipts.append(receipt)
        return receipt

    @property
    def call_count(self) -> int:
        return len(self.calls)

    def event_log(self) -> list[tuple[str, str]]:
        """Return ``(tenant_id, event_id)`` pairs in invocation order."""
        return [(call.tenant, call.event_id) for call in self.calls]


class BasePluginDirectory:
    """Plugin directory routing business events to global/tenant scopes."""

    def __init__(self) -> None:
        self._tenants: dict[str, Tenant] = {}

    def add_tenant(self, tenant_id: str, display_name: str | None = None) -> Tenant:
        """Register (or return the canonical instance of) a tenant."""
        tenant = self._tenants.get(tenant_id)
        if tenant is None:
            tenant = Tenant(tenant_id, display_name or tenant_id)
            self._tenants[tenant_id] = tenant
        return tenant

    def tenant(self, tenant_id: str) -> Tenant:
        return self._tenants[tenant_id]

    def subscribe_global(self, receiver: Receiver) -> None:
        """Attach ``receiver`` to the global scope."""
        raise NotImplementedError

    def subscribe_tenant(self, tenant: Tenant, receiver: Receiver) -> None:
        """Attach ``receiver`` to one tenant's local scope."""
        raise NotImplementedError

    def unsubscribe_tenant(self, tenant: Tenant, receiver: Receiver) -> None:
        """Remove only the tenant-local subscription."""
        raise NotImplementedError

    def unsubscribe_global(self, receiver: Receiver) -> None:
        """Remove the global subscription."""
        raise NotImplementedError

    def dispatch(self, tenant: Tenant, event_id: str, **payload: t.Any) -> Results:
        """Deliver one business event and return the receipt tuples."""
        raise NotImplementedError


class SingleBusPluginDirectory(BasePluginDirectory):
    """Directory backed by one :class:`blinker.Signal`.

    Global subscriptions connect with ``sender=ANY``; tenant subscriptions
    connect with the canonical :class:`Tenant` instance as sender. Blinker's
    ``receivers_for`` unions the ``ANY`` bucket and the tenant bucket as a set
    of receiver ids, so a receiver registered at both scopes is yielded (and
    receipted) exactly once.
    """

    def __init__(self) -> None:
        super().__init__()
        self.bus = blinker.Signal(doc="plugin directory event bus")

    def subscribe_global(self, receiver: Receiver) -> None:
        self.bus.connect(receiver, sender=blinker.ANY, weak=False)

    def subscribe_tenant(self, tenant: Tenant, receiver: Receiver) -> None:
        self.bus.connect(receiver, sender=tenant, weak=False)

    def unsubscribe_tenant(self, tenant: Tenant, receiver: Receiver) -> None:
        self.bus.disconnect(receiver, sender=tenant)

    def unsubscribe_global(self, receiver: Receiver) -> None:
        # blinker treats disconnect(receiver) as disconnect from ANY sender,
        # which removes the receiver from every sender bucket.
        self.bus.disconnect(receiver)

    def dispatch(self, tenant: Tenant, event_id: str, **payload: t.Any) -> Results:
        return self.bus.send(tenant, event_id=event_id, **payload)


class MultiBusPluginDirectory(BasePluginDirectory):
    """Directory with a separate global bus and one bus per tenant.

    The buses are independent Signals, so the same receiver attached to both
    would otherwise be invoked twice for one event. :meth:`dispatch` merges
    the receivers visible on both buses, deduplicates by the stable receiver
    identity used internally by blinker, and invokes each receiver once.
    """

    def __init__(self) -> None:
        super().__init__()
        self.global_bus = blinker.Signal(doc="global plugin event bus")
        self.tenant_buses: dict[str, blinker.Signal] = {}

    def _bus_for(self, tenant: Tenant) -> blinker.Signal:
        return self.tenant_buses.setdefault(tenant.id, blinker.Signal())

    def subscribe_global(self, receiver: Receiver) -> None:
        self.global_bus.connect(receiver, weak=False)

    def subscribe_tenant(self, tenant: Tenant, receiver: Receiver) -> None:
        self._bus_for(tenant).connect(receiver, sender=tenant, weak=False)

    def unsubscribe_tenant(self, tenant: Tenant, receiver: Receiver) -> None:
        self._bus_for(tenant).disconnect(receiver, sender=tenant)

    def unsubscribe_global(self, receiver: Receiver) -> None:
        self.global_bus.disconnect(receiver)

    def dispatch(self, tenant: Tenant, event_id: str, **payload: t.Any) -> Results:
        candidates: list[Receiver] = list(self.global_bus.receivers_for(tenant))
        tenant_bus = self.tenant_buses.get(tenant.id)
        if tenant_bus is not None:
            candidates.extend(tenant_bus.receivers_for(tenant))

        seen: set[t.Hashable] = set()
        results: Results = []
        for receiver in candidates:
            key = make_id(receiver)
            if key in seen:
                continue
            seen.add(key)
            value = receiver(tenant, event_id=event_id, **payload)
            results.append((receiver, value))
        return results


@pytest.fixture(
    params=["single_bus", "multi_bus"],
    ids=["single-bus", "multi-bus"],
)
def directory(request: pytest.FixtureRequest) -> BasePluginDirectory:
    """Run the shared tenant-dispatch contract against both implementations."""
    if request.param == "single_bus":
        return SingleBusPluginDirectory()
    return MultiBusPluginDirectory()


def receipt_values(results: list[tuple[Receiver, T]]) -> set[T]:
    """Normalize blinker's order-undefined result list to a set of values."""
    return {value for _, value in results}


def receipt_for(
    receiver: RecordingReceiver, tenant_id: str, event_id: str, sequence: int
) -> Receipt:
    return Receipt(receiver.name, tenant_id, event_id, sequence)


# ---------------------------------------------------------------------------
# 1. 全局与局部订阅的去重
# ---------------------------------------------------------------------------


def test_dual_scope_same_receiver_single_callback_and_receipt(
    directory: BasePluginDirectory,
) -> None:
    acme = directory.add_tenant("acme")
    plugin = RecordingReceiver("billing")

    directory.subscribe_global(plugin)
    directory.subscribe_tenant(acme, plugin)

    results = directory.dispatch(acme, "invoice.created", amount=42)

    # 同一次业务事件：接收器只回调一次，载荷原样送达。
    assert plugin.call_count == 1
    assert plugin.event_log() == [("acme", "invoice.created")]
    assert plugin.calls[0].payload == {"amount": 42}

    # 返回集合中恰好一份回执，且结果配对的就是该接收器。
    assert len(results) == 1
    assert results[0][0] is plugin
    assert receipt_values(results) == {
        receipt_for(plugin, "acme", "invoice.created", 1)
    }


def test_distinct_receivers_at_overlapping_scopes_each_one_receipt(
    directory: BasePluginDirectory,
) -> None:
    acme = directory.add_tenant("acme")
    globex = directory.add_tenant("globex")

    shared = RecordingReceiver("shared")  # 全局 + acme 双重订阅
    global_only = RecordingReceiver("global-only")
    acme_only = RecordingReceiver("acme-only")
    globex_only = RecordingReceiver("globex-only")

    directory.subscribe_global(shared)
    directory.subscribe_tenant(acme, shared)
    directory.subscribe_global(global_only)
    directory.subscribe_tenant(acme, acme_only)
    directory.subscribe_tenant(globex, globex_only)

    results = directory.dispatch(acme, "order.placed")

    assert shared.call_count == 1
    assert global_only.call_count == 1
    assert acme_only.call_count == 1
    assert globex_only.call_count == 0

    # 去重只合并“同一个接收器”，不同接收器各自保留一份回执。
    assert len(results) == 3
    assert receipt_values(results) == {
        receipt_for(shared, "acme", "order.placed", 1),
        receipt_for(global_only, "acme", "order.placed", 1),
        receipt_for(acme_only, "acme", "order.placed", 1),
    }
    paired = {
        (receiver.name, value.event_id, value.sequence)
        for receiver, value in results
        if isinstance(receiver, RecordingReceiver) and isinstance(value, Receipt)
    }
    assert paired == {
        ("shared", "order.placed", 1),
        ("global-only", "order.placed", 1),
        ("acme-only", "order.placed", 1),
    }


def test_receiver_on_global_and_multiple_tenants_dedups_per_event(
    directory: BasePluginDirectory,
) -> None:
    acme = directory.add_tenant("acme")
    globex = directory.add_tenant("globex")
    plugin = RecordingReceiver("platform")

    directory.subscribe_global(plugin)
    directory.subscribe_tenant(acme, plugin)
    directory.subscribe_tenant(globex, plugin)

    first = directory.dispatch(acme, "e1")
    second = directory.dispatch(globex, "e2")
    third = directory.dispatch(acme, "e3")

    # 三次业务事件各产生一次回调；若按订阅份数投递会是 6 次。
    assert plugin.call_count == 3
    assert plugin.event_log() == [
        ("acme", "e1"),
        ("globex", "e2"),
        ("acme", "e3"),
    ]
    assert receipt_values(first) == {receipt_for(plugin, "acme", "e1", 1)}
    assert receipt_values(second) == {receipt_for(plugin, "globex", "e2", 2)}
    assert receipt_values(third) == {receipt_for(plugin, "acme", "e3", 3)}


def test_function_and_bound_method_receivers_are_deduplicated(
    directory: BasePluginDirectory,
) -> None:
    acme = directory.add_tenant("acme")
    function_calls: list[tuple[str, str]] = []

    def on_event(sender: t.Any, *, event_id: str, **_: t.Any) -> str:
        function_calls.append((sender.id, event_id))
        return f"function-receipt:{event_id}"

    class Plugin:
        def __init__(self) -> None:
            self.method_calls: list[tuple[str, str]] = []

        def handle(self, sender: t.Any, *, event_id: str, **_: t.Any) -> str:
            self.method_calls.append((sender.id, event_id))
            return f"method-receipt:{event_id}"

    plugin = Plugin()
    handler = plugin.handle  # 固定同一个 bound method 对象参与两次订阅

    directory.subscribe_global(on_event)
    directory.subscribe_tenant(acme, on_event)
    directory.subscribe_global(handler)
    directory.subscribe_tenant(acme, handler)

    results = directory.dispatch(acme, "boot")

    assert function_calls == [("acme", "boot")]
    assert plugin.method_calls == [("acme", "boot")]
    assert len(results) == 2
    assert receipt_values(results) == {
        "function-receipt:boot",
        "method-receipt:boot",
    }


def test_global_only_receiver_receives_every_tenant_event(
    directory: BasePluginDirectory,
) -> None:
    acme = directory.add_tenant("acme")
    globex = directory.add_tenant("globex")
    initech = directory.add_tenant("initech")
    watcher = RecordingReceiver("watcher")

    directory.subscribe_global(watcher)

    directory.dispatch(acme, "a")
    directory.dispatch(globex, "g")
    directory.dispatch(initech, "i")

    assert watcher.call_count == 3
    assert watcher.event_log() == [
        ("acme", "a"),
        ("globex", "g"),
        ("initech", "i"),
    ]


def test_tenant_only_receiver_is_isolated_to_its_tenant(
    directory: BasePluginDirectory,
) -> None:
    acme = directory.add_tenant("acme")
    globex = directory.add_tenant("globex")
    local = RecordingReceiver("acme-local")

    directory.subscribe_tenant(acme, local)

    directory.dispatch(acme, "a1")
    directory.dispatch(globex, "g1")
    directory.dispatch(acme, "a2")

    assert local.call_count == 2
    assert local.event_log() == [("acme", "a1"), ("acme", "a2")]


# ---------------------------------------------------------------------------
# 2. 解除订阅的顺序
# ---------------------------------------------------------------------------


def test_unsubscribe_tenant_keeps_global_subscription(
    directory: BasePluginDirectory,
) -> None:
    """核心需求：解除租户订阅后，全局订阅仍接收该租户事件且只有一份回执。"""
    acme = directory.add_tenant("acme")
    plugin = RecordingReceiver("ops")

    directory.subscribe_global(plugin)
    directory.subscribe_tenant(acme, plugin)

    first = directory.dispatch(acme, "e1")
    assert plugin.call_count == 1
    assert len(first) == 1

    directory.unsubscribe_tenant(acme, plugin)

    second = directory.dispatch(acme, "e2")

    # 全局范围继续投递；双重注册已解除，依然恰好一次回调、一份回执。
    assert plugin.call_count == 2
    assert plugin.event_log() == [("acme", "e1"), ("acme", "e2")]
    assert len(second) == 1
    assert receipt_values(second) == {receipt_for(plugin, "acme", "e2", 2)}


def test_unsubscribe_one_tenant_leaves_other_tenant_scopes(
    directory: BasePluginDirectory,
) -> None:
    acme = directory.add_tenant("acme")
    globex = directory.add_tenant("globex")
    plugin = RecordingReceiver("shared")

    directory.subscribe_global(plugin)
    directory.subscribe_tenant(acme, plugin)
    directory.subscribe_tenant(globex, plugin)

    directory.dispatch(acme, "a1")
    directory.dispatch(globex, "g1")

    directory.unsubscribe_tenant(acme, plugin)

    directory.dispatch(acme, "a2")  # 只剩全局范围
    directory.dispatch(globex, "g2")  # 全局 + globex 局部，仍去重为一次

    assert plugin.call_count == 4
    assert plugin.event_log() == [
        ("acme", "a1"),
        ("globex", "g1"),
        ("acme", "a2"),
        ("globex", "g2"),
    ]


def test_unsubscribe_tenant_then_global_stops_all_delivery(
    directory: BasePluginDirectory,
) -> None:
    acme = directory.add_tenant("acme")
    plugin = RecordingReceiver("lifecycle")

    directory.subscribe_global(plugin)
    directory.subscribe_tenant(acme, plugin)

    directory.dispatch(acme, "e1")
    directory.unsubscribe_tenant(acme, plugin)
    directory.dispatch(acme, "e2")  # 全局仍在
    directory.unsubscribe_global(plugin)

    results = directory.dispatch(acme, "e3")

    assert results == []
    assert plugin.call_count == 2
    assert plugin.event_log() == [("acme", "e1"), ("acme", "e2")]


def test_unsubscribing_without_subscription_is_idempotent(
    directory: BasePluginDirectory,
) -> None:
    acme = directory.add_tenant("acme")
    ghost = RecordingReceiver("ghost")

    # 从未订阅时解除不应抛异常。
    directory.unsubscribe_tenant(acme, ghost)
    directory.unsubscribe_global(ghost)
    assert directory.dispatch(acme, "e") == []
    assert ghost.call_count == 0

    plugin = RecordingReceiver("plugin")
    directory.subscribe_global(plugin)
    directory.subscribe_tenant(acme, plugin)

    # 订阅期间的一次投递正常产生一份回执。
    assert len(directory.dispatch(acme, "e1")) == 1
    assert plugin.call_count == 1

    # 重复解除（含重复解除同一范围）保持幂等。
    directory.unsubscribe_tenant(acme, plugin)
    directory.unsubscribe_tenant(acme, plugin)
    directory.unsubscribe_global(plugin)
    directory.unsubscribe_global(plugin)

    assert directory.dispatch(acme, "e2") == []
    assert plugin.call_count == 1  # 解除后的投递不再回调


def test_resubscribe_tenant_after_unsubscribe_keeps_single_receipt(
    directory: BasePluginDirectory,
) -> None:
    acme = directory.add_tenant("acme")
    plugin = RecordingReceiver("re-sub")

    directory.subscribe_global(plugin)
    directory.subscribe_tenant(acme, plugin)
    assert len(directory.dispatch(acme, "e1")) == 1

    directory.unsubscribe_tenant(acme, plugin)
    assert len(directory.dispatch(acme, "e2")) == 1  # 全局兜底

    directory.subscribe_tenant(acme, plugin)  # 重新挂回租户范围
    results = directory.dispatch(acme, "e3")

    # 重新形成双重订阅后，去重仍然成立，不会变成两次回调。
    assert plugin.call_count == 3
    assert len(results) == 1
    assert receipt_values(results) == {receipt_for(plugin, "acme", "e3", 3)}


def test_single_bus_global_disconnect_clears_tenant_bucket_too() -> None:
    """单总线模型下 ``disconnect(receiver)`` 是 ALL-sender 解除。

    顺序语义需要显式固定：先解除全局（默认 ANY）会把该接收器从租户桶
    一并移除；之后重新只订阅租户范围，投递恢复。
    """
    directory = SingleBusPluginDirectory()
    acme = directory.add_tenant("acme")
    plugin = RecordingReceiver("p")

    directory.subscribe_global(plugin)
    directory.subscribe_tenant(acme, plugin)
    assert len(directory.dispatch(acme, "e1")) == 1

    receiver_id = make_id(plugin)
    tenant_id = make_id(acme)
    assert receiver_id in directory.bus.receivers
    assert tenant_id in directory.bus._by_sender

    directory.unsubscribe_global(plugin)

    assert receiver_id not in directory.bus.receivers
    assert list(directory.bus.receivers_for(acme)) == []
    assert directory.dispatch(acme, "e2") == []
    assert plugin.call_count == 1

    directory.subscribe_tenant(acme, plugin)
    results = directory.dispatch(acme, "e3")

    assert plugin.call_count == 2
    assert len(results) == 1
    assert receipt_values(results) == {receipt_for(plugin, "acme", "e3", 2)}


def test_multi_bus_global_unsubscribe_leaves_tenant_bus_subscription() -> None:
    """多总线模型下两个范围相互独立：解除全局不影响租户总线订阅。"""
    directory = MultiBusPluginDirectory()
    acme = directory.add_tenant("acme")
    plugin = RecordingReceiver("p")

    directory.subscribe_global(plugin)
    directory.subscribe_tenant(acme, plugin)
    directory.dispatch(acme, "e1")
    assert plugin.call_count == 1

    directory.unsubscribe_global(plugin)

    # 租户总线上的局部订阅仍然有效。
    remaining = list(directory.tenant_buses[acme.id].receivers_for(acme))
    assert remaining == [plugin]

    results = directory.dispatch(acme, "e2")
    assert plugin.call_count == 2
    assert len(results) == 1
    assert receipt_values(results) == {receipt_for(plugin, "acme", "e2", 2)}

    directory.unsubscribe_tenant(acme, plugin)
    assert directory.dispatch(acme, "e3") == []
    assert plugin.call_count == 2


def test_naive_separate_bus_fanout_without_dedup_duplicates_receipt() -> None:
    """对照实验：两条独立总线各自 send 同一事件会产生两份回执。

    这正是目录去重层（见 :class:`MultiBusPluginDirectory.dispatch`）
    需要消除的重复投递，也说明去重不能依赖 blinker 的单信号集合合并。
    """
    global_bus = blinker.Signal()
    tenant_bus = blinker.Signal()
    delivered: list[str] = []

    def receiver(sender: t.Any, *, event_id: str, **_: t.Any) -> str:
        delivered.append(event_id)
        return f"receipt:{event_id}"

    acme = Tenant("acme")
    global_bus.connect(receiver, weak=False)
    tenant_bus.connect(receiver, sender=acme, weak=False)

    global_results = global_bus.send(acme, event_id="e1")
    tenant_results = tenant_bus.send(acme, event_id="e1")

    assert delivered == ["e1", "e1"]
    assert len(global_results) == 1
    assert len(tenant_results) == 1
    assert [value for _, value in global_results + tenant_results] == [
        "receipt:e1",
        "receipt:e1",
    ]


# ---------------------------------------------------------------------------
# 3. 多发件人交错投递
# ---------------------------------------------------------------------------


def test_interleaved_multi_tenant_delivery_routing(
    directory: BasePluginDirectory,
) -> None:
    """三个租户的事件交错到达，校验每条事件的回执集合与各接收器日志。"""
    acme = directory.add_tenant("acme")
    globex = directory.add_tenant("globex")
    initech = directory.add_tenant("initech")

    shared = RecordingReceiver("shared")  # 全局 + acme 双重订阅
    global_watch = RecordingReceiver("global-watch")  # 仅全局
    acme_local = RecordingReceiver("acme-local")  # 仅 acme
    globex_local = RecordingReceiver("globex-local")  # 仅 globex

    directory.subscribe_global(shared)
    directory.subscribe_tenant(acme, shared)
    directory.subscribe_global(global_watch)
    directory.subscribe_tenant(acme, acme_local)
    directory.subscribe_tenant(globex, globex_local)

    # 显式路由计划：每个交错事件预期命中的接收器；shared 虽双重订阅，
    # 在单个事件的回执集合中只出现一次。回执序号按各接收器自身的
    # 累计回调次数递增，因此由计数器按路由计划推导，而不是手写。
    routing: list[tuple[Tenant, str, list[str]]] = [
        (acme, "a-1", ["shared", "global-watch", "acme-local"]),
        (globex, "g-1", ["shared", "global-watch", "globex-local"]),
        (acme, "a-2", ["shared", "global-watch", "acme-local"]),
        (initech, "i-1", ["shared", "global-watch"]),
        (globex, "g-2", ["shared", "global-watch", "globex-local"]),
        (acme, "a-3", ["shared", "global-watch", "acme-local"]),
    ]

    per_dispatch_receipts: list[set[Receipt]] = []
    expected_receipts: list[set[Receipt]] = []
    sequence_counters: dict[str, int] = {}
    total_returned = 0

    for tenant, event_id, expected_names in routing:
        results = directory.dispatch(tenant, event_id)
        per_dispatch_receipts.append(receipt_values(results))
        total_returned += len(results)

        expected_set: set[Receipt] = set()
        for name in expected_names:
            sequence_counters[name] = sequence_counters.get(name, 0) + 1
            expected_set.add(
                Receipt(
                    name,
                    tenant.id,
                    event_id,
                    sequence_counters[name],
                )
            )
        expected_receipts.append(expected_set)

    # 每次投递的回执集合（顺序无关，集合内去重）与路由计划逐事件一致。
    assert per_dispatch_receipts == expected_receipts

    # 每个接收器看到的交错序列严格等于其订阅范围。
    assert shared.event_log() == [
        ("acme", "a-1"),
        ("globex", "g-1"),
        ("acme", "a-2"),
        ("initech", "i-1"),
        ("globex", "g-2"),
        ("acme", "a-3"),
    ]
    assert global_watch.event_log() == shared.event_log()
    assert acme_local.event_log() == [
        ("acme", "a-1"),
        ("acme", "a-2"),
        ("acme", "a-3"),
    ]
    assert globex_local.event_log() == [
        ("globex", "g-1"),
        ("globex", "g-2"),
    ]
    assert shared.call_count == 6
    assert global_watch.call_count == 6
    assert acme_local.call_count == 3
    assert globex_local.call_count == 2

    # 返回的回执总数必须等于回调总数（无重复、无丢失）。
    total_callbacks = (
        shared.call_count
        + global_watch.call_count
        + acme_local.call_count
        + globex_local.call_count
    )
    assert total_returned == total_callbacks == 17

    # 返回集合中的每一份回执都能在接收器的回调记录中找到，反之亦然。
    returned_all = {
        receipt for receipts in per_dispatch_receipts for receipt in receipts
    }
    recorded_all = set(
        shared.receipts
        + global_watch.receipts
        + acme_local.receipts
        + globex_local.receipts
    )
    assert returned_all == recorded_all


# ---------------------------------------------------------------------------
# 4. 返回集合与回调次数的稳定性
# ---------------------------------------------------------------------------


def test_receipt_set_and_callback_counts_stable_over_rounds(
    directory: BasePluginDirectory,
) -> None:
    acme = directory.add_tenant("acme")
    globex = directory.add_tenant("globex")
    shared = RecordingReceiver("shared")
    acme_local = RecordingReceiver("acme-local")

    directory.subscribe_global(shared)
    directory.subscribe_tenant(acme, shared)
    directory.subscribe_tenant(acme, acme_local)

    rounds = 5
    total_returned = 0
    for round_no in range(1, rounds + 1):
        for tenant, suffix in ((acme, "a"), (globex, "g")):
            event_id = f"r{round_no}-{suffix}"
            results = directory.dispatch(tenant, event_id)
            total_returned += len(results)

            # acme 事件路由到 shared（双重订阅去重）+ acme_local；
            # globex 事件只路由到全局的 shared。
            assert len(results) == (2 if tenant is acme else 1)
            assert all(isinstance(value, Receipt) for _, value in results)

    # 每轮每个事件只回调一次：shared 共 10 次（而非 20 次）。
    assert shared.call_count == rounds * 2
    assert acme_local.call_count == rounds
    assert total_returned == shared.call_count + acme_local.call_count == 15

    # 回执序号连续、事件 id 无重复，交错顺序稳定。
    assert [receipt.event_id for receipt in shared.receipts] == [
        f"r{round_no}-{suffix}"
        for round_no in range(1, rounds + 1)
        for suffix in ("a", "g")
    ]
    assert len({receipt.event_id for receipt in shared.receipts}) == rounds * 2


def test_returned_receipts_match_recorded_callbacks_across_unsubscribe(
    directory: BasePluginDirectory,
) -> None:
    acme = directory.add_tenant("acme")
    plugin = RecordingReceiver("p")

    directory.subscribe_global(plugin)
    directory.subscribe_tenant(acme, plugin)

    returned: list[Receipt] = []
    for event_id in ("e1", "e2", "e3"):
        returned.extend(receipt_values(directory.dispatch(acme, event_id)))

    # 解除租户订阅后的事件仍由全局订阅产生回执。
    directory.unsubscribe_tenant(acme, plugin)
    returned.extend(receipt_values(directory.dispatch(acme, "e4")))

    assert [receipt.event_id for receipt in plugin.receipts] == [
        "e1",
        "e2",
        "e3",
        "e4",
    ]
    assert sorted(returned, key=lambda receipt: receipt.event_id) == sorted(
        plugin.receipts, key=lambda receipt: receipt.event_id
    )


# ---------------------------------------------------------------------------
# 5. blinker 原语层面的补充刻画测试（目录去重所依赖的机制）
# ---------------------------------------------------------------------------


def test_raw_signal_union_of_any_and_tenant_bucket_dedups() -> None:
    sig = blinker.Signal()
    receiver = RecordingReceiver("raw")
    acme = Tenant("acme")
    globex = Tenant("globex")

    sig.connect(receiver, sender=blinker.ANY, weak=False)
    sig.connect(receiver, sender=acme, weak=False)

    results = sig.send(acme, event_id="e1")
    assert receiver.event_log() == [("acme", "e1")]
    assert len(results) == 1
    assert results[0][0] is receiver
    assert results[0][1] == receipt_for(receiver, "acme", "e1", 1)

    # 其他租户的 sender 只命中 ANY 桶，接收器仍只调用一次。
    results_other = sig.send(globex, event_id="e2")
    assert receiver.event_log() == [("acme", "e1"), ("globex", "e2")]
    assert len(results_other) == 1
    assert results_other[0][1] == receipt_for(receiver, "globex", "e2", 2)


def test_raw_scoped_disconnect_removes_only_tenant_membership() -> None:
    sig = blinker.Signal()
    receiver = RecordingReceiver("raw")

    sig.connect(receiver, sender=blinker.ANY, weak=False)
    sig.connect(receiver, sender="acme", weak=False)

    sig.send("acme", event_id="e1")
    assert receiver.call_count == 1

    # 按显式 sender 解除：租户桶成员移除，ANY（全局）成员保留。
    sig.disconnect(receiver, sender="acme")
    sig.send("acme", event_id="e2")
    sig.send("globex", event_id="e3")

    assert receiver.event_log() == [
        ("acme", "e1"),
        ("acme", "e2"),
        ("globex", "e3"),
    ]
    assert receiver.call_count == 3

    # 默认（sender=ANY）解除移除全部成员，之后不再投递。
    sig.disconnect(receiver)
    assert sig.send("acme", event_id="e4") == []
    assert receiver.call_count == 3


def test_raw_interleaved_string_senders_keep_per_receiver_counts() -> None:
    sig = blinker.Signal()
    global_receiver = RecordingReceiver("global")
    acme_receiver = RecordingReceiver("acme-only")

    sig.connect(global_receiver, weak=False)  # sender=ANY
    sig.connect(acme_receiver, sender="acme", weak=False)

    sequence: list[tuple[str, str]] = [
        ("acme", "a1"),
        ("globex", "g1"),
        ("acme", "a2"),
        ("acme", "a3"),
        ("globex", "g2"),
    ]

    result_sizes: list[int] = []
    for sender_id, event_id in sequence:
        results = sig.send(sender_id, event_id=event_id)
        result_sizes.append(len(results))

    # acme 事件命中两个接收器（各自不同），globex 事件只命中全局接收器。
    assert result_sizes == [2, 1, 2, 2, 1]
    assert global_receiver.event_log() == [
        ("acme", "a1"),
        ("globex", "g1"),
        ("acme", "a2"),
        ("acme", "a3"),
        ("globex", "g2"),
    ]
    assert acme_receiver.event_log() == [
        ("acme", "a1"),
        ("acme", "a2"),
        ("acme", "a3"),
    ]
    assert global_receiver.call_count == 5
    assert acme_receiver.call_count == 3
    assert sum(result_sizes) == (global_receiver.call_count + acme_receiver.call_count)
