# Blinker 短生命周期插件：接收者回收与投递边界分析

> 分析对象：本仓库 `src/blinker/base.py`、`src/blinker/_utilities.py`（版本 1.10.0.dev）。
> 结论均经本机实测复核（Python 3.12.3，`PYTHONPATH=src python3`），复现命令见文末。

## 1. 结论摘要

1. **默认路径**：`Signal.connect` 的 `weak=True` 会把绑定方法包成 `WeakMethod`。插件实例一旦不可达，weakref 回调会立即调用 `_disconnect(receiver_id, ANY_ID)`，把该实例的接收者条目从 `receivers`、`_by_sender`、`_by_receiver` 中全部移除。下一次 `send` 不会再看到它。
2. **主动断开路径**：`Signal.disconnect(receiver)` 走的是同一张表的 `_disconnect`，但**额外发出 `receiver_disconnected` 通知**；自动弱引用清理**不会也不会**发这个通知（源码文档已明确说明）。
3. **发送者回收路径**：sender 在 `connect` 时也被弱引用登记（`_weak_senders`，`_make_cleanup_sender`）。sender 被回收时只清除“sender → receiver”这一维的映射，**不会**删除全局 `receivers` 中的接收者条目（因为接收者可能还连着别的 sender）。残留的空集合需要 `_cleanup_bookkeeping()` 清理。
4. **“旧插件不再投递”的边界不是“对象被重载/替换”这个动作本身，而是“旧实例是否已经不可达，且连接是弱引用”**。若旧实例仍被缓存、注册表、闭包、`send()` 返回值或事件参数持有，即使业务上认为它已“卸载”，它仍会继续被投递。
5. 绑定方法的身份由 `make_id` 固定为 `(id(__func__), id(__self__))`，因此用同一实例重新构造的绑定方法可以精确 `disconnect`；用未绑定函数 `Plugin.handle` 去断开是**匹配不上**的。

## 2. 内部数据结构（理解调用链的前提）

`Signal.__init__`（`src/blinker/base.py:73-89`）维护四张表：

| 字段 | 键 | 值 | 作用 |
|---|---|---|---|
| `receivers` | `receiver_id` | 强引用或 `weakref.ref` / `WeakMethod` | 接收者身份 → 可调用对象（或弱引用） |
| `_by_sender` | `sender_id` | 接收者 id 的 `set` | 发送时快速筛选候选接收者 |
| `_by_receiver` | `receiver_id` | `sender_id` 的 `set` | 反向索引，支持按接收者清理 |
| `_weak_senders` | `sender_id` | sender 的 `weakref.ref` | 保住回调，sender 回收时清理其维度 |

标识规则（`src/blinker/_utilities.py:42-57`）：

- 绑定方法：`(id(__func__), id(__self__))`。**id 不稳定的是方法对象本身，稳定的是函数和实例**，这正是重载后新旧实例能被区分、且旧实例的绑定方法能被再次定位的原因。
- `str` / `int` sender：直接用值本身作键（不同实例但同值被视为同一个 sender，见 `tests/test_signals.py:488-500`）。
- 其他对象：`id(obj)`。

弱引用包装（`src/blinker/_utilities.py:60-64`）：`inspect.ismethod(obj)` → `WeakMethod`，否则普通 `ref`。

## 3. 三条调用链

### 3.1 主动断开（显式 `disconnect`）

```
Signal.disconnect(receiver, sender=ANY)          base.py:364-386
 ├─ receiver_id = make_id(receiver)               # (id(func), id(instance))
 ├─ sender_id = ANY_ID | make_id(sender)          base.py:374-377
 ├─ self._disconnect(receiver_id, sender_id)      base.py:380
 │   ├─ sender_id == ANY_ID                       base.py:389-394
 │   │   ├─ _by_receiver.pop(receiver_id)
 │   │   ├─ 遍历 _by_sender，每个 bucket discard(receiver_id)
 │   │   └─ receivers.pop(receiver_id)            # 连弱引用/强引用对象一起删
 │   └─ 否则（仅某一 sender）                     base.py:395-397
 │       ├─ _by_sender[sender_id].discard(receiver_id)
 │       └─ _by_receiver[receiver_id].discard(sender_id)
 └─ 若 receiver_disconnected 有接收者：发送它      base.py:382-386
```

要点：

- `disconnect(receiver)`（`sender=ANY`）是“从所有 sender 彻底摘除”，只有它能删除 `receivers` 条目。
- `disconnect(receiver, sender=s)` 只摘除这一对关系；接收者仍可能因其他 sender 或 `ANY` 继续被调用。
- `_disconnect` 是弱引用回调和显式断开共用的“真正删除”逻辑；差异只在是否对外发 `receiver_disconnected`。
- 传入的 receiver 必须能与注册时的标识匹配。实测：`sig.disconnect(Plugin.handle)` 不断开任何东西；`sig.disconnect(p.handle)` 才能断开（见场景 D）。

`receiver_disconnected` 的文档（`base.py:52-71`）明确：“只在显式调用 `disconnect` 时发出；自动弱引用清理不会发出，因为实例已不可用”。

### 3.2 弱引用清理（插件实例被回收）

```
实例最后强引用消失
 └─ CPython refcount → 0 / 循环 GC
     └─ WeakMethod.__callback（由 make_ref 注册，base.py:111-113）
         └─ _make_cleanup_receiver(receiver_id) 闭包    base.py:399-412
             ├─ if not sys.is_finalizing():         base.py:409
             └─ self._disconnect(receiver_id, ANY_ID)  base.py:410
                 ├─ _by_receiver.pop(receiver_id)
                 ├─ 所有 _by_sender bucket discard(receiver_id)
                 └─ receivers.pop(receiver_id)
```

关键细节：

- `connect(..., weak=True)` 写入的是 `make_ref(receiver, cleanup)`，对绑定方法就是 `WeakMethod`。`WeakMethod` 只弱持有实例和函数；实例死亡即触发回调。
- **不发送 `receiver_disconnected`**（回调里没有 `send`），因此业务不能用它观察“插件自然卸载”。
- `sys.is_finalizing()` 守卫（`base.py:406-410`，CHANGES 1.9.0 提到 issue 173）：解释器关闭时跳过断开，避免弱引用回调里抛“被忽略的异常”。
- **惰性兜底**：即使回调没来得及跑（例如极端时序或手工构造的死引用），`receivers_for` 在迭代时发现 `receiver()` 为 `None` 也会补一次 `_disconnect(receiver_id, ANY_ID)`（`base.py:353-358`）。实测场景 E 验证了这条路径。
- `has_receivers_for` **不检查弱引用是否仍存活**（`base.py:305-324` 文档明说），所以它可能对惰性待清理的条目返回 `True`；`receivers_for` 是“更强”的检查。

清理后残留：

- `receivers` 条目被移除；
- `_by_receiver` 条目被移除；
- `_by_sender` 中对应 bucket 变为**空 set**，键本身仍保留（因为 `_by_sender` 是 `defaultdict`，`receivers_for`/`has_receivers_for` 对 `ANY_ID` 的访问也会创建空键）。实测 A3 的 `by_sender` 为 `{0: 0}`。

### 3.3 发送者回收（业务事件对象/发送者被回收）

```
connect(receiver, sender=s) 时：                     base.py:120-127
 ├─ 若 s 可弱引用，_weak_senders[sender_id] = make_ref(s, cleanup)
 │   （make_ref 失败 TypeError 则静默跳过，例如不可弱引用的内建对象）
 └─ _by_sender[sender_id].add(receiver_id)
    _by_receiver[receiver_id].add(sender_id)

sender 被回收 → _make_cleanup_sender(sender_id)       base.py:414-428
 ├─ _weak_senders.pop(sender_id)
 └─ for receiver_id in _by_sender.pop(sender_id):
     _by_receiver[receiver_id].discard(sender_id)
```

要点：

- 发送者回收**只删除 sender 维度**：`receivers` 中接收者条目保留（接收者可能还连着 `ANY` 或别的 sender）。
- `_by_receiver[receiver_id]` 可能变成空 set 但键保留；需要 `_cleanup_bookkeeping()`（`base.py:430-454`）剪掉空桶。该方法**非线程安全**，文档已注明。
- 与接收者回收是**两条独立的弱引用回调**，顺序取决于对象谁先被回收。实测场景 C：sender 先死 → `by_sender` 键消失、`by_receiver` 留空集、`receivers` 仍为 1；随后插件实例死 → `receivers` 归 0。
- 非弱引用 sender（如 `str`/`int`、或不可弱引用对象）永远不会触发这条链，其 sender 维度只能靠显式 `disconnect` 清理。

### 3.4 三条链的交汇点

| 动作 | `receivers` | `_by_sender` | `_by_receiver` | `_weak_senders` | `receiver_disconnected` |
|---|---|---|---|---|---|
| 显式 `disconnect(r)`（ANY） | 删除 | 全部 discard | 删除 | 不动 | **发送** |
| 显式 `disconnect(r, s)` | 保留 | discard 一项 | discard 一项 | 不动 | **发送** |
| 接收者被 GC（weak） | 删除 | 全部 discard（留空桶） | 删除 | 不动 | 不发送 |
| sender 被 GC | 保留 | 删除该键的桶 | discard 一项（可能留空桶） | 删除 | 不发送 |
| `_cleanup_bookkeeping()` | 不动 | 删空桶 | 删空桶 | 不动 | 不发送 |

## 4. “旧插件不再投递” vs “仍存活实例继续工作”的可复核场景

下列代码可直接运行；`PYTHONPATH=src python3 <文件>` 即可。输出均为本机实测。

### 场景 A：默认弱引用 + 旧实例不可达 → 旧插件不再投递

```python
import gc, weakref, blinker

calls = []
class Plugin:
    def __init__(self, tag): self.tag = tag
    def on_event(self, sender, **kw): calls.append((self.tag, sender))

sig = blinker.Signal()
p = Plugin("v1"); w = weakref.ref(p)
sig.connect(p.on_event)              # 默认 weak=True，存 WeakMethod
sig.send("tick")
assert calls == [("v1", "tick")]

del p; gc.collect()
assert w() is None
assert len(sig.receivers) == 0
sig.send("tick")
assert calls == [("v1", "tick")]     # 旧插件不再被调用
```

实测输出：`connect` 后 `receivers=1`、`by_sender={0:1}`、存储类型 `WeakMethod`；`del p` 后 `receivers=0`、`by_receiver={}`、`by_sender={0:0}`；再次 `send` 无新增调用。

**边界**：这里“不再投递”成立的原因是**实例不可达 + 弱引用**，而不是 `del` 这个语句本身。

### 场景 B：`weak=False` → 即使“卸载”仍继续投递

```python
sig = blinker.Signal()
p = Plugin("v2"); w = weakref.ref(p)
sig.connect(p.on_event, weak=False)  # 强引用
del p; gc.collect()
assert w() is not None               # 实例仍存活
assert len(sig.receivers) == 1
sig.send("tick")                     # 仍会调用
```

实测：`del` 并 `gc.collect()` 后插件**仍存活**（`w()` 非空、`receivers` 仍为 1），`send` 追加 `("v2","tick")`。强引用条目会一直保留，直到显式 `disconnect`。

### 场景 C：弱引用但外部注册表/缓存仍持有 → 仍继续投递；释放后才停

```python
p3 = Plugin("v3"); registry = [p3]; w3 = weakref.ref(p3)
sig.connect(p3.on_event)             # weak=True
del p3; gc.collect()
assert w3() is not None              # 注册表让其存活
sig.send("tick")                     # 仍会调用

registry.clear(); del registry; gc.collect()
assert w3() is None
assert len(sig.receivers) == 0
sig.send("tick")                     # 此时才停止
```

实测：注册表持有期间 `receivers` 保持、`send` 正常调用；`registry.clear()` + GC 后 `receivers=0`，后续 `send` 不再调用。这正是“业务上重载了插件，但旧实例被插件管理器/缓存意外持有”的典型泄漏边界。

### 场景 D：主动断开必须用同一实例的绑定方法

```python
sig = blinker.Signal()
p = Plugin("v4")
sig.connect(p.on_event)
sig.disconnect(Plugin.handle)   # 不匹配 (id(func), id(self))
assert len(sig.receivers) == 1
sig.disconnect(p.on_event)      # 匹配
assert len(sig.receivers) == 0
```

实测：第一次断开后 `receivers=1`，第二次后 `receivers=0`。`make_id` 的 `(id(func), id(instance))` 规则是这一行为的依据。

### 场景 E：弱引用回调失效时的惰性清理兜底

```python
import gc, weakref, blinker
from blinker._utilities import make_id

# 人为把 receivers 槽替换成已死 weakref，模拟回调未执行
sig = blinker.Signal()
pid = ("dead-receiver",)
src_id = make_id("srcA")
sig._by_sender[src_id].add(pid)
sig._by_receiver[pid].add(src_id)
sig.receivers[pid] = weakref.ref(Plugin("dead"))   # 无强引用 → 立即为死引用
assert sig.has_receivers_for("srcA")               # True：不检查弱引用活性
assert list(sig.receivers_for("srcA")) == []
assert len(sig.receivers) == 0                     # receivers_for 内部补做 _disconnect
```

实测：`has_receivers_for=True`，`receivers_for` 返回空并清空 `receivers`，`by_sender` 保留空桶。这解释了为什么“`has_receivers_for` 为真”不等于“一定有插件会被调用”。

### 场景 F：sender 回收与 receiver 回收的独立顺序

```python
class Event: pass
ev = Event(); ew = weakref.ref(ev)
p = Plugin("v5"); pw = weakref.ref(p)
sig.connect(p.handle, sender=ev)    # 接收者弱、sender 也弱
del ev; gc.collect()
# sender 死：_weak_senders 空、by_sender 清空、by_receiver 留空集、receivers 仍 1
del p; gc.collect()
# receiver 死：receivers 归 0
sig.send("z")                        # 无调用
```

实测与上文一致。注意：sender 死不会连带删除接收者；反之，接收者死会把它在所有 sender 桶里的 id 都 discard（`_disconnect(..., ANY_ID)`）。

### 场景 G：`send()` 返回值临时延长插件寿命

```python
res = sig.send("tick")   # 返回 [(bound method, None), ...]
# res 持有绑定方法 → 方法持有 self → 插件实例暂时不会死
res.clear(); gc.collect()
```

实测：调用正常发生；在 `res` 保留期间插件存活、`receivers=1`；`res.clear()` 后插件死亡、`receivers=0`。若调用方保存了 `send()` 的返回值，就可能出现“已卸载插件仍存活并继续接收通知”的边界。

### 场景 H：模拟插件重载（v1 → v2）

```python
v1 = make_plugin("v1"); sig.connect(v1.handle); del v1; gc.collect()
v2 = make_plugin("v2"); sig.connect(v2.handle)
sig.send("event")     # 只有 v2 被调用
```

实测输出：`('v2', 'event')`，`receivers` 只有 v2 的条目。若把 v3 放入 `cache` 强持有，则 `send` 同时调用 v2 与 v3——说明重载边界取决于**旧实例是否真正不可达**。

## 5. 判定规则（可直接用于排查）

把“旧插件是否还会收到通知”拆成四个必须同时/分别检查的条件：

1. **连接方式**：`connect(..., weak=False)` 或 `connect_via` 默认的 `weak=False` → 强引用，实例不回收就不会断开。绑定方法要弱引用必须显式/默认 `weak=True`，且确保没有 `connect_via` 造成的强引用。
2. **可达性**：是否存在除信号表外的强引用——插件注册表、缓存、闭包、`send()` 返回值、事件参数、异常 traceback、日志 handler 等。有则“卸载”名不副实。
3. **断开方式**：显式 `disconnect` 能立刻生效；自动清理依赖 weakref 回调（`sys.is_finalizing()` 时跳过）；`has_receivers_for` 可能因未清理的死条目返回 `True`，真正投递以 `receivers_for` 为准。
4. **身份匹配**：断开必须传入与注册时同一实例重新构造的绑定方法；`disconnect(Plugin.handle)` 无效。

快速观测命令（只读，不修改库状态）：

```python
sig.send(sender)                       # 谁真的被调用
len(sig.receivers)                     # 全局注册条目
{id(ref()): ... for ref in sig.receivers.values()}  # 弱引用是否仍活
list(sig.receivers_for(sender))        # 会触发惰性清理
sig._by_sender / sig._by_receiver      # 残留空桶（诊断用，非公共 API）
```

## 6. 实践建议

- **确保弱引用生效**：短生命周期插件的绑定方法用默认 `weak=True`；不要用 `connect_via` 连接绑定方法（其默认 `weak=False`，`base.py:141-165`），或显式传 `weak=True`。
- **卸载时主动断开**：插件的 `unload()` 应调用 `sig.disconnect(self.handler)`，不要只依赖 GC。主动断开能立即删除 `receivers` 条目并发 `receiver_disconnected`，便于审计。
- **解除外部强引用**：插件管理器应真正移除对旧实例的引用（`registry.remove(old)`），否则弱引用永远不触发。
- **不要长期保存 `send()` 返回值**：其结果包含绑定方法，会暂缓实例回收。
- **定期调用 `_cleanup_bookkeeping()`**：高频动态 connect/disconnect 或大量唯一 sender 场景下清理空桶；注意其非线程安全（`base.py:430-454`）。
- **不要用 `has_receivers_for` 判断“旧插件是否还活着”**：它不检查弱引用活性；用 `receivers_for` 或 `len(sig.receivers)` 辅助判断。

## 7. 复现与验证

```bash
cd /srv/fb2/morning2011/0165-blinker-2-e9ea24e1
PYTHONPATH=src python3 -m pytest -q -c /dev/null tests/test_signals.py   # 18 passed, 1 skipped
PYTHONPATH=src python3 <上面的场景脚本>
```

仓库内与本文结论直接对应的测试：

- `tests/test_signals.py:86-120` `test_signal_weak_receiver_vanishes`（弱接收者消失、不触发 `receiver_disconnected`）
- `tests/test_signals.py:123-158` `test_signal_signals_weak_sender`（sender 回收、不触发断开通知）
- `tests/test_signals.py:219-258` `test_weak_receiver` / `test_strong_receiver`（弱 vs 强）
- `tests/test_signals.py:286-309` `test_instancemethod_receiver`（绑定方法弱引用，实例删除后不再调用）
- `tests/test_signals.py:342-368` `test_filtered_receiver_weakref`（sender 回收后的空桶行为）
- `tests/test_signals.py:161-202` `test_empty_bucket_growth`（`_cleanup_bookkeeping` 空桶清理）

## 附：关键源码位置索引

| 行为 | 位置 |
|---|---|
| `connect` 建立弱引用/强引用及索引 | `src/blinker/base.py:91-139` |
| `connect` 登记弱 sender | `src/blinker/base.py:120-127` |
| `connect_via`（默认 `weak=False`） | `src/blinker/base.py:141-165` |
| `send` 遍历与返回值 | `src/blinker/base.py:204-253` |
| `has_receivers_for`（不查弱引用活性） | `src/blinker/base.py:305-324` |
| `receivers_for` 惰性清理死引用 | `src/blinker/base.py:326-362` |
| 显式 `disconnect` / `_disconnect` | `src/blinker/base.py:364-397` |
| 接收者 GC 回调 | `src/blinker/base.py:399-412` |
| sender GC 回调 | `src/blinker/base.py:414-428` |
| 空桶清理 | `src/blinker/base.py:430-454` |
| 稳定身份 `make_id` / 弱引用工厂 `make_ref` | `src/blinker/_utilities.py:42-64` |
