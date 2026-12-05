# Blinker 接收器接入失败语义分析：异常、重试与订阅状态的真实边界

- 分析对象：本仓库 `src/blinker/`（`pyproject.toml` 标注 `version = "1.10.0.dev"`；工作区 `src/blinker/base.py` 与环境中已安装的 blinker 1.9.0 `base.py` `diff` 为 0 行，即结论对这份实际代码与 1.9.0 发布代码同样成立）
- 核心文件：`src/blinker/base.py`（`Signal`）、`src/blinker/_utilities.py`（`make_id` / `make_ref`）
- 验证方式：通读代码 + 可运行场景脚本 `.task-scratch/scenarios.py`（以 `PYTHONPATH=src python3 .task-scratch/scenarios.py` 执行，完整输出存于 `.task-scratch/run-output.txt`），下文引用的实测输出均来自该次运行
- 日期：2026-12-05

---

## 1. 问题复述与核心结论

插件管理器的打算可以拆成三步：

1. 调用 Blinker 的 `Signal.connect(observer, ...)` 接入观察者；
2. 把 `connect()` 抛出的**任何异常**解释为"该观察者注册被拒绝"；
3. 失败后自动重试接入。

题设还给出一个关键约束：**接入过程中被执行的回调本身还能改变其他订阅**。

在 Blinker 的实际代码里，`connect()` **不会调用新接入的那个 receiver**（`base.py:91-139` 只做登记，receiver 要等后续 `send()` 才被调用）。`connect()` 内部唯一同步执行的用户回调，是登记完成后对生命周期信号 `receiver_connected` 的 fan-out（`base.py:129-133`）。因此"接入观察者时抛出的异常"在这份代码中只有三个可能来源：

- `receiver_connected` 的某个观察者回调抛异常（最主要，且回调可以任意 `connect`/`disconnect` 其他订阅）；
- 注册准备阶段 `make_ref()` 对不可弱引用的 callable 抛 `TypeError`（`base.py:110-113`、`_utilities.py:60-64`）；
- 补偿路径里 `disconnect()` 再次发送 `receiver_disconnected` 时，其观察者回调抛异常（`base.py:136` → `base.py:382-386`）。

**总体判定：这套"异常即拒绝、失败即重试"的做法不能同时保证题目要求的三件事。**

| 目标 | 朴素做法（catch 任意异常 → 视为拒绝 → 自动重试） | 本报告第 6 节的恢复方案 |
|---|---|---|
| 失败原子性（接入要么完整生效、要么干净回滚到接入前） | ❌ 不成立。注册写状态先于通知且无事务；库只对 `TypeError` 做一次带二次通知的补偿，对其他异常零清理；补偿通知自身还可能再抛异常并掩盖原异常 | ⚠️ 只能在 **Blinker 订阅表层面**做到"单对 `(receiver, sender)` 已确认存在或已确认移除"；回调造成的任意副作用不在事务边界内，需调用方幂等/补偿配合 |
| 重复接入的业务效果（重试不产生重复业务、不重复触发副作用） | ⚠️ 分层成立：同一 callable + 同一 sender 的重复登记在 map/set 层幂等、不会重复投递；但每次 `connect` 都重发 `receiver_connected`，通知侧副作用重复；重试若重建包装器/闭包则产生新 id 的孤儿注册，一次投递被执行多次 | ✅ 稳定 callable 身份 + 同参数重试 + 生命周期副作用幂等键 + 通知隔离后，投递层 exactly-once、业务接线效果一次 |
| 既有订阅存活（失败接入不破坏其他已存在订阅） | ⚠️ 不同 receiver 的条目不会被库的精确清理删除；但：① fan-out 遇异常中断，排在后面的生命周期观察者本次漏通知；② 回调对其他订阅的变更已提交、永不回滚；③ `TypeError` 补偿在 `sender=ANY` 时是宽口径删除，会连带删掉同一 callable 在其他 sender 上的既有订阅（实测复现）；④ 补偿链异常会改变调用方所见异常 | ✅ 精确到 `(rid, sid)` 的对账补偿 + 隔离 fan-out + 受控生命周期回调契约后，可保证其他订阅条目与本次通知不被失败接入牵连；第三方裸回调与任意外部副作用仍属调用方限制 |

最重要的一句话：**`connect()` 把异常抛给调用方，并不等于回滚已经完成；异常类型也无法区分"注册已生效但通知失败"、"补偿已完成但补偿通知失败"和"注册阶段就失败、状态从未写入"。** 恢复方案必须以对账后的 Blinker 内部状态为准，而不是以异常或"我调用过 disconnect"为准。

---

## 2. Blinker `connect()` 的真实执行序列

`src/blinker/base.py:91-139`（省略 docstring）：

```python
def connect(self, receiver, sender=ANY, weak=True) -> F:
    receiver_id = make_id(receiver)                       # C1 稳定 id
    sender_id = ANY_ID if sender is ANY else make_id(sender)

    if weak:
        self.receivers[receiver_id] = make_ref(           # C2 写 receivers
            receiver, self._make_cleanup_receiver(receiver_id)
        )
    else:
        self.receivers[receiver_id] = receiver

    self._by_sender[sender_id].add(receiver_id)           # C3 写两个索引
    self._by_receiver[receiver_id].add(sender_id)

    if sender is not ANY and sender_id not in self._weak_senders:
        try:                                              # C4 弱 sender 跟踪
            self._weak_senders[sender_id] = make_ref(
                sender, self._make_cleanup_sender(sender_id)
            )
        except TypeError:
            pass

    if "receiver_connected" in self.__dict__ and self.receiver_connected.receivers:
        try:
            self.receiver_connected.send(                 # C5 同步发生命周期通知
                self, receiver=receiver, sender=sender, weak=weak
            )
        except TypeError:
            # TODO no explanation or test for this
            self.disconnect(receiver, sender)             # C5-补偿：公共 disconnect
            raise

    return receiver                                        # C6 只有走到这里才返回
```

由此得到几个对本问题决定性的事实。

### 2.1 所有登记状态在通知之前就已经生效

C2–C4 对 `self.receivers`、`self._by_sender`、`self._by_receiver`、`self._weak_senders` 的写入，全部发生在 C5 通知之前。也就是说，**当 `receiver_connected` 的第一个回调开始执行时，新观察者在 Blinker 看来已经是一个完整、可投递的订阅者**。C5 抛异常不会撤销 C2–C4（除非异常恰好是 `TypeError` 并走进 C5 的补偿分支）。

### 2.2 `receiver_connected` 是一个独立 Signal，且通知 fan-out 没有逐接收者隔离

`receiver_connected` 是 `cached_property`（`base.py:41-50`），它本身返回一个**新的 `Signal` 实例**。只有在有人访问过 `sig.receiver_connected`（典型是订阅生命周期事件）之后，它才会进入 `sig.__dict__`，C5 的守卫 `"receiver_connected" in self.__dict__` 才为真。换言之：**如果没有任何生命周期观察者，`connect()` 根本不发通知，也就不存在"回调异常导致接入失败"这一类问题。**

C5 调用的是普通 `Signal.send`（`base.py:204-253`），其投递循环是：

```python
for receiver in self.receivers_for(sender):
    ...
    result = receiver(sender, **kwargs)     # base.py:249
    results.append((receiver, result))
return results
```

循环体内没有 `try/except`。任一生命周期观察者抛异常，异常立即沿 `send` → `connect` 传播，**本次 fan-out 中排在后面的观察者不会被调用**。`send` 的文档也明确承诺（`base.py:223-225`）："If a receiver raises an exception, that exception will propagate up."

`receivers_for`（`base.py:326-362`）在遍历前把待投递 id 收集成一个**新集合**（`base.py:342-345`）：

```python
if sender_id in self._by_sender:
    ids = self._by_sender[ANY_ID] | self._by_sender[sender_id]
else:
    ids = self._by_sender[ANY_ID].copy()
```

这带来两个细节：

- 遍历的是 id 快照；回调中增删订阅不会改变本轮 `ids`，但被删掉的 id 在 `self.receivers.get(receiver_id)` 处可能取到 `None` 而被 `continue`（`base.py:348-351`）。
- 集合遍历顺序不确定（除非用文档允许的 `set_class` 换成有序集合，`base.py:33-39`）。所以"哪个回调先跑、抛异常时谁还没跑"在原生 `set` 下是顺序相关的。

### 2.3 唯一的库内补偿只认 `TypeError`，而且补偿动作本身会再发通知

C5 的 `except TypeError`（`base.py:134-137`）是全文件中 `connect` 路径上唯一的回滚逻辑，带一个 `# TODO no explanation or test for this` 注释。它调用公共方法 `self.disconnect(receiver, sender)`，然后 `raise` 原异常。注意：

- `RuntimeError`、`ValueError`、插件自定义的 `RegistrationRejected` 等**都不是 `TypeError`**，不会触发任何清理。实测 S1 中 `RuntimeError` 之后目标 pair 仍在三个映射里。
- `disconnect`（`base.py:364-386`）的顺序是**先删状态、后发通知**：

```python
receiver_id = make_id(receiver)
self._disconnect(receiver_id, sender_id)                  # base.py:380 状态删除

if ("receiver_disconnected" in self.__dict__
        and self.receiver_disconnected.receivers):
    self.receiver_disconnected.send(self, receiver=receiver, sender=sender)  # 386
```

  因此补偿过程中 `_disconnect` 一定先执行；但随后的 `receiver_disconnected.send` 同样是无隔离 fan-out，**如果某个 disconnected 观察者抛异常，这个新异常会从 `disconnect` 抛出，穿过 `connect` 的 `except TypeError` 块，使块尾的 `raise`（重抛原 TypeError）根本执行不到**。调用方最终看到的是 disconnected 回调的异常，而原 `TypeError` 只保留在 `__context__` 链上。实测 S2c 精确复现了这一点。

- `disconnect` 的通知是**无条件**的：即使目标 pair 从未注册、`_disconnect` 什么都没删，只要 `receiver_disconnected` 有订阅者，就会发一条 disconnected 通知。探针实测：对一个从未 `connect` 过的 lambda 调用 `sig.disconnect(lambda)`，disconnected 观察者仍收到 `{'receiver': <lambda>, 'sender': ANY}`。这意味着调用方若在"状态未知"时盲目补偿，会制造虚假的断连事件，再次触发观察者副作用。

### 2.4 `_disconnect` 的删除粒度：显式 sender 是精确的，`ANY` 是宽口径的

`base.py:388-397`：

```python
def _disconnect(self, receiver_id, sender_id):
    if sender_id == ANY_ID:
        if self._by_receiver.pop(receiver_id, None) is not None:
            for bucket in self._by_sender.values():
                bucket.discard(receiver_id)     # 从所有 sender 桶移除
        self.receivers.pop(receiver_id, None)   # 连 receivers 条目一起删
    else:
        self._by_sender[sender_id].discard(receiver_id)
        self._by_receiver[receiver_id].discard(sender_id)
```

- 用**显式 sender** 调用 `connect(receiver, sender="s1")` 后，补偿 `disconnect(receiver, "s1")` 只删 `("s1", rid)` 这一对，作用域精确。
- 用默认 `sender=ANY` 接入时，补偿 `disconnect(receiver, ANY)` 走宽口径分支：把该 `receiver_id` 从**每一个** `_by_sender` 桶（包括它此前在 `"channel-A"` 等显式 sender 上的既有订阅）中 discard，并弹出 `receivers[rid]`。实测 S2b：先在干净总线上建立 `shared → "channel-A"` 订阅并成功投递一次，再安装会抛 `TypeError` 的生命周期钩子，然后对同一个 `shared` 做一次 `sender=ANY` 的 connect（失败）→ 库自动补偿 → `channel-A` 桶被清空，之后 `send("channel-A")` 不再投递 `shared`。**一次"ANY 接入失败的回滚"杀掉了同一 callable 的既有显式 sender 订阅。**

### 2.5 重试时"身份"由 `make_id` 决定，而身份取决于你是否复用同一个对象

`_utilities.py:42-57`：

```python
def make_id(obj):
    if inspect.ismethod(obj):
        return id(obj.__func__), id(obj.__self__)   # 绑定方法：跨次绑定稳定
    if isinstance(obj, (str, int)):
        return obj
    return id(obj)                                   # 普通函数/可调用实例：对象 id
```

- 重试时**复用同一个 receiver 对象**（同一函数、同一持有实例的绑定方法、同一插件观察者实例）→ `receiver_id` 相同 → C2 覆盖同一个 `receivers[rid]` 键、C3 对同一 set 成员 `add`（幂等）。投递时 `receivers_for` 从 id 集合取一次，**不会因为 connect 两次而投递两次**（实测 S1：两次 connect 后两次 `send`，目标各收到一条）。
- 重试时**重新走工厂创建闭包/包装器**（`make_observer(plugin)` 每次 `def observer` 都是新函数对象）→ `id()` 不同 → 新 `receiver_id` → 旧注册不会被去重。若旧观察者是 `weak=False` 或被管理器/ledger 强引用，它永久留在表里，一次 `send` 对新旧两个 id 各投递一次（实测 S3：两次失败/半失败接入后 `receivers` 有 2 个 id，一次 send 产出 `['plugin-observer', 'plugin-observer']`）。
- `weak=True` 时用 `make_ref`（`_utilities.py:60-64`）：普通对象走 `weakref.ref`，绑定方法走 `WeakMethod`（它是 `weakref.ref` 的子类；`WeakMethod()` 每次返回新的绑定方法对象，所以对账时用 `is` 比较会失败、要用 `==` 或直接比 `make_id`/映射键）。对没有 `__weakref__` 槽的 callable（例如 `class U: __slots__=(); def __call__...`），`make_ref` 在 C2 赋值语句的 RHS 求值阶段就抛 `TypeError: cannot create weak reference ...`，**此时 C2 赋值尚未发生、C3 也未执行**，状态完全未写（实测 S5 的 `Unweakable` 用例）。

---

## 3. 沿通知与后续投递：失败瞬间哪些状态已经生效

把一次"带生命周期观察者且观察者抛异常"的 `connect` 排成时间线（括号内为本次实测对应的场景）：

| 时刻 | Blinker 订阅表状态 | 可观察的通知 / 后续投递 | 异常抛出后的命运 |
|---|---|---|---|
| T0 进入 `connect` | 接入前状态 | — | — |
| T1 C2 写 `receivers[rid]`（弱引用或强引用） | 新观察者已在 `receivers` | 尚无通知 | 非 TypeError 路径保留；TypeError 路径稍后被补偿弹出 |
| T2 C3 写 `_by_sender[sid]`、`_by_receiver[rid]` | 新 pair 已可被 `receivers_for` 枚举 | 尚无通知 | 同上 |
| T3 C4 登记弱 sender（仅显式 sender 且可弱引用） | `_weak_senders[sid]` 可能新增 | — | 补偿不清理此项；仅弱引用，残留影响小 |
| T4 C5 `receiver_connected.send(bus, receiver=..., sender=..., weak=...)` 开始 | 注册状态不变 | 生命周期信号按集合顺序逐个回调 | — |
| T4a 排在抛点之前的生命周期回调 | 它们可能已调用任意 `connect`/`disconnect`（改动**其他**订阅）、写插件注册表、开资源、发外部消息 | 这些回调的副作用**已经发生且可被外部观察** | 库不追踪、不回滚 |
| T4b 某个回调抛异常 | 新 pair 仍在表中（异常不回滚 map） | `send` 循环终止，异常进入 `connect` 的 try | 取决于异常类型 |
| T4c 排在抛点之后的生命周期回调 | 它们自身的订阅条目仍在 | **本次 `receiver_connected` 通知永远不会送达它们**（订阅存活、事件丢失） | 下次 `connect` 重发通知时它们才有机会执行 |
| T5a 异常是 `TypeError` | `connect` 调公共 `disconnect` → `_disconnect` 先删 map（`base.py:380`） | 接着发送 `receiver_disconnected`（又一轮 fan-out；其回调副作用同样已提交） | map 清理通常已完成；但若 disconnected 回调再抛，调用方看到新异常且原异常挂在 `__context__`（S2c） |
| T5b 异常不是 `TypeError` | **map 原样保留，新观察者完整注册** | `connect` 直接把异常抛给调用方；C6 `return` 不执行 | 后续任何 `bus.send(...)` 都会投递到该观察者（S1 实测 `target` 收到 `'evt'`，既有 `old_subscriber` 也正常收到） |
| T6 插件管理器 catch | 调用方此刻无法从异常区分 T5a/T5b/T5c | 管理器若记录"注册被拒绝"，其台账与 Blinker 实际表已经**不一致** | — |
| T7 管理器重试 | 同对象同参数：map 幂等无新条目，但 T4 通知整条链**再跑一遍**；新对象：新增 rid 条目 | 又一轮 `receiver_connected`（+ 可能的 `receiver_disconnected`） | 副作用重复；换对象则重复投递风险（S3） |
| T8 之后业务 `send` | `receivers_for` 用快照枚举、解析弱引用、跳过已死弱引用并惰性 `_disconnect` | 所有仍在表中的 rid（包括"自以为被拒绝"的那个）都会被投递 | 投递结果是检验注册真实状态的最终证据 |

### 3.1 实测输出摘录（`.task-scratch/run-output.txt`）

**S0 — fan-out 在首个异常处中断（用 Blinker 文档允许的 `set_class` 有序集合消除顺序不确定性）：**

```text
send raised: RuntimeError boom from lifecycle observer
call order observed: ['a', 'boom'] -> receiver b ran? False
```

**S1 — `RuntimeError`（非 TypeError）发生在 `receiver_connected` 回调中：库零清理，注册生效，后续投递照常；同对象重试 map 幂等但通知副作用跑两轮：**

```text
--- naive plugin-manager attempt 1 (same target object) ---
connect outcome: raised RuntimeError
exception: RuntimeError('connect-hook failed (not TypeError)')
pair present after failed connect? True
[bus1 after failed attempt 1]
  receivers ids      : [132987714112544, 132987714113184]   # old_subscriber + target_observer
  _by_sender         : {0: [132987714112544, 132987714113184]}
  _by_receiver       : {132987714112544: [0], 132987714113184: [0]}
side effects so far: ['lc_before:target_observer', 'lc_after:...', 'lc_boom:side-effect-for:target_observer']
--- subsequent delivery bus1.send('evt') ---
target deliveries: ['evt']
old subscriber deliveries: ['evt']
observer side-effect subscription on other_bus deliveries: ['other-sender']
--- naive retry attempt 2 (SAME observer object ...) ---
connect outcome: raised RuntimeError
pair present after retry? True
target deliveries after two connects + one send: ['evt', 'evt2'] (one entry per send => no duplicate dispatch)
old subscriber deliveries: ['evt', 'evt2']
lifecycle side-effect ledger ...: [ ... 第一轮三条 ..., ... 第二轮三条 ... ]
```

> 注：原生 `set` 下本轮三个钩子的实际执行顺序是 `lc_before → lc_after → lc_boom`（抛点恰好最后），所以三个钩子都执行了；S0 用有序集合证明了"抛点不在最后时，后续钩子被跳过"这一机制。顺序不确定本身就是风险的一部分。

**S2a — 回调签名错误导致 `TypeError`：库补偿删除 pair 并发出 disconnected 通知：**

```text
connect outcome: raised TypeError -> bad_signature_hook() got multiple values for argument 'receiver'
pair present? False
[bus2 after TypeError path]
  receivers ids      : []
  _by_sender         : {0: []}
  _by_receiver       : {}
receiver_disconnected notifications observed: [{'receiver': 't2', 'sender': ANY}]
send after rollback -> results: []
```

**S2b — `ANY` 补偿的宽口径误伤同一 callable 的既有显式 sender 订阅：**

```text
pre-existing channel-A delivery before bad hook: ['channel-A']
failed ANY connect outcome: raised TypeError
shared pair for channel-A still present? False
shared pair for ANY still present? False
[bus2b after compensated failed ANY connect]
  receivers ids      : []
  _by_sender         : {'channel-A': [], 0: []}
  _by_receiver       : {}
channel-A deliveries after rollback: ['channel-A'] -> pre-existing subscription was DESTROYED
```

**S2c — disconnected 观察者再抛异常，调用方看到的异常被替换，而 map 清理其实已完成：**

```text
caller sees: RuntimeError - disconnect notification hook failed
original TypeError preserved as __context__: TypeError
pair present (map cleanup ran before the failing disconnect notify)? False
```

**S3 — 每次重试新建包装器：新旧两个 rid 并存，一次投递执行两次业务：**

```text
attempt 1 (obs1): raised RuntimeError | obs1 registered despite failure? True
attempt 2 (obs2): returned function | obs2 registered? True
distinct ids? True | receivers count: 2
deliveries after send: ['plugin-observer', 'plugin-observer'] => business effect applied 2 times
```

**S4 — 回调对其他订阅的变更在外部失败后依然存活：**

```text
connect raised: RuntimeError
target4 registered (no rollback for RuntimeError)? True
keeper still registered? False        # 被 mutating_hook 里的 bus4.disconnect(keeper) 删除
companion on other4 registered? True # 被回调里的 other4.connect(...) 新增
delivery log: ['target4-delivered', 'companion-delivered']
=> keeper subscription stayed disconnected; companion stayed connected; target live
```

**S5 — 第 6 节恢复方案的原型（隔离生命周期 Signal + 管理器台账 + 对账补偿 + 同对象有界重试 + 幂等接线）：**

```text
manager result: {'ok': True, 'attempts': 1}
lifecycle signal captured errors: [('toxic_hook', 'ValueError'), ('toxic_hook', 'ValueError')]
pair registered? True
deliveries (existing + good, each once): ['existing', 'good']
manager audit: ['wiring APPLIED for <lambda>', 'wiring APPLIED for good_observer', 'attempt 1: connected cleanly']
second drive result: {'ok': True, 'attempts': 1}
deliveries after re-drive: ['existing', 'good', 'existing', 'good']
wiring audit (idempotent hook effects): [..., 'wiring deduped for good_observer', 'attempt 1: connected cleanly']
unweakable result: {'ok': False, 'error': 'TypeError("cannot create weak reference to \'Unweakable\' object")', 'registered': False}
unweakable pair present (must be False): False
audit tail: [..., 'attempt 1: connect raised TypeError', 'attempt 2: connect raised TypeError']
```

---

## 4. 对三个保证的逐项判定

### 4.1 失败原子性：朴素方案不成立

"注册被拒绝"在语义上要求：`connect()` 因任何原因未成功时，本次接入的全部效果（订阅表条目、已经发出的通知及其引发的状态变更）都应回到调用前，且重试不会在残留状态上叠加。代码现实是：

1. **登记与通知不是一个事务**。C2–C4 先提交，C5 后通知；通知失败不触发通用回滚。
2. **补偿覆盖面极窄**：只捕获 `TypeError`（`base.py:134`），且代码里留有"没有解释、没有测试"的 TODO。插件场景中最可能出现的是观察者主动抛的 `RuntimeError`/自定义异常——全部走 T5b 路径，注册原样生效（S1）。
3. **补偿不是原子回滚**：它复用公共 `disconnect`，会产生新的 `receiver_disconnected` 通知；该通知链上的异常可以替换调用方所见异常（S2c），但此时 map 已删——于是"调用方看到失败"与"状态实际已回滚"以相反的方式错配。
4. **异常不携带状态信息**。同样是 `connect()` 抛出异常，至少对应三种终态：注册仍在（S1）、注册已被补偿删除（S2a/S2c）、注册从未写入（不可弱引用，S5）。因此"catch 到异常 → 当作拒绝 → 重试"在不知道终态的情况下是盲操作。
5. **重试放大非原子性**：对已生效注册用同对象重试，表状态幂等但通知副作用再来一轮；用新对象重试则叠加出第二个注册（S3）。

结论：**失败原子性不能由"catch + retry"本身提供，也不能由 Blinker 当前 `connect` 实现提供（除 `TypeError` 且补偿通知顺利的窄路径外）。**

### 4.2 重复接入的业务效果：必须区分"投递幂等"与"业务幂等"

Blinker 数据结构对**同一身份的重复接入**是幂等的：`receivers` 以 `receiver_id` 为键、索引以 set 成员维护，`receivers_for` 对 id 集合枚举，同一 rid 一次 `send` 最多 yield 一次。这一点对重试是友好的——前提是重试复用同一 callable。

但"重复接入的业务效果"还包括通知链上的一切：

- 每次 `connect` 都发送一次 `receiver_connected`（失败尝试中 T4 已经发出的部分通知不会撤回；补偿还会发 `receiver_disconnected`）。管理器/插件在生命周期回调里做的计数、注册表登记、派生订阅接线、资源申请，都会按尝试次数重复（S1 的 side-effect ledger 恰好两轮；S5 中加了幂等键后第二次驱动才变成 `wiring deduped`）。
- 身份漂移会把"幂等重试"变成"重复注册"。插件管理器常见的写法是 `signal.connect(make_observer(plugin))`，若重试时再次调用工厂，新闭包就是新 id（S3）。即便第一次尝试"失败"（实际注册已生效），第二次成功后旧闭包仍是 `weak=False` 的强注册，业务事件被处理两次，且管理器台账只认识新对象，旧对象成为无法通过 `disconnect(新对象)` 清理的孤儿。
- connected/disconnected 事件交替还会让以事件计数维护的状态（如"已接入插件数"）抖动，即使最终投递不重复。

结论：**重复接入的正确业务效果 = 稳定身份（投递层幂等）＋ 生命周期副作用幂等/可补偿（业务层幂等）＋ 不把失败尝试的通知当作未发生。** 朴素重试三条都不满足。

### 4.3 既有订阅存活：map 层基本安全，通知层与副作用层有四个真实破坏面

库的清理严格按 `receiver_id` 作用域：`_disconnect(rid, sid)` 只 discard 目标 rid（`base.py:388-397`），不会遍历删除其他 receiver。S4 中 `keeper` 的消失是**回调自己调用 `bus4.disconnect(keeper)`** 的观察者副作用，不是库清理——这正是题目要求区分的两类行为（见第 5 节）。

但"既有订阅存活"在端到端意义上仍可能被失败接入破坏：

1. **通知中断导致既有生命周期观察者漏事件**。它们的订阅条目还在、后续 `send` 业务投递也不受影响，但本次"有新观察者接入"的通知没收到；若它们据此维护派生订阅（例如为新观察者再挂一个配套 receiver），派生状态会缺失或与实际表不一致（S0 机制）。
2. **回调对其他订阅的变更立即提交且无回滚**。回调里 `bus.disconnect(其他receiver)`、`other_signal.connect(...)` 都是正常的 Blinker 状态变更，外层 `connect` 成败都不影响它们（S4 实测 keeper 被删、companion 被加且后续投递成功）。题设"回调本身还能改变其他订阅"的风险正在这里：插件管理器把外层异常当拒绝并重试，却无法撤销回调已经完成的订阅手术。
3. **`ANY` 补偿的宽口径误伤同一 callable 的兄弟 sender 订阅**（S2b）。这是库自身清理逻辑的作用域问题，不是观察者副作用；插件管理器若对同一观察者在多个 sender 上接入、又在 ANY 接入时遇到 `TypeError`，会丢失既有显式 sender 订阅。
4. **补偿通知链异常与重入**。`receiver_disconnected` 回调抛异常会使调用方收到非原始异常（S2c）；生命周期回调中若对**同一个**信号再次 `connect/disconnect`，会重入同一通知 fan-out（代码允许；`receivers_for` 的 id 快照保证本轮遍历集合不被当场改写，但字典查找可能拿到被删条目而跳过）。

此外 Blinker 没有任何锁；`_cleanup_bookkeeping` 的文档明确写明 "Not threadsafe"（`base.py:430-450`），并描述了清理与另一线程 connect 同一 pair 竞争的风险。多线程下"catch → 对账 → 补偿 → 重试"的复合序列需要调用方自行串行化。

---

## 5. 库执行的清理 与 观察者副作用：责任分界

分析这类故障时必须把两类行为分开记账，因为它们的可回滚性完全不同：

| # | 行为 | 执行者 | 触发时机 | 作用域 | 异常/失败行为 | 谁能撤销 |
|---|---|---|---|---|---|---|
| L1 | 写 `receivers` / `_by_sender` / `_by_receiver` / `_weak_senders`（C2–C4） | **库** `Signal.connect` | 每次接入 | 本次 `rid`/`sid` | `make_ref` 对不可弱引用对象抛 `TypeError` 时，C2 赋值 RHS 先失败，状态未写（S5 `Unweakable`） | 这是注册本身 |
| L2 | `except TypeError` 中调用 `disconnect` → `_disconnect` 删 map | **库**（补偿路径） | 仅 C5 通知抛 `TypeError` | 显式 sender：精确 `(rid,sid)`；`ANY`：该 rid 的全部 sender 桶 + `receivers` 条目（宽口径，S2b） | `_disconnect` 是普通字典/集合操作，不抛；删除在发 disconnected 通知之前完成（S2c 证明即使后续通知抛错，map 已删） | 库的一次性补偿；不是事务回滚，不撤销通知 |
| L3 | 发送 `receiver_disconnected` 通知 | **库发送，观察者执行** | 公共 `disconnect` 被调用时（含 L2 补偿），且信号已物化且有订阅者 | 生命周期信号的全部订阅者 | 首个异常中断 fan-out 并向外传播，可掩盖 L2 对应的原始异常（S2c）；对未注册 pair 也会发（探针实测） | 库不补偿通知副作用 |
| L4 | 弱引用 receiver/sender 被 GC 后的 cleanup 回调（`_make_cleanup_receiver` / `_make_cleanup_sender`，`base.py:399-428`） | **库注册的 weakref callback** | 对象回收时（解释器关闭期间跳过 receiver 清理，`base.py:409`） | 对应 `rid`（ANY 口径）或 `sid` 的 sender 桶 | 异步、不发 `receiver_disconnected`（docstring `base.py:59-63` 明确说明） | 自动 |
| O1 | `receiver_connected` 回调内的业务逻辑：登记到插件台账、计数、日志、申请资源、发消息 | **观察者（插件/管理器）** | 每次 connect 的 C5，按集合顺序逐个 | 任意 | 抛异常即中断后续生命周期回调并使 `connect` 抛出（非 TypeError 无清理，S1） | **库完全不追踪、不回滚** |
| O2 | 回调内对**其他** Signal 或同一 Signal 的 `connect`/`disconnect` | **观察者调用库 API** | O1 执行途中 | 其他订阅条目（S4：删 keeper、加 companion） | 与普通接入/断开一样立即提交；若嵌套 connect 的通知再抛，异常沿重入链传播 | 无外层事务；只能由回调方自己做逆操作或幂等设计 |
| O3 | 插件管理器的 catch、重试、重建观察者 | **调用方** | `connect` 抛出后 | 产生新一轮 L1–O2 | 重试策略决定状态收敛方向（S3 的重复注册即来自 O3 的身份漂移） | 调用方自己负责 |

**审计原则**：故障复盘时，先看 Blinker 三个映射的实际内容确定 L1/L2/L4 的最终状态，再用通知日志/台账确定 O1/O2 已经发生了哪些不可逆或半可逆的效果。不能用"`connect` 抛了异常"推定 L2 发生过，也不能用"我在 except 里调了 `disconnect`"推定 O1/O2 被撤销。

---

## 6. 恢复方案：保留现有 `connect(...)` 接入调用方式

目标约束：插件与管理器的接入代码仍然写 `bus.connect(observer, sender=..., weak=...)`（`connect_via`、`connected_to` 底层也是同一个 `connect`，无需改调用风格）；恢复逻辑放在插件管理器的**接入编排层**和**生命周期事件治理**上。

### 6.1 方案架构（五个环节）

**环节 1 — 接入前准入，而不是接入后靠异常裁决。**
插件管理器在调用 `connect` 之前完成所有"注册被拒绝"意义上的校验（观察者可调用性、插件状态、sender 合法性、配额、依赖）。`receiver_connected` 通知定位为**事后观察/接线事件**，不承担准入裁决权。这样"生命周期回调抛异常"在设计上就不再等于"注册被拒绝"——题设中错误的因果链从源头切断。

**环节 2 — 稳定身份与强引用台账。**
管理器为每个受管观察者分配稳定 `key`，ledger 保存 `{key: (observer, sender, weak)}`；所有重试复用**同一个 observer 对象**（插件实例方法则持有插件实例）。受管的长生命周期插件观察者建议 `weak=False`（或 ledger 自身强引用），避免弱引用 GC 带来的时序不确定性。禁止在重试循环里调用工厂生成新闭包。

**环节 3 — 隔离生命周期 fan-out，把"观察者异常"限制在观察者自己身上。**
在总线创建后、任何生命周期订阅者接入前，用一个逐接收者捕获异常的 `Signal` 子类替换 `sig.__dict__` 中的 `receiver_connected` / `receiver_disconnected`（`cached_property` 是非数据描述符，实例 `__dict__` 同名键会遮蔽它；而 `connect` 的守卫正好检查 `"receiver_connected" in self.__dict__`）。原型即 S5 中验证过的实现：

```python
from inspect import iscoroutinefunction
import blinker

class SafeLifecycleSignal(blinker.Signal):
    """生命周期信号：单个观察者失败不中断其余观察者，也不使 connect 抛出。"""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.errors: list[tuple[object, BaseException]] = []

    def send(self, sender=None, /, *, _async_wrapper=None, **kwargs):
        if self.is_muted:
            return []
        results = []
        for receiver in self.receivers_for(sender):
            try:
                if iscoroutinefunction(receiver):
                    raise RuntimeError("demo 未覆盖异步生命周期接收器")
                results.append((receiver, receiver(sender, **kwargs)))
            except Exception as e:  # 隔离是目的：记录而不是传播
                self.errors.append((getattr(receiver, "__name__", receiver), e))
        return results

# 管理器初始化总线时、任何生命周期订阅之前：
bus.__dict__["receiver_connected"] = SafeLifecycleSignal(doc="safe connected")
bus.__dict__["receiver_disconnected"] = SafeLifecycleSignal(doc="safe disconnected")
bus.receiver_connected.connect(manager._idempotent_wiring, weak=False)
```

实测中一个始终抛 `ValueError` 的第三方生命周期钩子被隔离，`connect` 正常返回、目标与既有订阅各投递一次，错误收进 `errors`（S5 输出）。若管理器无法替换总线信号（例如总线由框架预先创建且已有裸订阅者），退而求其次：**管理器自己注册的回调全部内部 `try/except` 并记录**，并通过回调契约要求插件生命周期观察者不抛异常（见 6.4）。

**环节 4 — 状态优先的对账、精确补偿与验证。**
catch 到异常后不解释异常类型，而是用与 `connect` 相同的键规则查询真实 pair：

```python
from blinker.base import ANY_ID, make_id

def pair_present(bus, receiver, sender=blinker.ANY) -> bool:
    rid = make_id(receiver)
    sid = ANY_ID if sender is blinker.ANY else make_id(sender)
    return (
        rid in bus.receivers
        and rid in bus._by_sender.get(sid, set())
        and sid in bus._by_receiver.get(rid, set())
    )
```

然后分情况：

- **pair 已存在** → 注册已提交，异常来自通知链（或补偿通知链）。推荐策略是**接受该注册**（环节 3 隔离后通知错误已被收集，注册本身有效）；若管理器的策略要求失败尝试不留痕迹，则做精确逆操作：
  - 用**与失败 `connect` 完全相同的 `sender` 参数**调用 `bus.disconnect(observer, sender)`（显式 sender 时这是精确删除，见 2.4）；
  - 把 `disconnect` 包在 `try/except` 里——它内部的 `receiver_disconnected` 通知可能抛异常，但 `_disconnect` 已经先执行；
  - **删除后必须再次 `pair_present` 验证**；若仍存在（极端路径），用 `bus._disconnect(rid, sid)` 兜底并复验；
  - 只有"验证为不存在"才能在台账里标记 `cleanup_verified=True`。
- **pair 不存在** → 注册未提交（如不可弱引用的 `TypeError`），无需补偿；按异常分类决定是否重试。
- **不要对未确认存在的 pair 调公共 `disconnect`**：它会无条件发送 `receiver_disconnected`，制造虚假断连事件（2.3 探针实测）。
- **`sender=ANY` 且同一 callable 还挂在其他显式 sender 上时**，公共 `disconnect(observer)` 是宽口径（S2b）。若只想精确撤销本次 ANY 接入而保留兄弟 sender 订阅，使用窄口径原语（等价于 `_disconnect` 的显式分支，但 `sid` 取 `ANY_ID`）：

  ```python
  def remove_any_pair_exact(bus, receiver):
      rid = make_id(receiver)
      bus._by_sender[ANY_ID].discard(rid)
      bus._by_receiver[rid].discard(ANY_ID)
      if not bus._by_receiver.get(rid):
          bus._by_receiver.pop(rid, None)
          bus.receivers.pop(rid, None)   # 已无任何 sender 成员时才摘 receivers
  ```

  更简单的使用约定是：**一个受管观察者实例只用于一种 sender 粒度的接入**，从模式上避免共享 callable 的多 sender + ANY 补偿冲突。

**环节 5 — 有界、分类、同参重试 + 结构化结果 + 幂等副作用。**
参考编排器（S5 原型的整理版，完整可运行版本见 `.task-scratch/scenarios.py` 的 `PluginManager`）：

```python
class PluginManager:
    def __init__(self, bus):
        self.bus = bus
        self.ledger = {}
        self.audit = []
        self.wiring_done = set()          # 生命周期副作用幂等键

        bus.__dict__["receiver_connected"] = SafeLifecycleSignal()
        bus.__dict__["receiver_disconnected"] = SafeLifecycleSignal()
        bus.receiver_connected.connect(self._idempotent_wiring, weak=False)

    def _idempotent_wiring(self, signal, **kw):
        r, s = kw["receiver"], kw["sender"]
        key = (make_id(r), ANY_ID if s is blinker.ANY else make_id(s))
        if key in self.wiring_done:
            self.audit.append(f"wiring deduped: {r!r}")
            return
        self.wiring_done.add(key)
        self.audit.append(f"wiring APPLIED: {r!r}")
        # 这里放真正的派生接线/台账登记；必须可凭 key 去重或可补偿

    def connect_observer(self, key, observer, sender=blinker.ANY,
                         weak=True, max_attempts=3):
        self.ledger[key] = {"observer": observer, "sender": sender, "weak": weak}
        last = None
        for attempt in range(1, max_attempts + 1):
            try:
                self.bus.connect(observer, sender=sender, weak=weak)
            except Exception as e:                 # 分类而不是一律拒绝
                last = e
                self.audit.append(f"attempt {attempt}: {type(e).__name__}")
                if pair_present(self.bus, observer, sender):
                    self._verified_compensate(observer, sender)  # 环节 4
                if isinstance(e, TypeError) and "weak reference" in str(e):
                    break                            # 永久错误，不重试
                # 退避后用同一 observer/同一参数重试
                continue
            if pair_present(self.bus, observer, sender):
                self.ledger[key]["status"] = "connected"
                return {"ok": True, "attempts": attempt,
                        "notification_errors": list(
                            self.bus.receiver_connected.errors)}
            last = RuntimeError("connect returned but pair absent")
        return {"ok": False, "error": repr(last),
                "registered": pair_present(self.bus, observer, sender)}
```

要点：重试次数有界、带退避；永久错误（不可弱引用、参数非法）立即终止；每次重试的 `observer/sender/weak` 与首次完全一致；最终结果用对账字段表达，而不是抛一个让上层再猜的异常。多线程场景下在 `connect_observer` 外层加一把管理器锁，把"对账—补偿—重试"序列串行化。

### 6.2 方案下的两条典型时序

- **顺利路径（含坏生命周期钩子）**：准入校验通过 → `bus.connect` 写表 → 隔离 fan-out：管理器接线回调执行（幂等键登记）、坏钩子异常被 `SafeLifecycleSignal.errors` 收集、其余钩子照常 → `connect` 正常返回 → 对账 `pair_present=True` → 返回 `ok`。插件业务事件后续投递恰好一次；坏钩子的问题作为可观测错误上报，不触发无谓重试。
- **真失败路径（注册阶段异常或未隔离总线）**：`connect` 抛 → 对账判定 pair 是否存在 → 存在则精确补偿并复验、不存在则直接分类 → 可重试故障退避后用**同一对象**重试 → 终态一律以对账为准 → 返回结构化结果；耗尽次数后把插件标记为失败并告警，台账与 Blinker 表保持一致。

### 6.3 方案能够承担的保证

1. **订阅表单对原子边界**：每次编排结束时，目标 `(receiver, sender)` pair 经直接映射验证为"恰好存在"或"确认不存在"；补偿是否完成以复验为准，不以异常/调用返回为准。
2. **重试的投递幂等**：稳定 callable 身份 + 同参数重试，Blinker 投递层对同一 rid 每次 `send` 至多一次（S1/S5 实测）；配合幂等接线键，生命周期业务效果也只生效一次（S5 二次驱动出现 `wiring deduped`，投递列表无重复）。
3. **既有订阅条目不被牵连**：补偿只操作目标 `(rid, sid)`（显式 sender 精确；ANY 用 6.1 的窄口径原语或共享约定规避宽口径误伤），其他 receiver 的映射条目不动；隔离 fan-out 保证一个坏生命周期观察者不再中断其余生命周期观察者的本次通知。
4. **失败可观测、可分类**：通知错误被收集（`SafeLifecycleSignal.errors`），结果包含 `attempts/registered/cleanup_verified/notification_errors`，管理器台账与实际表一致。
5. **并发安全（在管理器加锁的前提下）**：接入编排序列串行化，规避 Blinker 无锁复合操作的竞态。

### 6.4 必须由调用方配合的限制（方案不能独自保证的部分）

1. **跨回调副作用没有事务**。O1/O2 中对其他信号的订阅变更、插件注册表写入、外部资源/消息，Blinker 与编排器都无法回滚。生命周期回调必须满足幂等（以 `(rid, sid, event)` 或接入 token 为键）或自带补偿；更稳妥的架构是让插件回调只**上报意图**，由管理器在 `connect` 对账成功后统一提交派生订阅。
2. **无法约束不受控的第三方裸回调**。如果总线的原始 `receiver_connected` 已被插件以普通 `Signal` 订阅、且管理器不能替换该信号实例，那么"一个坏回调中断整个 fan-out"仍会发生；此时只能靠回调契约（不得抛异常、不得做不可补偿操作）或管理器接管总线创建/提供受控生命周期事件。插件管理器不应把原始 `sig.receiver_connected` 直接暴露给不可信插件。
3. **"异常 ≠ 回滚完成"是永久语义**。任何上层若仍坚持"catch 即回滚、无限盲目重试"，本方案的保证不成立；对账步骤不可省略。
4. **身份约定需要调用方遵守**：重试必须复用同一 callable；绑定方法要保持所属实例存活；不得在重试路径上新建包装器。受管观察者建议 `weak=False` 或由 ledger 强引用。
5. **ANY 宽口径语义**是 Blinker `disconnect`/补偿的既有行为；同一 callable 多 sender 接入时，要么用精确 pair 删除原语，要么按"一个观察者一种 sender 粒度"约定使用。
6. **线程模型**：Blinker 自身不加锁，跨线程接入需要管理器锁或调用方自行保证单线程接入。
7. **业务 `send` 的异常语义不在本方案范围内**：`Signal.send` 对业务接收者仍是"首个异常中断后续投递并传播"（`base.py:242-251`）。若插件管理器还要求"某个业务观察者抛异常不影响其他观察者收事件"，需要对业务信号同样使用隔离式 send 包装，或坚持 Blinker 文档的假设——正确实现的 receiver 不应抛异常（`base.py:223-225`）。
8. **弱引用存活**：`weak=True` 的观察者可能在 GC 后被惰性清理（`receivers_for` 中 `base.py:356-358`）或 weakref callback 异步清理；"接入调用成功"不保证长期存活，长生命周期插件需强引用。

### 6.5 可选的库级加固建议（供向上游提案参考，非本方案依赖）

即便采用调用方方案，Blinker 当前 `connect` 的失败语义仍有可改进空间：

1. 将 C5 的 `except TypeError` 扩大为 `except Exception`（或至少覆盖通知链上的所有异常），补偿时直接调用内部 `self._disconnect(receiver_id, sender_id)` 做**精确**回滚（复用 `connect` 已算出的 `receiver_id/sender_id`），避免公共 `disconnect` 的宽口径 ANY 删除和二次通知；
2. 回滚后以 best-effort、隔离方式发送 `receiver_disconnected`（其异常记录而非再次穿透），并保证原异常始终被重抛；
3. 或为生命周期信号提供逐接收者隔离的 fan-out 选项（即 6.1 的 `SafeLifecycleSignal` 模式内置化）；
4. 在 `connect` docstring 中明确声明：注册写入先于 `receiver_connected` 通知，`connect` 不是原子操作，生命周期回调失败可能留下已注册 receiver，调用方需自行对账。

需要强调：**库级回滚最多覆盖 Blinker 自己的订阅表；回调已经产生的外部副作用与其他订阅变更，任何库都无法替调用方事务化。**

---

## 7. 直接回答题目

1. **这套做法能否同时保证失败原子性？** 不能。Blinker 在发 `receiver_connected` 之前就已完成全部注册写入；只有 `TypeError` 会触发一次走公共 `disconnect` 的补偿，而非 `TypeError` 的观察者异常（插件场景的常态）不触发任何清理，注册实际生效（S1）；补偿还会再发通知、可能被 disconnected 回调异常掩盖（S2c），ANY 口径补偿还会误伤同一 callable 的其他 sender 订阅（S2b）。异常返回不能作为回滚完成的证据。
2. **能否保证重复接入的业务效果？** 仅在"重试复用同一 callable 与同一 sender、且生命周期副作用幂等"时，Blinker 的 map/set 结构保证不重复投递（S1 同对象两次 connect 后每 send 每观察者一条）。朴素的 catch+重试若重建包装器，会产生新 id 的孤儿注册并导致重复业务投递（S3）；即使身份稳定，每次 connect 重发的 connected 通知也会让非幂等的回调副作用重复执行（S1 两轮台账）。
3. **能否保证既有订阅存活？** 库的精确清理只删失败 receiver 的 id，不同 receiver 的订阅条目在 map 层存活（S4 中 keeper 被删是回调自身副作用而非库清理）。但端到端意义上仍有四类破坏：fan-out 中断使后续生命周期观察者漏通知（S0）；回调对其他订阅的变更永久提交（S4）；ANY 补偿宽口径删除同一 callable 的兄弟 sender 订阅（S2b）；补偿通知异常改变调用方所见异常（S2c）。
4. **推荐恢复方案**：保持 `sig.connect(...)` 调用方式不变，在插件管理器外层采用"接入前准入 → 稳定身份台账 → 隔离生命周期 fan-out → 状态优先对账与精确补偿验证 → 有界分类同参重试 → 副作用幂等"的编排（第 6 节，原型已实测通过，S5）。该方案能在 Blinker 订阅表层保证目标 pair 的确定终态、重试不重复投递、其他订阅条目不被精确清理牵连；但跨回调副作用的原子性、第三方裸生命周期回调的隔离、调用方身份/幂等契约、线程串行化与业务 send 的异常隔离，属于必须由调用方配合或另行加固的限制。

---

## 附录 A：复现实验

- 脚本：`.task-scratch/scenarios.py`（S0–S5 全部场景，含 `OrderedSet`/`OrderedSignal` 顺序演示与 `SafeLifecycleSignal`/`PluginManager` 恢复方案原型）
- 运行：

  ```bash
  cd /srv/fb2/morning2011/0177-blinker-5-5a69f36c
  PYTHONPATH=src python3 .task-scratch/scenarios.py
  ```

- 完整输出：`.task-scratch/run-output.txt`（本次运行退出码 0，所有断言性观察均与代码阅读一致）
- 代码引用索引：
  - `src/blinker/base.py:91-139` — `Signal.connect`（登记、`receiver_connected` 通知、`except TypeError` 补偿）
  - `src/blinker/base.py:41-71` — `receiver_connected` / `receiver_disconnected` 缓存信号及其语义文档
  - `src/blinker/base.py:204-253` — `Signal.send` 无隔离 fan-out 与异常传播
  - `src/blinker/base.py:326-362` — `receivers_for` 的 id 快照、弱引用解析与惰性清理
  - `src/blinker/base.py:364-397` — `disconnect`（先删后通知、无条件发 disconnected）与 `_disconnect`（ANY 宽口径 / 显式 sender 精确）
  - `src/blinker/base.py:399-428` — 弱 receiver/sender GC cleanup
  - `src/blinker/base.py:430-450` — `_cleanup_bookkeeping` 与非线程安全声明
  - `src/blinker/_utilities.py:42-64` — `make_id` 身份规则与 `make_ref` 弱引用构造
