# Lab 2（Python 版）：Key/Value Server

这是 MIT 6.5840 Lab 2 的 Python 移植版，用来学习。
框架、模拟网络和测试都已经写好了，**你只需要实现 3 个文件里的 `TODO`**：

| 文件 | 你要做什么 |
|---|---|
| `kvsrv1/server.py` | 服务器端 `get` / `put` 处理函数 |
| `kvsrv1/client.py` | 客户端 `Clerk.get` / `Clerk.put`（含重试） |
| `lock/lock.py` | 用 KV 实现分布式锁 `acquire` / `release` |

其余文件是框架，建议**读一遍但不要改**：

```
labrpc.py          模拟网络（可靠 / 丢包 / 延迟）—— 必读，理解 call() 的返回值
kvsrv1/rpc.py      请求、回复、错误码定义
kvtest.py          测试脚手架 + rand_value()
tests/             测试用例
```

环境：Python 3.10+，不需要装任何依赖。下面的 `python3 -m unittest ...` 命令要在**项目根目录**下运行。

如果你不在项目目录里（或者你的环境 site-packages 里有同名的 `tests` 包），用这个在任何目录下都能跑的入口：

```bash
python3 /Users/haofu/code/kvsrv-lab-py/run_tests.py kvsrv Reliable   # 任务 1
python3 /Users/haofu/code/kvsrv-lab-py/run_tests.py lock Reliable    # 任务 2
python3 /Users/haofu/code/kvsrv-lab-py/run_tests.py kvsrv            # 任务 3
python3 /Users/haofu/code/kvsrv-lab-py/run_tests.py lock             # 任务 4
```

---

## 0. 先理解三个核心概念

### 0.1 带版本号的条件写（Conditional Put）

服务器存的是 `key -> (value, version)`。`version` = 这个 key 被成功写入的次数。

```
Put(key, value, version)   只有当 version == 服务器当前版本 时才写入，并且版本 +1
```

这就是一个 **compare-and-swap (CAS)**。你可以把它想成：
"我上次读到的是第 3 版，如果现在还是第 3 版，就把它改成我的值；否则告诉我失败了。"

为什么要有版本号？它一次解决了两个问题：
1. **并发冲突**：两个客户端都读到版本 3，都想写——只有一个能成功，另一个收到 `ErrVersion`。
2. **重复请求**：同一个 Put 被重发两次，第二次版本号已经过期，不会被执行第二遍（at-most-once）。

### 0.2 线性一致性（Linearizability）

直觉：**整个系统表现得就像只有一台机器、一次只处理一个请求**。

- 如果操作 A 在操作 B *开始之前* 已经 *完成*，那 B 必须能看到 A 的效果。
- 如果 A、B 在时间上重叠（并发），那它们以*某种*顺序执行即可，但结果必须和某个串行顺序一致。

```
时间 ──────────────────────────────────────▶
客户端 X:  [── Put(k,"a",0) ──]
客户端 Y:                         [── Get(k) ──]    必须读到 "a"（X 已完成）
客户端 Z:            [──── Get(k) ────]            读到 "a" 或 ErrNoKey 都行（和 X 重叠）
```

对**单台服务器**来说，只要每个请求在锁里原子地执行，线性一致性几乎是自动得到的。
（后面的 Raft lab 才是真正的挑战。）

### 0.3 不可靠网络与 at-most-once

打开 `labrpc.py` 看 `ClientEnd.call()`。不可靠模式下有两种丢包：

```
情况 A：请求丢了         Clerk ──X        Server      （服务器没执行）
情况 B：回复丢了         Clerk ──────▶   Server 执行了！
                         Clerk    X──── Server
```

两种情况下 `call()` 都返回 `(False, None)`。**客户端分不清是哪一种。** 这是整个 lab 最重要的一句话。

---

## 任务 1：可靠网络下的 KV Server（easy）

实现 `kvsrv1/server.py` 和 `kvsrv1/client.py`（暂时不用管重试）。

```bash
python3 -m unittest -v tests.test_kvsrv -k Reliable
```

服务器规格已经写在 `server.py` 顶部的注释里，用一张表总结：

| 情况 | Put 返回 | 效果 |
|---|---|---|
| key 存在，版本匹配 | `OK` | 写入，版本 +1 |
| key 存在，版本不匹配 | `ErrVersion` | 无 |
| key 不存在，version == 0 | `OK` | 创建，版本 = 1 |
| key 不存在，version > 0 | `ErrNoKey` | 无 |

<details>
<summary>提示（卡住了再展开）</summary>

- 用一个 `dict` 存 `key -> (value, version)` 就够了。
- `get` 和 `put` 会被多个线程并发调用，整个"读-判断-写"必须在 `with self.mu:` 里完成，否则两个 Put 可能同时在同一个版本上成功。
- Clerk 这一步只需要：构造 `GetArgs`/`PutArgs` → `self.clnt.call("get"/"put", args)` → 把 reply 里的字段返回。

</details>

**思考题**
1. 如果 `put` 里先在锁外读版本号、再进锁写入，会出什么问题？`test_PutConcurrentReliable` 是怎么发现它的？
2. 为什么 Get 不需要版本号参数？

---

## 任务 2：用 KV 实现锁（moderate）

实现 `lock/lock.py`。锁的状态必须**存在 KV 服务器里**，只能用 `self.ck.get/put` 访问。

```bash
python3 -m unittest -v tests.test_lock -k Reliable
```

这一题代码很少，但需要你自己设计。先回答下面几个问题，答完基本就写出来了：

1. 锁存在 KV 里的哪个 key 下？value 存什么能表示"空闲"和"被谁持有"？
2. 两个客户端同时看到锁是空闲的，同时去抢——怎么保证只有一个成功？（提示：0.1 节）
3. 锁第一次被使用时 key 还不存在，怎么处理？
4. `release` 时怎么把锁改回"空闲"？需要什么版本号？
5. 抢不到时应该怎么办？（别忘了 `time.sleep`）

<details>
<summary>提示</summary>

- 每个 `Lock` 实例在 `__init__` 里用 `kvtest.rand_value(8)` 生成一个唯一 ID。
- value 为空字符串（或 key 不存在）表示空闲；value 为某个 ID 表示被它持有。
- 抢锁 = 读到空闲状态和版本号 `ver` 之后，`put(name, my_id, ver)`。CAS 保证只有一个人成功。

</details>

---

## 任务 3：不可靠网络下的 KV Clerk（moderate）

修改 `kvsrv1/client.py`：没收到回复就**一直重试**（每次重试前 `time.sleep(0.1)`）。服务器**不需要任何改动**。

```bash
python3 -m unittest -v tests.test_kvsrv
```

Get 重试很简单——读操作重复执行没有副作用。

Put 才是难点。请把下面这张表填完整（这是本任务的全部精髓）：

| 发送情况 | 收到的回复 | Put 到底执行了没？ | Clerk 应该返回 |
|---|---|---|---|
| 第一次发送就收到回复 | `OK` | 执行了 | `OK` |
| 第一次发送就收到回复 | `ErrVersion` | ？ | ？ |
| 重发后才收到回复 | `OK` | ？ | ？ |
| 重发后才收到回复 | `ErrVersion` | ？ | ？ |

<details>
<summary>关键推理（自己想过再看）</summary>

"重发后收到 ErrVersion" 有两种可能的历史：

- (a) 第一次的请求**执行成功了**，只是回复丢了。重发的那次因为版本号已经 +1 了，所以被拒绝。
- (b) 第一次的请求丢了，而在这期间**别的客户端**改了这个 key，所以两次都被拒绝。

Clerk 无法区分 (a) 和 (b)，所以只能如实告诉应用："可能执行了" —— 返回 `ErrMaybe`。

而"第一次发送就收到 ErrVersion"说明服务器明确拒绝了唯一的那次请求，肯定没执行，返回 `ErrVersion`。

</details>

**思考题**
3. 为什么重发后收到 `OK` 是安全的，不会导致"执行两次"？
4. 如果想让 Put 变成 exactly-once（永远不返回 `ErrMaybe`），服务器需要额外记录什么？（这就是后面 lab 里"客户端 ID + 序列号去重表"的由来）

---

## 任务 4：不可靠网络下的锁（easy）

现在你的 `ck.put` 可能返回 `ErrMaybe` 了。修改 `lock/lock.py` 来正确处理它。

```bash
python3 -m unittest -v tests.test_lock
```

问自己：
- `acquire` 里抢锁的 put 返回 `ErrMaybe`，我到底拿没拿到锁？怎么**确认**？（提示：你有唯一 ID）
- `release` 里的 put 返回 `ErrMaybe`，锁到底释放了没？如果没有，怎么办？如果已经释放、并且别人马上又拿到了锁，你的重试会不会误伤别人？

---

## 全部测试

```bash
python3 -m unittest -v tests.test_kvsrv tests.test_lock
```

全部通过大约需要 25 秒。每个测试结束会打印 `... Passed -- time X #RPCs N`。

---

## 和 Go 原版的区别

| | Go 原版 | 本 Python 版 |
|---|---|---|
| 网络 | `labrpc`，真的走 gob 序列化 | `labrpc.py`，用 `deepcopy` 模拟序列化 |
| RPC 调用 | `ck.clnt.Call(server, "KVServer.Get", &args, &reply)` 填充 reply | `ok, reply = self.clnt.call("get", args)` 返回 reply |
| 线性一致性检查 | porcupine 做完整检查 | 简化检查：同一版本不能有两个 Put 成功、每次 Get 的值必须和版本对应 |
| 内存测试 | `TestMemPutManyClientsReliable` | 省略（服务器本来就不该存每个客户端的状态） |
| 并发 | goroutine | `threading.Thread`（有 GIL，但对正确性问题一样会暴露） |

## 学完之后

这个 lab 的单机服务器是后面 Raft / 分布式 KV lab 的雏形。值得记住的几个点：

- **条件写（CAS）+ 版本号** 是构建锁、选主、乐观并发控制的基本工具（etcd、ZooKeeper 都这么做）。
- 网络里"没收到回复" ≠ "没执行"。任何非幂等的重试都必须面对这个问题。
- at-most-once 很便宜（服务器无状态）；exactly-once 需要服务器记住每个客户端做过什么。
