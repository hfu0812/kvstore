# Lab 3（Python 版）：Raft

这是 MIT 6.5840 Lab 3 的 Python 移植版。框架、模拟网络、测试都写好了，
**你只需要写一个文件：[`raft/raft.py`](raft/raft.py)**。

Lab 2 解决的是"**网络不可靠**"，这个 lab 解决"**机器不可靠**"：
让一组服务器在部分机器宕机、网络分区的情况下，仍然对"日志里第 i 条是什么"达成一致。

> 📄 必读：[Raft 论文（扩展版）](https://raft.github.io/raft.pdf)，尤其是 **Figure 2**。
> 它不是"参考"，而是**规格说明**：Figure 2 里每一句话都对应你代码里的一个 if。
> 动画演示（强烈推荐先看一遍）：<https://thesecretlivesofdata.com/raft/>

---

## 目录结构与运行

| 文件 | 说明 |
|---|---|
| `raft/raft.py` | **你要写的** |
| `labrpc.py` | 模拟网络：可断开、丢包、延迟、乱序 |
| `persister.py` | 模拟磁盘：重启后唯一还在的东西 |
| `rafttest/config.py` | 测试框架：制造分区 / 宕机 / 重启，检查一致性（值得一读） |
| `rafttest/test_raft.py` | 测试用例 |
| `run_tests.py` | 测试入口，**在任何目录都能运行** |

```bash
python3 /Users/haofu/code/raft-lab-py/run_tests.py 3A                # 跑 3A
python3 /Users/haofu/code/raft-lab-py/run_tests.py ReElection        # 只跑名字含 ReElection 的测试
python3 /Users/haofu/code/raft-lab-py/run_tests.py 3B -n 10          # 连续跑 10 次
```

⚠️ **分布式系统的 bug 大多是偶发的。** 一次通过不代表正确，每个部分完成后用 `-n 10` 多跑几次。

参考用时（单次）：3A ≈ 15s，3B ≈ 35s，3C ≈ 80s，3D ≈ 95s。

---

## 0. 先建立整体图景

### 0.1 复制状态机

```
        客户端
          │ start(cmd)
          ▼
   ┌─────────────┐   AppendEntries    ┌─────────────┐
   │  Leader     │ ─────────────────▶ │  Follower   │
   │ log: 1 2 3  │ ─────────┐         │ log: 1 2 3  │
   └─────────────┘          │         └─────────────┘
          │                 ▼                │
          │           ┌─────────────┐        │
          │           │  Follower   │        │
          │           │ log: 1 2 3  │        │
          │           └─────────────┘        │
          ▼                 ▼                ▼
       apply_ch          apply_ch         apply_ch     ← 每台服务器都按同样的顺序执行同样的命令
```

只要**所有服务器的日志相同**，它们按顺序执行就会得到相同的状态。
Raft 的全部工作就是：**保证已提交（committed）的日志在所有服务器上一致，并且永远不会丢。**

### 0.2 三种角色与任期（term）

```
              超时，开始选举              获得多数票
  Follower ─────────────────▶ Candidate ─────────────▶ Leader
     ▲                            │                      │
     │      发现更高的任期          │                      │
     └────────────────────────────┴──────────────────────┘
```

- **任期（term）** 是一个单调递增的整数，像"朝代编号"。每个任期最多一个 leader。
- **任何时候**收到的 RPC（请求或回复）里带有更大的 term，都要立刻：更新 `current_term`，变回 Follower。
  这是 Figure 2 "Rules for Servers" 里最重要的一条，漏掉它会导致各种诡异 bug。

### 0.3 "提交（commit）"是什么意思

一条日志被复制到**多数派**服务器上之后，leader 就可以认为它"已提交"，
之后 leader 会通过 `leader_commit` 告诉 follower，大家各自把它 apply（放进 `apply_ch`）。

为什么是多数派？因为任何两个多数派**必有交集**，所以下一任 leader（也要获得多数票）
一定能"看到"这条日志。这就是 Raft 安全性的根本。

---

## 3A：选主（Leader Election）

**目标**：选出一个 leader；leader 宕机或断开后，选出新的 leader。

```bash
python3 /Users/haofu/code/raft-lab-py/run_tests.py 3A
```

**你要做的**
1. 补全 `RequestVoteArgs` / `RequestVoteReply`（字段见 Figure 2）。
2. 定义状态：`current_term`、`voted_for`、`log`、当前角色、上次收到 leader 消息的时间……
3. `ticker()`：如果选举超时内没收到 leader / 候选人的消息，就发起选举。
4. 发起选举：任期 +1、投自己一票、**并行地**向所有人发 RequestVote、拿到多数票后成为 leader。
5. `request_vote()`：按 Figure 2 决定是否投票。
6. Leader 定期发**心跳**（不带日志的 AppendEntries），让 follower 不要发起选举。
   所以 3A 你就需要一个最简单的 `append_entries` 处理函数。
7. `get_state()`。

**时间参数建议**
- 心跳间隔：100ms（测试要求每秒不超过 10 次）
- 选举超时：**随机** 300 ~ 600ms

<details>
<summary>提示：投票规则（Figure 2 RequestVote RPC）</summary>

1. 如果 `args.term < current_term`，拒绝。
2. 如果 `args.term > current_term`，先更新任期并变成 follower（`voted_for = None/-1`）。
3. 如果 `voted_for` 为空或就是这个候选人，**并且**候选人的日志"至少和我一样新"，就投票。
   - 3A 时日志都是空的，可以先不管第二个条件，3B 再补上。
4. **投票之后要重置自己的选举计时器。**

</details>

<details>
<summary>提示：为什么超时要随机？</summary>

如果所有 follower 超时时间一样，它们会同时变成 candidate、各投自己一票、谁都拿不到多数，
然后同时再超时……永远选不出来（split vote）。随机化让某一个人"先醒来"。

</details>

**常见 bug**
- 持有 `self.mu` 时调用 `call()`。RPC 可能阻塞 1.5 秒，而对方处理这个 RPC 时也需要它自己的锁……
  两台服务器互相等待就死锁了。**发 RPC 前一定释放锁。**
- 串行地给每个 peer 发 RPC：一个断开的 peer 就会让整轮选举卡 1.5 秒。每个 RPC 开一个线程。
- 收到投票回复时没有检查"我现在还是这个任期的 candidate 吗？"——回复可能来自很久以前。

**思考题**
1. `test_ReElection3A` 里，旧 leader 重连后为什么不会造成"两个 leader"？
2. 只有 2 台服务器连通（5 台中）时，为什么选不出 leader？它们的 term 会怎么变化？

---

## 3B：日志复制（Log Replication）

**目标**：`start(cmd)` 追加日志，leader 复制给 follower，提交后所有服务器按顺序 apply。

```bash
python3 /Users/haofu/code/raft-lab-py/run_tests.py 3B
```

**你要做的**
1. 日志条目至少包含 `(term, command)`。**index 从 1 开始**——在 `log[0]` 放一个占位条目会让代码简单很多。
2. `start()`：不是 leader 就返回 `(-1, term, False)`；否则追加到自己的日志并返回。
3. Leader 为每个 follower 维护 `next_index` / `match_index`，发送 AppendEntries（带上从 `next_index` 开始的日志）。
4. `append_entries()`：一致性检查 + 追加 / 覆盖日志 + 更新 `commit_index`。
5. Leader 根据 `match_index` 推进 `commit_index`。
6. 一个 applier 线程：`last_applied < commit_index` 时，把日志依次包装成
   `ApplyMsg(command_valid=True, command=..., command_index=...)` 放进 `apply_ch`。
7. 补全 RequestVote 的"日志至少一样新"检查。

<details>
<summary>提示：AppendEntries 的一致性检查</summary>

leader 发送 `prev_log_index` 和 `prev_log_term`：“我要追加的这些日志，前一条应该是 (prev_log_index, prev_log_term)”。

- follower 在 `prev_log_index` 处没有日志，或者那条日志的 term 不同 → 拒绝。
- leader 收到拒绝 → 把这个 follower 的 `next_index` 往回退，重试。
- 一旦匹配成功：从 `prev_log_index + 1` 开始，如果已有的日志和新日志**冲突**（同 index 不同 term），
  删除它及之后的所有日志，再追加新的。**注意：没有冲突时不要截断！**
  （一个延迟到达的旧 AppendEntries 不应该删掉后来追加的日志。）

</details>

<details>
<summary>提示：commit 规则 —— 只能直接提交"当前任期"的日志（Figure 8）</summary>

leader 找最大的 N，满足：`N > commit_index`，多数派的 `match_index >= N`，**并且 `log[N].term == current_term`**。

最后这个条件非常关键，论文 Figure 8 详细解释了为什么：旧任期的日志即使已经复制到多数派，
也可能被后来的 leader 覆盖。只有当前任期的日志提交了，它之前的日志才"顺带"安全地提交。

`test_Figure83C` 专门测这个。

</details>

<details>
<summary>提示：快速回退（test_Backup3B 需要）</summary>

每次只把 `next_index` 减 1，在日志差异很大时太慢。让 follower 拒绝时多返回一些信息：

- `conflict_term`：follower 在 `prev_log_index` 处那条日志的 term（如果日志太短则为 -1）
- `conflict_index`：follower 日志里 `conflict_term` 的**第一条**的 index（日志太短则为日志长度）

leader 收到后：
- 如果 `conflict_term == -1`：`next_index = conflict_index`
- 否则在自己日志里找 `conflict_term` 的最后一条：找到了，`next_index = 它 + 1`；找不到，`next_index = conflict_index`

</details>

**常见 bug**
- 收到 AppendEntries 回复后，没检查 `current_term` 是否还等于发送时的 term、自己是否还是 leader。
- 用回复时的 `next_index` 计算 `match_index`。应该用**发送时的** `prev_log_index + len(entries)`
  （这期间 `next_index` 可能已经被别的线程改了）。
- 在持锁时往 `apply_ch` 放消息——这里 `queue.Queue` 不会阻塞所以不会死锁，但在 Go 版和真实系统里会，
  养成先收集消息、释放锁、再发送的习惯。
- `test_Count3B` 失败：心跳太频繁，或者每次失败重试都开了一大堆新线程。

**思考题**
3. 为什么 follower 收到 leader 的 `leader_commit` 后，要取 `min(leader_commit, 最后一条新日志的 index)`？
4. `test_Rejoin3B` 里旧 leader 那三条未提交的日志（102、103、104）最后去哪了？

---

## 3C：持久化（Persistence）

**目标**：服务器宕机重启后，能从 `persister` 恢复，继续正确工作。

```bash
python3 /Users/haofu/code/raft-lab-py/run_tests.py 3C
```

**你要做的**
1. `persist()`：用 `pickle.dumps` 序列化 Figure 2 中标为"Persistent state"的三个字段，`persister.save(data, None)`。
2. `read_persist()`：反序列化恢复。
3. **每次**这些字段改变后，在回复 RPC 或发出 RPC 之前调用 `persist()`。

只要 1、2 写对、3 不漏，3C 的大部分工作就完成了。
3C 难的地方在于它的测试（Figure 8、不可靠网络、频繁宕机）会把 3A/3B 里所有潜伏的 bug 都逼出来。

<details>
<summary>提示：为什么是这三个字段？</summary>

- `current_term`：重启后如果任期变小，可能在同一任期投两次票、或者接受过时的 leader。
- `voted_for`：重启后如果忘了投过谁，可能在同一任期投给两个人 → 两个 leader。
- `log`：如果多数派里有人重启后忘了日志，"已提交的日志不会丢"就不成立了。

`commit_index`、`last_applied`、`next_index` 等都可以重启后重新算出来。

</details>

**思考题**
5. 如果 `voted_for` 在投票**之后**、**回复之前**没有持久化，然后服务器宕机，会发生什么？

---

## 3D：日志压缩（Snapshot）

**目标**：日志不能无限增长。上层服务定期做快照，Raft 丢弃快照之前的日志。

```bash
python3 /Users/haofu/code/raft-lab-py/run_tests.py 3D
```

测试框架每 apply 10 条，就会调用 `rf.snapshot(index, data)`，意思是"index 及之前的日志我都存进快照了，你可以删掉了"。

**你要做的**
1. 记录 `last_included_index` / `last_included_term`（快照包含的最后一条日志）。
2. **所有的日志下标都要转换**：真实 index `i` 对应 `self.log[i - last_included_index]`。
   强烈建议写几个辅助函数（`last_index()`、`term_at(i)`……），然后把 3B 代码里所有直接访问 `self.log[...]` 的地方都改成用它们。
3. `snapshot()`：裁剪日志，持久化时把快照一起保存：`persister.save(state, snapshot)`。
4. 当 leader 需要发给 follower 的日志已经被裁掉了（`next_index <= last_included_index`），
   改为发 **InstallSnapshot** RPC。
5. `install_snapshot()`：follower 收到快照后，裁剪 / 丢弃日志，并通过 `apply_ch` 发送
   `ApplyMsg(snapshot_valid=True, snapshot=..., snapshot_term=..., snapshot_index=...)`。
6. 重启时：从 persister 读出快照，`commit_index` 和 `last_applied` 至少从 `last_included_index` 开始。

**常见 bug**
- `snapshot()` 在测试框架的 applier 线程里被调用。如果你的 applier 线程**持锁往 `apply_ch` 放消息**，
  Go 版会死锁；Python 版不会，但仍是坏习惯。
- InstallSnapshot 带来的快照比自己已经 apply 的还旧 → 应该忽略它。
- 快照的 ApplyMsg 必须和普通日志的 ApplyMsg 保持顺序：快照之后，下一条 apply 的 index 必须是 `snapshot_index + 1`。
- `test_SnapshotInit3D`：重启后 `last_applied` 从 0 开始，会把快照里的日志再 apply 一遍（而那些日志已经被删了）。

---

## 并发编程守则（全程适用）

1. **一把大锁 `self.mu`** 保护所有共享状态，足够了。不要试图用细粒度锁优化。
2. **不要持锁做可能阻塞的事**：发 RPC、`time.sleep`。
3. **发 RPC 时的参数要在持锁时构造好**，释放锁后再发。
4. **收到回复后重新加锁，并检查世界是否已经变了**：我还是 leader 吗？任期还是发送时的任期吗？
5. 后台线程都要检查 `self.killed()` 并退出，否则旧实例的线程会一直运行并干扰测试。

## 调试技巧

- 加一个带开关的日志函数，打印 `时间 [服务器编号] 任期 角色: 发生了什么`，失败时看日志重放时间线。
- 先单独跑失败的那个测试：`run_tests.py Figure8Unreliable -n 5`。
- 怀疑死锁？测试卡住时按 Ctrl+C，看 traceback 停在哪个 `with self.mu`。

---

## 和 Go 原版的区别

| | Go 原版 | 本 Python 版 |
|---|---|---|
| 并发 | goroutine + channel | `threading.Thread` + `queue.Queue` |
| 创建 | `Make(peers, me, persister, applyCh)` | `Raft(peers, me, persister, apply_ch)` |
| RPC | `rf.peers[i].Call("Raft.RequestVote", &args, &reply)` | `ok, reply = self.peers[i].call("request_vote", args)` |
| 编码 | labgob | pickle |
| 快照保存 | `persister.Save(state, snapshot)`，snapshot 传 nil 会清空 | `persister.save(state, None)` 表示**保留**原快照 |
| 测试 | 原版 28 个测试 | 移植了 27 个（省略 `TestRPCBytes3B`），Figure 8 / 快照等测试的迭代次数减少 |

## 学完之后

- Lab 4：在 Raft 之上构建**容错的 KV 服务**——你会再次遇到 Lab 2 的 `ErrMaybe` 问题，
  这一次需要用"客户端 ID + 请求序号"去重，做到 exactly-once。
- 对照 etcd 的 [raft 库](https://github.com/etcd-io/raft) 看工业级实现怎么组织代码。
