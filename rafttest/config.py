"""
测试框架：搭建 n 台 Raft 服务器、制造分区 / 宕机 / 重启，并检查正确性。
（对应 Go 版 raft/config.go，不需要修改，但值得一读。）

几个关键概念：
  - connect(i) / disconnect(i)：把服务器 i 接入 / 隔离出网络（它自己还在运行）
  - crash1(i)：服务器 i 宕机（Raft 被 kill，内存状态全部丢失，只保留 Persister）
  - start1(i)：用 Persister 里保存的状态重新启动服务器 i
  - one(cmd, n)：提交一个命令，并等待至少 n 台服务器 apply 它
  - 每台服务器有一个 applier 线程，读取 apply_ch，检查：
        * 同一个 index 上所有服务器 apply 的命令必须相同
        * 每台服务器必须按顺序 apply（不能跳）
"""

import pickle
import queue
import random
import string
import threading
import time

from labrpc import Network
from persister import Persister
from raft.raft import ApplyMsg, Raft

RAFT_ELECTION_TIMEOUT = 1.0     # 秒。测试假设：选主应在这个量级的时间内完成
SNAPSHOT_INTERVAL = 10          # 3D：每 apply 这么多条，测试就让 Raft 做一次快照
MAX_LOG_SIZE = 2000             # 3D：做了快照后，持久化的 Raft 状态不应超过这么多字节


class RaftTestFailure(AssertionError):
    pass


def _randstring(n: int) -> str:
    return "".join(random.choice(string.ascii_letters) for _ in range(n))


class Config:
    def __init__(self, n: int, unreliable: bool, snapshot: bool):
        self.mu = threading.Lock()
        self.n = n
        self.net = Network()
        self.net.set_reliable(not unreliable)
        self.net.set_long_delays(True)
        self.snapshot = snapshot
        self.rafts: list[Raft | None] = [None] * n
        self.apply_err: list[str] = [""] * n
        self.connected = [False] * n
        self.saved: list[Persister | None] = [None] * n
        self.endnames: list[list[str] | None] = [None] * n
        self.logs: list[dict[int, object]] = [{} for _ in range(n)]
        self.last_applied = [0] * n
        self.max_index = 0
        self.max_index0 = 0
        self.finished = False
        self.t0 = time.time()
        self.rpcs0 = 0
        self.cmds0 = 0

        for i in range(n):
            self.start1(i)
        for i in range(n):
            self.connect(i)

    # ------------------------------------------------------------------
    # 失败处理
    # ------------------------------------------------------------------

    def fatal(self, msg: str):
        raise RaftTestFailure(msg)

    # ------------------------------------------------------------------
    # applier：读取 apply_ch，检查一致性
    # ------------------------------------------------------------------

    def _check_logs(self, i: int, m: ApplyMsg) -> tuple[str, bool]:
        """调用者持有 self.mu。"""
        err = ""
        v = m.command
        for j in range(len(self.logs)):
            if m.command_index in self.logs[j] and self.logs[j][m.command_index] != v:
                old = self.logs[j][m.command_index]
                err = (f"commit index={m.command_index} server={i} {v!r} != "
                       f"server={j} {old!r}")
        prevok = (m.command_index - 1) in self.logs[i]
        self.logs[i][m.command_index] = v
        if m.command_index > self.max_index:
            self.max_index = m.command_index
        return err, prevok

    def _applier(self, i: int, rf: Raft, apply_ch: queue.Queue):
        while not self.finished:
            try:
                m = apply_ch.get(timeout=0.1)
            except queue.Empty:
                continue
            with self.mu:
                if self.rafts[i] is not rf:
                    return   # 这个 Raft 实例已经被 crash 掉了
            if not isinstance(m, ApplyMsg):
                self.apply_err[i] = f"server {i} sent non-ApplyMsg {m!r} on apply_ch"
                continue
            if not m.command_valid:
                continue
            with self.mu:
                err, prevok = self._check_logs(i, m)
            if m.command_index > 1 and not prevok:
                err = f"server {i} apply out of order {m.command_index}"
            if err:
                print(f"apply error: {err}")
                self.apply_err[i] = err

    def _ingest_snap(self, i: int, snapshot: bytes, index: int) -> str:
        """调用者持有 self.mu。"""
        if not snapshot:
            return "nil snapshot"
        try:
            last_included_index, xlog = pickle.loads(snapshot)
        except Exception:  # noqa: BLE001
            return "snapshot decode error"
        if index != -1 and index != last_included_index:
            return f"server {i} snapshot doesn't match m.snapshot_index"
        self.logs[i] = {j: xlog[j] for j in range(len(xlog))}
        self.last_applied[i] = last_included_index
        return ""

    def _applier_snap(self, i: int, rf: Raft, apply_ch: queue.Queue):
        while not self.finished:
            try:
                m = apply_ch.get(timeout=0.1)
            except queue.Empty:
                continue
            with self.mu:
                if self.rafts[i] is not rf:
                    return
            if not isinstance(m, ApplyMsg):
                self.apply_err[i] = f"server {i} sent non-ApplyMsg {m!r} on apply_ch"
                continue
            err = ""
            if m.snapshot_valid:
                with self.mu:
                    err = self._ingest_snap(i, m.snapshot, m.snapshot_index)
            elif m.command_valid:
                if m.command_index != self.last_applied[i] + 1:
                    err = (f"server {i} apply out of order, expected index "
                           f"{self.last_applied[i] + 1}, got {m.command_index}")
                if not err:
                    with self.mu:
                        err, _ = self._check_logs(i, m)
                    self.last_applied[i] = m.command_index
                if not err and (m.command_index + 1) % SNAPSHOT_INTERVAL == 0:
                    with self.mu:
                        xlog = [self.logs[i].get(j) for j in range(m.command_index + 1)]
                    data = pickle.dumps((m.command_index, xlog))
                    rf.snapshot(m.command_index, data)
            if err:
                print(f"apply error: {err}")
                self.apply_err[i] = err

    # ------------------------------------------------------------------
    # 宕机 / 重启 / 网络
    # ------------------------------------------------------------------

    def crash1(self, i: int):
        """服务器 i 宕机：断网、kill，只保留 Persister 里的内容。"""
        self.disconnect(i)
        self.net.delete_server(i)
        with self.mu:
            # 拷贝一份，使旧实例之后的写入不会影响新实例
            if self.saved[i] is not None:
                self.saved[i] = self.saved[i].copy()
            rf = self.rafts[i]
            self.rafts[i] = None
        if rf is not None:
            rf.kill()
        with self.mu:
            if self.saved[i] is not None:
                raftlog = self.saved[i].read_raft_state()
                snap = self.saved[i].read_snapshot()
                self.saved[i] = Persister()
                self.saved[i].save(raftlog, snap)

    def start1(self, i: int):
        """（重新）启动服务器 i。如果之前运行过，会先 crash 它。"""
        self.crash1(i)

        # 一组全新的端点名，旧实例的端点就再也发不出 RPC 了
        self.endnames[i] = [_randstring(20) for _ in range(self.n)]
        ends = []
        for j in range(self.n):
            end = self.net.make_end(self.endnames[i][j])
            self.net.connect(self.endnames[i][j], j)
            ends.append(end)

        with self.mu:
            self.last_applied[i] = 0
            if self.saved[i] is not None:
                self.saved[i] = self.saved[i].copy()
                snap = self.saved[i].read_snapshot()
                if snap:
                    err = self._ingest_snap(i, snap, -1)
                    if err:
                        self.fatal(err)
            else:
                self.saved[i] = Persister()
            persister = self.saved[i]

        apply_ch: queue.Queue = queue.Queue()
        rf = Raft(ends, i, persister, apply_ch)

        with self.mu:
            self.rafts[i] = rf

        target = self._applier_snap if self.snapshot else self._applier
        threading.Thread(target=target, args=(i, rf, apply_ch), daemon=True).start()

        self.net.add_server(i, rf)

    def connect(self, i: int):
        self.connected[i] = True
        for j in range(self.n):
            if self.connected[j]:
                self.net.enable(self.endnames[i][j], True)       # 出方向
        for j in range(self.n):
            if self.connected[j] and self.endnames[j] is not None:
                self.net.enable(self.endnames[j][i], True)       # 入方向

    def disconnect(self, i: int):
        self.connected[i] = False
        if self.endnames[i] is not None:
            for j in range(self.n):
                self.net.enable(self.endnames[i][j], False)
        for j in range(self.n):
            if self.endnames[j] is not None:
                self.net.enable(self.endnames[j][i], False)

    def set_unreliable(self, unrel: bool):
        self.net.set_reliable(not unrel)

    def set_long_reordering(self, yes: bool):
        self.net.set_long_reordering(yes)

    def rpc_total(self) -> int:
        return self.net.rpc_count()

    def log_size(self) -> int:
        return max((p.raft_state_size() for p in self.saved if p is not None), default=0)

    # ------------------------------------------------------------------
    # 检查函数
    # ------------------------------------------------------------------

    def check_one_leader(self) -> int:
        """检查连通的服务器里恰好有一个 leader（每个任期最多一个），返回它的编号。"""
        for _ in range(10):
            time.sleep(0.45 + random.random() * 0.1)
            leaders: dict[int, list[int]] = {}
            for i in range(self.n):
                if self.connected[i]:
                    term, is_leader = self.rafts[i].get_state()
                    if is_leader:
                        leaders.setdefault(term, []).append(i)
            last_term_with_leader = -1
            for term, ls in leaders.items():
                if len(ls) > 1:
                    self.fatal(f"term {term} has {len(ls)} (>1) leaders")
                last_term_with_leader = max(last_term_with_leader, term)
            if leaders:
                return leaders[last_term_with_leader][0]
        self.fatal("expected one leader, got none")

    def check_terms(self) -> int:
        """检查所有连通的服务器任期一致，返回该任期。"""
        term = -1
        for i in range(self.n):
            if self.connected[i]:
                xterm, _ = self.rafts[i].get_state()
                if term == -1:
                    term = xterm
                elif term != xterm:
                    self.fatal("servers disagree on term")
        return term

    def check_no_leader(self):
        for i in range(self.n):
            if self.connected[i]:
                _, is_leader = self.rafts[i].get_state()
                if is_leader:
                    self.fatal(f"expected no leader among connected servers, but {i} claims to be leader")

    def n_committed(self, index: int) -> tuple[int, object]:
        """有多少台服务器认为 index 处的日志已提交（已 apply）。"""
        count = 0
        cmd = None
        for i in range(self.n):
            if self.apply_err[i]:
                self.fatal(self.apply_err[i])
            with self.mu:
                ok = index in self.logs[i]
                cmd1 = self.logs[i].get(index)
            if ok:
                if count > 0 and cmd != cmd1:
                    self.fatal(f"committed values do not match: index {index}, {cmd!r}, {cmd1!r}")
                count += 1
                cmd = cmd1
        return count, cmd

    def wait(self, index: int, n: int, start_term: int):
        """等待至少 n 台服务器提交 index；如果任期变了（> start_term）返回 -1。"""
        to = 0.01
        for _ in range(30):
            nd, _ = self.n_committed(index)
            if nd >= n:
                break
            time.sleep(to)
            if to < 1.0:
                to *= 2
            if start_term > -1:
                for rf in self.rafts:
                    if rf is not None:
                        t, _ = rf.get_state()
                        if t > start_term:
                            return -1
        nd, cmd = self.n_committed(index)
        if nd < n:
            self.fatal(f"only {nd} decided for index {index}; wanted {n}")
        return cmd

    def one(self, cmd, expected_servers: int, retry: bool) -> int:
        """
        完整地提交一个命令：找到 leader -> start(cmd) -> 等待 expected_servers 台服务器提交。
        返回该命令的 index。10 秒内做不到就失败。
        """
        t0 = time.time()
        starts = 0
        while time.time() - t0 < 10:
            index = -1
            for _ in range(self.n):
                starts = (starts + 1) % self.n
                rf = None
                with self.mu:
                    if self.connected[starts]:
                        rf = self.rafts[starts]
                if rf is not None:
                    index1, _, ok = rf.start(cmd)
                    if ok:
                        index = index1
                        break
            if index != -1:
                t1 = time.time()
                while time.time() - t1 < 2:
                    nd, cmd1 = self.n_committed(index)
                    if nd > 0 and nd >= expected_servers:
                        if cmd1 == cmd:
                            return index
                    time.sleep(0.02)
                if not retry:
                    self.fatal(f"one({cmd!r}) failed to reach agreement")
            else:
                time.sleep(0.05)
        self.fatal(f"one({cmd!r}) failed to reach agreement")

    # ------------------------------------------------------------------

    def begin(self, description: str):
        print(f"\n{description} ...", flush=True)
        self.t0 = time.time()
        self.rpcs0 = self.rpc_total()
        self.cmds0 = 0
        self.max_index0 = self.max_index

    def end(self):
        for i in range(self.n):
            if self.apply_err[i]:
                self.fatal(self.apply_err[i])
        t = time.time() - self.t0
        nrpc = self.rpc_total() - self.rpcs0
        ncmds = self.max_index - self.max_index0
        print(f"  ... Passed --  time {t:4.1f}s  #peers {self.n}  #RPCs {nrpc:5d}  #Ops {ncmds:4d}",
              flush=True)

    def cleanup(self):
        self.finished = True
        self.net.cleanup()
        for i in range(self.n):
            rf = self.rafts[i]
            if rf is not None:
                rf.kill()
