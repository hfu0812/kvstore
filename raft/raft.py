"""
Raft 实现。  >>> 你需要修改这个文件 <<<

对照阅读：Raft 论文（扩展版）的 Figure 2 —— 它几乎就是你要写的全部代码的规格说明。
    https://raft.github.io/raft.pdf

测试框架（tests/config.py）使用的接口：

    rf = Raft(peers, me, persister, apply_ch)   # 创建一台 Raft 服务器
    rf.start(command) -> (index, term, is_leader)
                                                # 请求把 command 追加到日志；立即返回，不等提交
    rf.get_state() -> (term, is_leader)
    rf.snapshot(index, snapshot_bytes)          # (3D) 上层服务做了快照，Raft 可以丢弃 index 及之前的日志
    rf.kill()

    每当一条日志被提交，Raft 要往 apply_ch 里放一个 ApplyMsg（按 index 顺序，不能跳）。

发 RPC：
    ok, reply = self.peers[i].call("request_vote", args)
    ok, reply = self.peers[i].call("append_entries", args)
  ok == False 表示没收到回复。call() 可能会阻塞很久（最长 1.5 秒），
  所以 **不要持有 self.mu 去发 RPC**，并且每个 RPC 最好在单独的线程里发。

RPC 处理函数（request_vote / append_entries / install_snapshot）
就是本类的普通方法：接收 args，返回 reply。它们会被其他服务器的线程并发调用。
"""

import pickle
import random
import threading
import time
from dataclasses import dataclass, field

from persister import Persister

FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"
HEARTBEAT_INTERVAL = 0.1                # 秒；测试要求每秒不超过 10 次


@dataclass
class ApplyMsg:
    """Raft 交给上层服务（这里是测试框架）的消息。"""
    command_valid: bool = False
    command: object = None
    command_index: int = 0

    # 3D：快照
    snapshot_valid: bool = False
    snapshot: bytes = b""
    snapshot_term: int = 0
    snapshot_index: int = 0


# ---------------------------------------------------------------------------
# RPC 参数和回复。字段名请参照论文 Figure 2 自己补全。
# ---------------------------------------------------------------------------

@dataclass
class RequestVoteArgs:
    term: int = 0
    candidate_id: int = 0
    last_log_index: int = 0
    last_log_term: int = 0


@dataclass
class RequestVoteReply:
    term: int = 0
    vote_granted: bool = False


@dataclass
class AppendEntriesArgs:
    term: int = 0
    leader_id: int = 0
    prev_log_index: int = 0
    prev_log_term: int = 0
    entries: list = field(default_factory=list)   # 空列表 = 心跳
    leader_commit: int = 0


@dataclass
class AppendEntriesReply:
    term: int = 0
    success: bool = False


# TODO(3D):    定义 InstallSnapshotArgs / InstallSnapshotReply


class Raft:
    def __init__(self, peers: list, me: int, persister: Persister, apply_ch):
        self.mu = threading.Lock()
        self.peers = peers              # 所有服务器的 RPC 端点（包括自己）
        self.me = me                    # 自己在 peers 里的下标
        self.persister = persister      # 保存持久化状态的地方
        self.apply_ch = apply_ch        # queue.Queue：往里 put(ApplyMsg)
        self.dead = False

        # 持久化状态（3C 会存盘）
        self.current_term = 0
        self.voted_for = None           # 本任期投给了谁；None = 还没投
        self.log = [(0, None)]          # (term, command)；log[0] 是占位，让 index 从 1 开始

        # 易失状态
        self.commit_index = 0
        self.last_applied = 0

        # leader 状态（当选时初始化，3B 用）
        self.next_index = []
        self.match_index = []

        # 角色与选举计时器
        self.role = FOLLOWER
        self._reset_election_timer()

        # 从持久化状态恢复（3C）
        self.read_persist(persister.read_raft_state())

        # 启动后台线程：选举计时器
        threading.Thread(target=self.ticker, daemon=True).start()
        # TODO(3B): 你可能还需要一个专门往 apply_ch 发消息的线程
        threading.Thread(target=self._applier,daemon=True).start()
        
    # ------------------------------------------------------------------
    # 辅助方法（约定：调用者必须已经持有 self.mu）
    # ------------------------------------------------------------------

    def _reset_election_timer(self) -> None:
        """重新计时，并重新随机一个 300~600ms 的超时。"""
        self.last_heard = time.monotonic()
        self.election_timeout = 0.3 + random.random() * 0.3

    def _become_follower(self, term: int) -> None:
        """看到更高的任期时调用：更新任期，变回 follower。"""
        # TODO(3A 第 1 天 ①)
        if term > self.current_term:
            self.current_term = term
            self.role = FOLLOWER
            self.voted_for = None
            self.persist()

    # ------------------------------------------------------------------
    # 状态查询
    # ------------------------------------------------------------------

    def get_state(self) -> tuple[int, bool]:
        """返回 (current_term, 自己是否认为是 leader)。"""
        with self.mu:
            return self.current_term, self.role == LEADER

    # ------------------------------------------------------------------
    # 持久化（3C）
    # ------------------------------------------------------------------

    def persist(self) -> None:
        """
        把需要持久化的状态写到 persister。Figure 2 告诉你哪些状态是持久化的。
        每次这些状态改变后（在回复 RPC / 发出 RPC 之前）都要调用。

        示例：
            data = pickle.dumps((self.current_term, self.voted_for, self.log))
            self.persister.save(data, None)      # 3D 时第二个参数传快照
        """
        # TODO(3C)
        data = pickle.dumps((self.current_term, self.voted_for, self.log))
        self.persister.save(data, None)

    def read_persist(self, data: bytes) -> None:
        """从之前保存的数据恢复状态。"""
        if not data:
            return
        # TODO(3C)
        self.current_term, self.voted_for, self.log = pickle.loads(data)

    # ------------------------------------------------------------------
    # 快照（3D）
    # ------------------------------------------------------------------

    def snapshot(self, index: int, snapshot: bytes) -> None:
        """
        上层服务说："我已经把 index 及之前的所有日志都做成快照了。"
        Raft 应该丢弃 index 及之前的日志，并把快照和状态一起持久化。
        """
        # TODO(3D)
        pass

    # ------------------------------------------------------------------
    # RequestVote RPC
    # ------------------------------------------------------------------

    def request_vote(self, args: RequestVoteArgs) -> RequestVoteReply:
        """RequestVote RPC 处理函数（别的服务器调用这个）。"""
        with self.mu:
            # TODO(3A 第 1 天 ②)：投票规则。日志新旧检查留到 3B
            if args.term < self.current_term:
                return RequestVoteReply(self.current_term, False)
            
            if args.term > self.current_term:
                self._become_follower(args.term)

            mine = (self.log[-1][0], len(self.log) - 1)
            yours = (args.last_log_term, args.last_log_index)

            log_ok = yours >= mine
            
            if log_ok and (self.voted_for is None or self.voted_for == args.candidate_id):
                self.voted_for = args.candidate_id
                self.persist()
                self._reset_election_timer()
                return RequestVoteReply(self.current_term, True)
            
            return RequestVoteReply(self.current_term, False)
            
    def send_request_vote(self, server: int, args: RequestVoteArgs):
        """
        给 server 发 RequestVote。返回 (ok, reply)。
        ok == False：没有收到回复（对方宕机、网络断开、消息丢失……）。
        """
        return self.peers[server].call("request_vote", args)

    def send_hearbeat(self, server: int, args: AppendEntriesArgs):
        return self.peers[server].call("append_entries", args)

    # ------------------------------------------------------------------
    # AppendEntries RPC
    # ------------------------------------------------------------------

    def append_entries(self, args: AppendEntriesArgs) -> AppendEntriesReply:
        """AppendEntries RPC 处理函数。3A 只需要处理心跳。"""
        with self.mu:
            if args.term < self.current_term:
                return AppendEntriesReply(self.current_term, False)
            self._become_follower(args.term)
            self.role = FOLLOWER
            self._reset_election_timer()
            prev = args.prev_log_index
            if prev >= len(self.log):
                return AppendEntriesReply(self.current_term, False)
            if self.log[prev][0] != args.prev_log_term:
                return AppendEntriesReply(self.current_term, False)
            for k in range(len(args.entries)):
                n = prev + 1 + k
                if n >= len(self.log) or self.log[n][0] != args.entries[k][0]:
                    self.log = self.log[:n] + args.entries[k:]
                    self.persist()
                    break
            last = prev + len(args.entries)
            self.commit_index = max(self.commit_index, min(last, args.leader_commit))
            return AppendEntriesReply(self.current_term, True)

    # TODO(3A 第 2 天): 发起选举 + 发送心跳
    # TODO(3D):    install_snapshot 处理函数 + 发送逻辑

    def _start_election(self):
        self.current_term += 1
        self.role = CANDIDATE
        self.voted_for = self.me
        self.persist()
        self._reset_election_timer()

        args = RequestVoteArgs(term =self.current_term, candidate_id = self.me, last_log_index=len(self.log) - 1, last_log_term=self.log[-1][0])
        self.votes = 1
        for i in range(len(self.peers)):
            if i != self.me:
                threading.Thread(target=self._ask_vote, args=(i, args), daemon=True).start()

    def _ask_vote(self, i, args):
        ok, reply = self.send_request_vote(i, args)
        if not ok:
            return

        with self.mu:
            if reply.term > self.current_term:
                self._become_follower(reply.term)
                return

            if self.role != CANDIDATE or self.current_term !=  args.term:
                return

            if reply.vote_granted:
                self.votes += 1
                if self.votes > len(self.peers) / 2:
                    self.role = LEADER
                    self.next_index = [len(self.log)] * len(self.peers)
                    self.match_index = [0] * len(self.peers)
                    threading.Thread(target=self._heartbeat_loop, args=(self.current_term,), daemon=True).start()

    def _send_heartbeat(self, i, term):
        with self.mu:
            if self.role != LEADER or self.current_term != term:
                return
            prev = self.next_index[i] - 1
            args = AppendEntriesArgs(term=term, leader_id=self.me, prev_log_index=prev, prev_log_term=self.log[prev][0], entries=self.log[prev+1:], leader_commit=self.commit_index)
        ok, reply = self.send_hearbeat(i, args)
        if not ok:
            return
        with self.mu:
            self._become_follower(reply.term)
            if self.role != LEADER or self.current_term != term:
                return
            if reply.success:
                self.match_index[i] = prev + len(args.entries)
                self.next_index[i] = self.match_index[i] + 1
                self._advance_commit()
            else:
                self.next_index[i] = max(1, prev // 2)

    def _advance_commit(self):
        for n in range(len(self.log) - 1, self.commit_index, -1):
            if self.log[n][0] != self.current_term:
                break
            count = 1
            for m in self.match_index:
                if m >= n:
                    count += 1
            if count > len(self.peers) / 2:
                self.commit_index = n
                break
            
    def _heartbeat_loop(self, term):
        while not self.killed():
            with self.mu:
                if self.role != LEADER or self.current_term != term:
                    return

            for i in range((len(self.peers))):
                if i != self.me:
                    threading.Thread(target=self._send_heartbeat, args=(i, term), daemon=True).start()
            time.sleep(HEARTBEAT_INTERVAL)
    # ------------------------------------------------------------------
    # 客户端接口
    # ------------------------------------------------------------------

    def start(self, command) -> tuple[int, int, bool]:
        """
        上层服务请求把 command 追加到日志。
        如果自己不是 leader，返回 (-1, term, False)。
        否则把 command 追加到自己的日志，立即返回 (index, term, True)。
        **不要等它被提交**。
        index 从 1 开始。
        """
        with self.mu:
            if self.role != LEADER:
                return -1, self.current_term, False
            self.log.append((self.current_term, command))
            self.persist()
            index = len(self.log) - 1 
            return index, self.current_term, True
        

    # ------------------------------------------------------------------
    # 生命周期
    # ------------------------------------------------------------------

    def kill(self) -> None:
        """测试框架在"宕机"一台服务器时调用。你的后台线程应该检查 killed() 并退出。"""
        self.dead = True
        # 可选：在这里加清理代码（比如唤醒等待中的线程）

    def killed(self) -> bool:
        return self.dead

    def ticker(self) -> None:
        """选举计时器：如果一段时间没收到 leader 的消息，就发起选举。"""
        while not self.killed():
            # TODO(3A): 检查是否应该发起选举
            with self.mu:
                waited = time.monotonic() - self.last_heard
                if self.role != LEADER and waited >= self.election_timeout:
                    self._start_election()
            # 随机睡 50 ~ 350 毫秒
            time.sleep(0.05 + random.random() * 0.3)

    def _applier(self):
        while not self.killed():
            with self.mu:
                while self.last_applied < self.commit_index:
                    self.last_applied += 1
                    n = self.last_applied
                    self.apply_ch.put(ApplyMsg(command_valid=True, command = self.log[n][1], command_index=n))
            time.sleep(0.01)
                    
