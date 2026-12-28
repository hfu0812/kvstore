"""
persister.py —— 模拟"磁盘"。（框架代码，不需要修改）

Raft 把需要持久化的状态（3C）和快照（3D）存在这里。
测试框架在"重启"一台服务器时，会把同一个 Persister（的拷贝）交给新的 Raft 实例，
所以存进去的东西重启后还在；没存进去的（内存里的字段）全部丢失。

用法：
    data = pickle.dumps(...)
    self.persister.save(data, snapshot_bytes_or_None)
    state = self.persister.read_raft_state()     # bytes，可能是 b""
"""

import threading


class Persister:
    def __init__(self):
        self._mu = threading.Lock()
        self._raft_state = b""
        self._snapshot = b""

    def copy(self) -> "Persister":
        with self._mu:
            p = Persister()
            p._raft_state = self._raft_state
            p._snapshot = self._snapshot
            return p

    def save(self, raft_state: bytes, snapshot: bytes | None) -> None:
        """原子地同时保存 Raft 状态和快照。snapshot 传 None 表示保留原来的快照。"""
        with self._mu:
            self._raft_state = bytes(raft_state)
            if snapshot is not None:
                self._snapshot = bytes(snapshot)

    def read_raft_state(self) -> bytes:
        with self._mu:
            return self._raft_state

    def raft_state_size(self) -> int:
        with self._mu:
            return len(self._raft_state)

    def read_snapshot(self) -> bytes:
        with self._mu:
            return self._snapshot

    def snapshot_size(self) -> int:
        with self._mu:
            return len(self._snapshot)
