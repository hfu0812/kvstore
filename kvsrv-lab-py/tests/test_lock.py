"""
锁测试。对应 Go 版 kvsrv1/lock/lock_test.go。

运行（在项目根目录）：
    python3 -m unittest -v tests.test_lock -k Reliable      # 任务 2
    python3 -m unittest -v tests.test_lock                  # 任务 4（全部）
"""

import threading
import time
import unittest

from kvtest import Harness
from lock.lock import Lock

RUN_SECONDS = 2.0


class MutexChecker:
    """测试用的"裁判"：检查临界区里同一时刻最多只有一个持锁者。"""

    def __init__(self):
        self.mu = threading.Lock()
        self.holder = None
        self.violations = []

    def enter(self, me):
        with self.mu:
            if self.holder is not None:
                self.violations.append(f"client {me} acquired lock while client {self.holder} holds it")
            self.holder = me

    def leave(self, me):
        with self.mu:
            if self.holder == me:
                self.holder = None


def _run_clients(tc: unittest.TestCase, ts: Harness, nclients: int) -> None:
    checker = MutexChecker()
    stop = threading.Event()
    counts = [0] * nclients
    exc = []

    def client(me: int):
        try:
            ck = ts.make_clerk()
            lk = Lock(ck, "l")
            while not stop.is_set():
                lk.acquire()
                checker.enter(me)
                time.sleep(0.01)          # 在临界区里待一会儿
                checker.leave(me)
                lk.release()
                counts[me] += 1
        except Exception as e:  # noqa: BLE001
            exc.append(repr(e))

    threads = [threading.Thread(target=client, args=(i,), daemon=True) for i in range(nclients)]
    for t in threads:
        t.start()
    time.sleep(RUN_SECONDS)
    stop.set()
    for t in threads:
        t.join(timeout=10)
        tc.assertFalse(t.is_alive(), "a client is stuck (deadlock? lock never released?)")

    if exc:
        tc.fail(f"{len(exc)} client(s) raised: {exc[:3]}")
    if checker.violations:
        tc.fail(f"mutual exclusion violated {len(checker.violations)} times, e.g. {checker.violations[:3]}")
    tc.assertGreater(sum(counts), 0, "no client ever acquired the lock")


class TestLock(unittest.TestCase):

    # ------------------------------------------------------------------
    # 任务 2：可靠网络
    # ------------------------------------------------------------------

    def test_ReliableBasic(self):
        """a single Acquire and Release (reliable network)"""
        ts = Harness(reliable=True)
        lk = Lock(ts.make_clerk(), "test")
        lk.acquire()
        lk.release()
        ts.report("ReliableBasic")

    def test_ReliableNested(self):
        """one client, two locks (reliable network)"""
        ts = Harness(reliable=True)
        ck = ts.make_clerk()
        a = Lock(ck, "a")
        b = Lock(ck, "b")
        a.acquire()
        b.acquire()          # 不同名字的锁互不影响，不应阻塞

        # 另一个客户端尝试拿 "a"：在 a 被释放前它必须阻塞
        other = Lock(ts.make_clerk(), "a")
        got = threading.Event()

        def try_acquire():
            other.acquire()
            got.set()

        t = threading.Thread(target=try_acquire, daemon=True)
        t.start()
        time.sleep(0.3)
        self.assertFalse(got.is_set(), "two clients hold lock 'a' at the same time")

        a.release()
        self.assertTrue(got.wait(timeout=3), "lock 'a' released but other client never got it")
        other.release()
        b.release()
        ts.report("ReliableNested")

    def test_OneClientReliable(self):
        """1 lock clients (reliable network)"""
        ts = Harness(reliable=True)
        _run_clients(self, ts, 1)
        ts.report("OneClientReliable")

    def test_ManyClientsReliable(self):
        """10 lock clients (reliable network)"""
        ts = Harness(reliable=True)
        _run_clients(self, ts, 10)
        ts.report("ManyClientsReliable")

    # ------------------------------------------------------------------
    # 任务 4：不可靠网络
    # ------------------------------------------------------------------

    def test_OneClientUnreliable(self):
        """1 lock clients (unreliable network)"""
        ts = Harness(reliable=False)
        _run_clients(self, ts, 1)
        ts.report("OneClientUnreliable")

    def test_ManyClientsUnreliable(self):
        """10 lock clients (unreliable network)"""
        ts = Harness(reliable=False)
        _run_clients(self, ts, 10)
        ts.report("ManyClientsUnreliable")


if __name__ == "__main__":
    unittest.main()
