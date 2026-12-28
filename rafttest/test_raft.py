"""
Raft 测试。对应 Go 版 raft/raft_test.go（为了 Python 的速度，部分测试的迭代次数减少了）。

运行（推荐，在任何目录下都行）：
    python3 /Users/haofu/code/raft-lab-py/run_tests.py 3A
    python3 /Users/haofu/code/raft-lab-py/run_tests.py 3B
    python3 /Users/haofu/code/raft-lab-py/run_tests.py 3C
    python3 /Users/haofu/code/raft-lab-py/run_tests.py 3D
    python3 /Users/haofu/code/raft-lab-py/run_tests.py InitialElection   # 单个测试
"""

import random
import threading
import time
import unittest

from rafttest.config import (MAX_LOG_SIZE, RAFT_ELECTION_TIMEOUT,
                             SNAPSHOT_INTERVAL, Config)

ET = RAFT_ELECTION_TIMEOUT


def rnd() -> int:
    return random.randint(0, 2**31 - 1)


class RaftTestCase(unittest.TestCase):
    """每个测试一个 Config；测试结束时清理（kill 所有 Raft）。"""

    def make_config(self, n: int, unreliable: bool = False, snapshot: bool = False) -> Config:
        cfg = Config(n, unreliable, snapshot)
        self.addCleanup(cfg.cleanup)
        return cfg


# ===========================================================================
# 3A：选主
# ===========================================================================

class Test3A(RaftTestCase):

    def test_InitialElection3A(self):
        servers = 3
        cfg = self.make_config(servers)
        cfg.begin("Test (3A): initial election")

        # 是否选出了 leader？
        cfg.check_one_leader()

        # 等一会儿，确保所有服务器都知道了新任期
        time.sleep(0.05)
        term1 = cfg.check_terms()
        self.assertGreaterEqual(term1, 1, f"term is {term1}, but should be at least 1")

        # 没有故障时，leader 和任期都不应该变
        time.sleep(2 * ET)
        term2 = cfg.check_terms()
        if term1 != term2:
            print("warning: term changed even though there were no failures")

        # 应该仍然有一个 leader
        cfg.check_one_leader()
        cfg.end()

    def test_ReElection3A(self):
        servers = 3
        cfg = self.make_config(servers)
        cfg.begin("Test (3A): election after network failure")

        leader1 = cfg.check_one_leader()

        # leader 断开后，应该选出新 leader
        cfg.disconnect(leader1)
        cfg.check_one_leader()

        # 旧 leader 回来后，不应该干扰新 leader
        cfg.connect(leader1)
        leader2 = cfg.check_one_leader()

        # 没有多数派时，不应该选出 leader
        cfg.disconnect(leader2)
        cfg.disconnect((leader2 + 1) % servers)
        time.sleep(2 * ET)
        cfg.check_no_leader()

        # 恢复多数派后，应该选出 leader
        cfg.connect((leader2 + 1) % servers)
        cfg.check_one_leader()

        # 最后一个节点回来也不应该阻止 leader 存在
        cfg.connect(leader2)
        cfg.check_one_leader()
        cfg.end()

    def test_ManyElections3A(self):
        servers = 7
        cfg = self.make_config(servers)
        cfg.begin("Test (3A): multiple elections")

        cfg.check_one_leader()

        for _ in range(10):
            # 随机断开 3 台
            i1, i2, i3 = (rnd() % servers for _ in range(3))
            cfg.disconnect(i1)
            cfg.disconnect(i2)
            cfg.disconnect(i3)

            # 要么旧 leader 还在，要么剩下的 4 台选出新 leader
            cfg.check_one_leader()

            cfg.connect(i1)
            cfg.connect(i2)
            cfg.connect(i3)

        cfg.check_one_leader()
        cfg.end()


# ===========================================================================
# 3B：日志复制
# ===========================================================================

class Test3B(RaftTestCase):

    def test_BasicAgree3B(self):
        servers = 3
        cfg = self.make_config(servers)
        cfg.begin("Test (3B): basic agreement")

        for index in range(1, 4):
            nd, _ = cfg.n_committed(index)
            self.assertEqual(nd, 0, "some have committed before start()")
            xindex = cfg.one(index * 100, servers, False)
            self.assertEqual(xindex, index, f"got index {xindex} but expected {index}")
        cfg.end()

    def test_FollowerFailure3B(self):
        servers = 3
        cfg = self.make_config(servers)
        cfg.begin("Test (3B): test progressive failure of followers")

        cfg.one(101, servers, False)

        # 断开一个 follower
        leader1 = cfg.check_one_leader()
        cfg.disconnect((leader1 + 1) % servers)

        # 剩下的 2 台仍能达成一致
        cfg.one(102, servers - 1, False)
        time.sleep(ET)
        cfg.one(103, servers - 1, False)

        # 再断开剩下的那个 follower
        leader2 = cfg.check_one_leader()
        cfg.disconnect((leader2 + 1) % servers)
        cfg.disconnect((leader2 + 2) % servers)

        index, _, ok = cfg.rafts[leader2].start(104)
        self.assertTrue(ok, "leader rejected start()")
        self.assertEqual(index, 4, f"expected index 4, got {index}")

        time.sleep(2 * ET)

        # 没有多数派，不应该提交
        n, _ = cfg.n_committed(index)
        self.assertEqual(n, 0, f"{n} committed but no majority")
        cfg.end()

    def test_LeaderFailure3B(self):
        servers = 3
        cfg = self.make_config(servers)
        cfg.begin("Test (3B): test failure of leaders")

        cfg.one(101, servers, False)

        leader1 = cfg.check_one_leader()
        cfg.disconnect(leader1)

        # 剩下的 follower 选出新 leader
        cfg.one(102, servers - 1, False)
        time.sleep(ET)
        cfg.one(103, servers - 1, False)

        leader2 = cfg.check_one_leader()
        cfg.disconnect(leader2)

        # 所有人都尝试 start；只剩 1 台连通，不应提交
        for i in range(servers):
            cfg.rafts[i].start(104)

        time.sleep(2 * ET)

        n, _ = cfg.n_committed(4)
        self.assertEqual(n, 0, f"{n} committed but no majority")
        cfg.end()

    def test_FailAgree3B(self):
        servers = 3
        cfg = self.make_config(servers)
        cfg.begin("Test (3B): agreement after follower reconnects")

        cfg.one(101, servers, False)

        leader = cfg.check_one_leader()
        cfg.disconnect((leader + 1) % servers)

        cfg.one(102, servers - 1, False)
        cfg.one(103, servers - 1, False)
        time.sleep(ET)
        cfg.one(104, servers - 1, False)
        cfg.one(105, servers - 1, False)

        # follower 重新连上，应该追上日志
        cfg.connect((leader + 1) % servers)

        cfg.one(106, servers, True)
        time.sleep(ET)
        cfg.one(107, servers, True)
        cfg.end()

    def test_FailNoAgree3B(self):
        servers = 5
        cfg = self.make_config(servers)
        cfg.begin("Test (3B): no agreement if too many followers disconnect")

        cfg.one(10, servers, False)

        leader = cfg.check_one_leader()
        cfg.disconnect((leader + 1) % servers)
        cfg.disconnect((leader + 2) % servers)
        cfg.disconnect((leader + 3) % servers)

        index, _, ok = cfg.rafts[leader].start(20)
        self.assertTrue(ok, "leader rejected start()")
        self.assertEqual(index, 2, f"expected index 2, got {index}")

        time.sleep(2 * ET)

        n, _ = cfg.n_committed(index)
        self.assertEqual(n, 0, f"{n} committed but no majority")

        cfg.connect((leader + 1) % servers)
        cfg.connect((leader + 2) % servers)
        cfg.connect((leader + 3) % servers)

        # 断开的多数派可能已经选出了自己的 leader，
        # 也可能忘记了 index 2 的那条日志
        leader2 = cfg.check_one_leader()
        index2, _, ok2 = cfg.rafts[leader2].start(30)
        self.assertTrue(ok2, "leader2 rejected start()")
        self.assertTrue(2 <= index2 <= 3, f"unexpected index {index2}")

        cfg.one(1000, servers, True)
        cfg.end()

    def test_ConcurrentStarts3B(self):
        servers = 3
        cfg = self.make_config(servers)
        cfg.begin("Test (3B): concurrent start()s")

        success = False
        for attempt in range(5):
            if attempt > 0:
                time.sleep(3)   # 给系统一点时间稳定

            leader = cfg.check_one_leader()
            _, term, ok = cfg.rafts[leader].start(1)
            if not ok:
                continue

            iters = 5
            indices = []
            lock = threading.Lock()

            def worker(i):
                idx, term1, ok1 = cfg.rafts[leader].start(100 + i)
                if term1 != term or not ok1:
                    return
                with lock:
                    indices.append(idx)

            threads = [threading.Thread(target=worker, args=(i,)) for i in range(iters)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            if any(cfg.rafts[j].get_state()[0] != term for j in range(servers)):
                continue   # 任期变了，重来

            failed = False
            cmds = []
            for idx in indices:
                cmd = cfg.wait(idx, servers, term)
                if cmd == -1:
                    failed = True   # 任期变了
                    break
                cmds.append(cmd)
            if failed:
                continue

            for i in range(iters):
                x = 100 + i
                self.assertIn(x, cmds, f"cmd {x} missing in {cmds}")
            success = True
            break

        self.assertTrue(success, "term changed too often")
        cfg.end()

    def test_Rejoin3B(self):
        servers = 3
        cfg = self.make_config(servers)
        cfg.begin("Test (3B): rejoin of partitioned leader")

        cfg.one(101, servers, True)

        # leader 被分区
        leader1 = cfg.check_one_leader()
        cfg.disconnect(leader1)

        # 让旧 leader 追加一些（永远不会提交的）日志
        cfg.rafts[leader1].start(102)
        cfg.rafts[leader1].start(103)
        cfg.rafts[leader1].start(104)

        # 新 leader 提交 index 2 的日志
        cfg.one(103, 2, True)

        # 新 leader 被分区
        leader2 = cfg.check_one_leader()
        cfg.disconnect(leader2)

        # 旧 leader 重新连上
        cfg.connect(leader1)

        cfg.one(104, 2, True)

        # 全部连上
        cfg.connect(leader2)

        cfg.one(105, servers, True)
        cfg.end()

    def test_Backup3B(self):
        servers = 5
        cfg = self.make_config(servers)
        cfg.begin("Test (3B): leader backs up quickly over incorrect follower logs")

        cfg.one(rnd(), servers, True)

        # leader 和一个 follower 被分到少数派
        leader1 = cfg.check_one_leader()
        cfg.disconnect((leader1 + 2) % servers)
        cfg.disconnect((leader1 + 3) % servers)
        cfg.disconnect((leader1 + 4) % servers)

        # 提交很多不会被提交的日志
        for _ in range(50):
            cfg.rafts[leader1].start(rnd())

        time.sleep(ET / 2)

        cfg.disconnect((leader1 + 0) % servers)
        cfg.disconnect((leader1 + 1) % servers)

        # 让另外 3 台（多数派）连上
        cfg.connect((leader1 + 2) % servers)
        cfg.connect((leader1 + 3) % servers)
        cfg.connect((leader1 + 4) % servers)

        # 在新的多数派里提交很多日志
        for _ in range(50):
            cfg.one(rnd(), 3, True)

        # 现在又一个分区
        leader2 = cfg.check_one_leader()
        other = (leader1 + 2) % servers
        if leader2 == other:
            other = (leader2 + 1) % servers
        cfg.disconnect(other)

        # 更多不会被提交的日志
        for _ in range(50):
            cfg.rafts[leader2].start(rnd())

        time.sleep(ET / 2)

        # 让最初的 leader 和它的 follower 回来
        for i in range(servers):
            cfg.disconnect(i)
        cfg.connect((leader1 + 0) % servers)
        cfg.connect((leader1 + 1) % servers)
        cfg.connect(other)

        # 在新组里提交很多日志
        for _ in range(50):
            cfg.one(rnd(), 3, True)

        # 全部连上
        for i in range(servers):
            cfg.connect(i)
        cfg.one(rnd(), servers, True)
        cfg.end()

    def test_Count3B(self):
        servers = 3
        cfg = self.make_config(servers)
        cfg.begin("Test (3B): RPC counts aren't too high")

        leader = cfg.check_one_leader()
        total1 = cfg.rpc_total()
        self.assertTrue(1 <= total1 <= 30,
                        f"too many or few RPCs ({total1}) to elect initial leader")

        success = False
        total2 = 0
        for attempt in range(5):
            if attempt > 0:
                time.sleep(3)
            leader = cfg.check_one_leader()
            total1 = cfg.rpc_total()

            iters = 10
            starti, term, ok = cfg.rafts[leader].start(1)
            if not ok:
                continue   # leader 换了，重来
            cmds = []
            loop_ok = True
            for i in range(1, iters + 2):
                x = rnd()
                cmds.append(x)
                index1, term1, ok = cfg.rafts[leader].start(x)
                if term1 != term or not ok:
                    loop_ok = False   # 任期变了
                    break
                self.assertEqual(index1, starti + i, "start() failed")
            if not loop_ok:
                continue

            for i in range(1, iters + 1):
                cmd = cfg.wait(starti + i, servers, term)
                if cmd == -1:
                    loop_ok = False
                    break
                self.assertEqual(cmd, cmds[i - 1],
                                 f"wrong value {cmd} committed for index {starti + i}")
            if not loop_ok:
                continue

            if any(cfg.rafts[j].get_state()[0] != term for j in range(servers)):
                continue

            total2 = cfg.rpc_total()
            self.assertLessEqual(total2 - total1, (iters + 1 + 3) * 3,
                                 f"too many RPCs ({total2 - total1}) for {iters} entries")
            success = True
            break

        self.assertTrue(success, "term changed too often")

        time.sleep(ET)
        total3 = cfg.rpc_total()
        self.assertLessEqual(total3 - total2, 3 * 20,
                             f"too many RPCs ({total3 - total2}) for 1 second of idleness")
        cfg.end()


# ===========================================================================
# 3C：持久化
# ===========================================================================

class Test3C(RaftTestCase):

    def test_Persist13C(self):
        servers = 3
        cfg = self.make_config(servers)
        cfg.begin("Test (3C): basic persistence")

        cfg.one(11, servers, True)

        # 全部宕机并重启
        for i in range(servers):
            cfg.start1(i)
        for i in range(servers):
            cfg.disconnect(i)
            cfg.connect(i)

        cfg.one(12, servers, True)

        leader1 = cfg.check_one_leader()
        cfg.disconnect(leader1)
        cfg.start1(leader1)
        cfg.connect(leader1)

        cfg.one(13, servers, True)

        leader2 = cfg.check_one_leader()
        cfg.disconnect(leader2)
        cfg.one(14, servers - 1, True)
        cfg.start1(leader2)
        cfg.connect(leader2)

        cfg.wait(4, servers, -1)   # 等 leader2 追上

        i3 = (cfg.check_one_leader() + 1) % servers
        cfg.disconnect(i3)
        cfg.one(15, servers - 1, True)
        cfg.start1(i3)
        cfg.connect(i3)

        cfg.one(16, servers, True)
        cfg.end()

    def test_Persist23C(self):
        servers = 5
        cfg = self.make_config(servers)
        cfg.begin("Test (3C): more persistence")

        index = 1
        for _ in range(5):
            cfg.one(10 + index, servers, True)
            index += 1

            leader1 = cfg.check_one_leader()

            cfg.disconnect((leader1 + 1) % servers)
            cfg.disconnect((leader1 + 2) % servers)

            cfg.one(10 + index, servers - 2, True)
            index += 1

            cfg.disconnect((leader1 + 0) % servers)
            cfg.disconnect((leader1 + 3) % servers)
            cfg.disconnect((leader1 + 4) % servers)

            cfg.start1((leader1 + 1) % servers)
            cfg.start1((leader1 + 2) % servers)
            cfg.connect((leader1 + 1) % servers)
            cfg.connect((leader1 + 2) % servers)

            time.sleep(ET)

            cfg.start1((leader1 + 3) % servers)
            cfg.connect((leader1 + 3) % servers)

            cfg.one(10 + index, servers - 2, True)
            index += 1

            cfg.connect((leader1 + 4) % servers)
            cfg.connect((leader1 + 0) % servers)

        cfg.one(1000, servers, True)
        cfg.end()

    def test_Persist33C(self):
        servers = 3
        cfg = self.make_config(servers)
        cfg.begin("Test (3C): partitioned leader and one follower crash, leader restarts")

        cfg.one(101, 3, True)

        leader = cfg.check_one_leader()
        cfg.disconnect((leader + 2) % servers)

        cfg.one(102, 2, True)

        cfg.crash1((leader + 0) % servers)
        cfg.crash1((leader + 1) % servers)
        cfg.connect((leader + 2) % servers)
        cfg.start1((leader + 0) % servers)
        cfg.connect((leader + 0) % servers)

        cfg.one(103, 2, True)

        cfg.start1((leader + 1) % servers)
        cfg.connect((leader + 1) % servers)

        cfg.one(104, servers, True)
        cfg.end()

    def test_Figure83C(self):
        """
        论文 Figure 8 描述的场景：leader 不能仅凭"复制到多数派"就提交旧任期的日志。
        随机地让 leader 宕机、重启，检查不会提交不一致的日志。
        """
        servers = 5
        cfg = self.make_config(servers)
        cfg.begin("Test (3C): Figure 8")

        cfg.one(rnd(), 1, True)

        nup = servers
        for _ in range(300):
            leader = -1
            for i in range(servers):
                if cfg.rafts[i] is not None:
                    _, _, ok = cfg.rafts[i].start(rnd())
                    if ok:
                        leader = i

            if rnd() % 1000 < 100:
                time.sleep(random.random() * ET / 2)
            else:
                time.sleep(random.random() * 0.013)

            if leader != -1:
                cfg.crash1(leader)
                nup -= 1

            if nup < 3:
                s = rnd() % servers
                if cfg.rafts[s] is None:
                    cfg.start1(s)
                    cfg.connect(s)
                    nup += 1

        for i in range(servers):
            if cfg.rafts[i] is None:
                cfg.start1(i)
                cfg.connect(i)

        cfg.one(rnd(), servers, True)
        cfg.end()

    def test_UnreliableAgree3C(self):
        servers = 5
        cfg = self.make_config(servers, unreliable=True)
        cfg.begin("Test (3C): unreliable agreement")

        errors = []

        def one_bg(cmd):
            try:
                cfg.one(cmd, 1, True)
            except Exception as e:  # noqa: BLE001
                errors.append(str(e))

        threads = []
        for iters in range(1, 21):
            for j in range(4):
                t = threading.Thread(target=one_bg, args=(100 * iters + j,))
                t.start()
                threads.append(t)
            cfg.one(iters, 1, True)

        cfg.set_unreliable(False)
        for t in threads:
            t.join()
        self.assertFalse(errors, errors[:3])

        cfg.one(100, servers, True)
        cfg.end()

    def test_Figure8Unreliable3C(self):
        servers = 5
        cfg = self.make_config(servers, unreliable=True)
        cfg.begin("Test (3C): Figure 8 (unreliable)")

        cfg.one(rnd() % 10000, 1, True)

        nup = servers
        for iters in range(300):
            if iters == 100:
                cfg.set_long_reordering(True)
            leader = -1
            for i in range(servers):
                _, _, ok = cfg.rafts[i].start(rnd() % 10000)
                if ok and cfg.connected[i]:
                    leader = i

            if rnd() % 1000 < 100:
                time.sleep(random.random() * ET / 2)
            else:
                time.sleep(random.random() * 0.013)

            if leader != -1 and rnd() % 1000 < 500:
                cfg.disconnect(leader)
                nup -= 1

            if nup < 3:
                s = rnd() % servers
                if not cfg.connected[s]:
                    cfg.connect(s)
                    nup += 1

        for i in range(servers):
            if not cfg.connected[i]:
                cfg.connect(i)

        cfg.one(rnd() % 10000, servers, True)
        cfg.end()

    def _internal_churn(self, unreliable: bool):
        servers = 5
        cfg = self.make_config(servers, unreliable=unreliable)
        if unreliable:
            cfg.begin("Test (3C): unreliable churn")
        else:
            cfg.begin("Test (3C): churn")

        stop = threading.Event()
        results: list[list[int]] = []
        errors = []

        def cfn(me: int):
            ret = []
            try:
                while not stop.is_set():
                    x = rnd()
                    index = -1
                    ok = False
                    for i in range(servers):
                        with cfg.mu:
                            rf = cfg.rafts[i]
                        if rf is not None:
                            index1, _, ok1 = rf.start(x)
                            if ok1:
                                ok = True
                                index = index1
                    if ok:
                        for to in (0.01, 0.02, 0.05, 0.1, 0.2):
                            nd, cmd = cfg.n_committed(index)
                            if nd > 0:
                                if cmd == x:
                                    ret.append(x)
                                break
                            time.sleep(to)
                    else:
                        time.sleep(0.079 + me * 0.017)
            except Exception as e:  # noqa: BLE001
                errors.append(str(e))
            results.append(ret)

        ncli = 3
        threads = [threading.Thread(target=cfn, args=(i,)) for i in range(ncli)]
        for t in threads:
            t.start()

        for _ in range(20):
            if rnd() % 1000 < 200:
                cfg.disconnect(rnd() % servers)
            if rnd() % 1000 < 500:
                i = rnd() % servers
                if cfg.rafts[i] is None:
                    cfg.start1(i)
                cfg.connect(i)
            if rnd() % 1000 < 200:
                i = rnd() % servers
                cfg.crash1(i)
            time.sleep(ET * 7 / 10)

        time.sleep(ET)
        cfg.set_unreliable(False)
        for i in range(servers):
            if cfg.rafts[i] is None:
                cfg.start1(i)
            cfg.connect(i)

        stop.set()
        for t in threads:
            t.join()
        self.assertFalse(errors, errors[:3])

        time.sleep(ET)

        last_index = cfg.one(rnd(), servers, True)

        really = []
        for index in range(1, last_index + 1):
            really.append(cfg.wait(index, servers, -1))

        for vals in results:
            for v1 in vals:
                self.assertIn(v1, really, "didn't find a value")
        cfg.end()

    def test_ReliableChurn3C(self):
        self._internal_churn(False)

    def test_UnreliableChurn3C(self):
        self._internal_churn(True)


# ===========================================================================
# 3D：日志压缩（快照）
# ===========================================================================

class Test3D(RaftTestCase):

    def _snapcommon(self, name: str, disconnect: bool, reliable: bool, crash: bool):
        iters = 20
        servers = 3
        cfg = self.make_config(servers, unreliable=not reliable, snapshot=True)
        cfg.begin(name)

        cfg.one(rnd(), servers, True)
        leader1 = cfg.check_one_leader()

        for i in range(iters):
            victim = (leader1 + 1) % servers
            sender = leader1
            if i % 3 == 1:
                sender = (leader1 + 1) % servers
                victim = leader1

            if disconnect:
                cfg.disconnect(victim)
                cfg.one(rnd(), servers - 1, True)
            if crash:
                cfg.crash1(victim)
                cfg.one(rnd(), servers - 1, True)

            # 让日志多一些，触发快照
            nn = SNAPSHOT_INTERVAL // 2 + rnd() % SNAPSHOT_INTERVAL
            for _ in range(nn):
                if cfg.rafts[sender] is not None:
                    cfg.rafts[sender].start(rnd())

            # 让 applier 线程有机会调用 snapshot()
            if not disconnect and not crash:
                cfg.one(rnd(), servers, True)
            else:
                cfg.one(rnd(), servers - 1, True)

            size = cfg.log_size()
            self.assertLess(size, MAX_LOG_SIZE, f"log size too large: {size} bytes")

            if disconnect:
                # victim 重连后需要通过 InstallSnapshot 追上
                cfg.connect(victim)
                cfg.one(rnd(), servers, True)
                leader1 = cfg.check_one_leader()
            if crash:
                cfg.start1(victim)
                cfg.connect(victim)
                cfg.one(rnd(), servers, True)
                leader1 = cfg.check_one_leader()
        cfg.end()

    def test_SnapshotBasic3D(self):
        self._snapcommon("Test (3D): snapshots basic", False, True, False)

    def test_SnapshotInstall3D(self):
        self._snapcommon("Test (3D): install snapshots (disconnect)", True, True, False)

    def test_SnapshotInstallUnreliable3D(self):
        self._snapcommon("Test (3D): install snapshots (disconnect+unreliable)", True, False, False)

    def test_SnapshotInstallCrash3D(self):
        self._snapcommon("Test (3D): install snapshots (crash)", False, True, True)

    def test_SnapshotInstallUnCrash3D(self):
        self._snapcommon("Test (3D): install snapshots (unreliable+crash)", False, False, True)

    def test_SnapshotAllCrash3D(self):
        servers = 3
        iters = 5
        cfg = self.make_config(servers, snapshot=True)
        cfg.begin("Test (3D): crash and restart all servers")

        cfg.one(rnd(), servers, True)

        for _ in range(iters):
            nn = SNAPSHOT_INTERVAL // 2 + rnd() % SNAPSHOT_INTERVAL
            for _ in range(nn):
                cfg.one(rnd(), servers, True)

            index1 = cfg.one(rnd(), servers, True)

            # 全部宕机
            for i in range(servers):
                cfg.crash1(i)
            # 全部重启
            for i in range(servers):
                cfg.start1(i)
                cfg.connect(i)

            index2 = cfg.one(rnd(), servers, True)
            self.assertGreaterEqual(index2, index1 + 1,
                                    f"index decreased from {index1} to {index2}")
        cfg.end()

    def test_SnapshotInit3D(self):
        servers = 3
        cfg = self.make_config(servers, snapshot=True)
        cfg.begin("Test (3D): snapshot initialization after crash")

        cfg.one(rnd(), servers, True)

        # 足够多的日志以触发快照
        for _ in range(SNAPSHOT_INTERVAL + 1):
            cfg.one(rnd(), servers, True)

        # 全部宕机并重启
        for i in range(servers):
            cfg.crash1(i)
        for i in range(servers):
            cfg.start1(i)
            cfg.connect(i)

        # 一条日志，触发 persist()
        cfg.one(rnd(), servers, True)

        # 再来一次
        for i in range(servers):
            cfg.crash1(i)
        for i in range(servers):
            cfg.start1(i)
            cfg.connect(i)

        # 测试 raft 启动时是否从快照正确初始化
        cfg.one(rnd(), servers, True)
        cfg.end()


if __name__ == "__main__":
    unittest.main()
