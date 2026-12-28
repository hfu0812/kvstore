"""
KV 服务器测试。对应 Go 版 kvsrv1/kvsrv_test.go。

运行（在项目根目录）：
    python3 -m unittest -v tests.test_kvsrv -k Reliable     # 任务 1
    python3 -m unittest -v tests.test_kvsrv                 # 任务 3（全部）
"""

import threading
import time
import unittest

from kvsrv1.rpc import OK, ErrMaybe, ErrNoKey, ErrVersion
from kvtest import Harness, rand_value


class TestKVServer(unittest.TestCase):

    # ------------------------------------------------------------------
    # 任务 1：可靠网络
    # ------------------------------------------------------------------

    def test_ReliablePut(self):
        """One client and reliable Put (reliable network)"""
        ts = Harness(reliable=True)
        ck = ts.make_clerk()

        err = ck.put("k", "6", 0)
        self.assertEqual(err, OK, f"Put err {err}")

        val, ver, err = ck.get("k")
        self.assertEqual(err, OK, f"Get err {err}")
        self.assertEqual((val, ver), ("6", 1), "Get wrong value/version")

        err = ck.put("k", "6", 0)
        self.assertEqual(err, ErrVersion, "expected ErrVersion for stale version")

        err = ck.put("y", "6", 1)
        self.assertEqual(err, ErrNoKey, "expected ErrNoKey for put on missing key with version>0")

        _, _, err = ck.get("y")
        self.assertEqual(err, ErrNoKey, "expected ErrNoKey for get on missing key")
        ts.report("ReliablePut")

    def test_PutConcurrentReliable(self):
        """many clients racing to put values to the same key (reliable network)"""
        ts = Harness(reliable=True)
        _run_concurrent_puts(self, ts, nclients=10, seconds=2.0, allow_maybe=False)
        ts.report("PutConcurrentReliable")

    # ------------------------------------------------------------------
    # 任务 3：不可靠网络
    # ------------------------------------------------------------------

    def test_UnreliableNet(self):
        """One client (unreliable network)"""
        ts = Harness(reliable=False)
        ck = ts.make_clerk()
        NTRY = 50
        retried = False

        for attempt in range(NTRY):
            i = 0
            while True:
                err = ck.put("k", str(attempt), attempt)
                if err != ErrMaybe:
                    if i == 0 and err != OK:
                        self.fail(f"first Put returned {err}, expected OK")
                    if i > 0 and err != ErrVersion:
                        self.fail(f"Put shouldn't have happened more than once: {err}")
                    break
                # 收到 ErrMaybe：再 put 一次同样的版本号，应该得到 ErrVersion
                retried = True
                i += 1

            val, ver, err = ck.get("k")
            self.assertEqual(err, OK)
            self.assertEqual(ver, attempt + 1, f"wrong version {ver}, expected {attempt + 1}")
            self.assertEqual(val, str(attempt), "wrong value")

        self.assertTrue(retried, "Clerk.put never returned ErrMaybe")
        ts.report("UnreliableNet")

    def test_PutConcurrentUnreliable(self):
        """many clients racing to put values to the same key (unreliable network)"""
        ts = Harness(reliable=False)
        _run_concurrent_puts(self, ts, nclients=5, seconds=3.0, allow_maybe=True)
        ts.report("PutConcurrentUnreliable")


def _run_concurrent_puts(tc: unittest.TestCase, ts: Harness, nclients: int,
                         seconds: float, allow_maybe: bool) -> None:
    """
    nclients 个客户端同时对同一个 key 做 "get 拿版本号 -> put" 的循环。

    简化版的线性一致性检查（Go 版用 porcupine 做完整检查）：
      - 每个返回 OK 的 Put(version=v) 都必须独占版本 v（不能有两个客户端都在 v 上成功）
      - 最终版本号 N：版本 0..N-1 每个都恰好被一个 Put 执行（OK 或 ErrMaybe 的那个）
      - 每次 Get 读到 (value, ver) 时，value 必须等于在版本 ver-1 上成功的那个 Put 的值
    """
    ok_puts: dict[int, str] = {}       # version -> value（确定成功的）
    maybe_puts: dict[int, list] = {}   # version -> [value...]（可能成功的）
    gets: list[tuple[str, int]] = []
    mu = threading.Lock()
    errors: list[str] = []
    stop = threading.Event()

    def client(me: int):
        ck = ts.make_clerk()
        n = 0
        while not stop.is_set():
            val, ver, err = ck.get("k")
            if err == ErrNoKey:
                ver = 0
            elif err == OK:
                with mu:
                    gets.append((val, ver))
            else:
                errors.append(f"get returned {err}")
                return
            v = f"{me}-{n}-{rand_value(4)}"
            n += 1
            err = ck.put("k", v, ver)
            with mu:
                if err == OK:
                    if ver in ok_puts:
                        errors.append(f"two Puts succeeded at version {ver}")
                    ok_puts[ver] = v
                elif err == ErrMaybe:
                    if not allow_maybe:
                        errors.append("ErrMaybe on reliable network")
                    maybe_puts.setdefault(ver, []).append(v)
                elif err not in (ErrVersion, ErrNoKey):
                    errors.append(f"put returned {err}")

    threads = [threading.Thread(target=client, args=(i,)) for i in range(nclients)]
    for t in threads:
        t.start()
    time.sleep(seconds)
    stop.set()
    for t in threads:
        t.join()

    if errors:
        tc.fail(f"{len(errors)} error(s), e.g. {errors[:5]}")

    ck = ts.make_clerk()
    final_val, final_ver, err = ck.get("k")
    tc.assertEqual(err, OK)
    tc.assertGreater(len(ok_puts), 0, "no Put ever succeeded")

    for v in range(final_ver):
        tc.assertTrue(v in ok_puts or v in maybe_puts,
                      f"version {v} reached but no Put at that version succeeded")
    for v in ok_puts:
        tc.assertLess(v, final_ver, f"Put OK at version {v} but final version is {final_ver}")

    def possible_values(ver: int) -> set:
        s = set(maybe_puts.get(ver - 1, []))
        if ver - 1 in ok_puts:
            s = {ok_puts[ver - 1]}
        return s

    tc.assertIn(final_val, possible_values(final_ver), "final value inconsistent with Puts")
    for val, ver in gets:
        tc.assertIn(val, possible_values(ver), f"Get returned ({val!r},{ver}) inconsistent with Puts")


if __name__ == "__main__":
    unittest.main()
