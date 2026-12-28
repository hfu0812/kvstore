"""
测试辅助工具。（框架代码，不需要修改）
"""

import random
import string
import time

from labrpc import Network

SERVER_NAME = "kvserver"


def rand_value(n: int) -> str:
    """生成长度为 n 的随机字符串。可以用来给每个锁客户端生成唯一 ID。"""
    return "".join(random.choice(string.ascii_letters) for _ in range(n))


class Harness:
    """搭建一个网络 + 一台 KVServer，并且可以创建任意多个 Clerk。"""

    def __init__(self, reliable: bool = True):
        # 延迟导入，避免循环依赖
        from kvsrv1.server import KVServer

        self.net = Network(reliable=reliable)
        self.server = KVServer()
        self.net.add_server(SERVER_NAME, self.server)
        self.t0 = time.time()

    def make_clerk(self):
        from kvsrv1.client import Clerk

        return Clerk(self.net, SERVER_NAME)

    def report(self, name: str) -> None:
        print(f"\n  {name}  ... Passed -- time {time.time() - self.t0:4.1f}s "
              f"#RPCs {self.net.rpc_count():6d}")
