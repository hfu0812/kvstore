"""
labrpc.py —— 模拟网络。（框架代码，不需要修改）

对应 Go 版的 src/labrpc。和 Lab 2 的版本相比，它多了：

  * 多台服务器，每对 (客户端端点 -> 服务器) 都可以单独断开 / 连接
    —— 测试用它来制造"网络分区"（partition）
  * 服务器可以被"删除"（模拟宕机）
  * long_delays：发往断开服务器的 RPC 要等很久（最多 1.5 秒）才返回 False
    —— 如果你在持锁 / 串行地发 RPC，就会被卡住
  * long_reordering：回复可能被延迟很久，导致乱序到达

调用方式（在 Raft 里）：
    ok, reply = self.peers[i].call("request_vote", args)

ok == False 表示没收到回复（对方宕机 / 被断开 / 请求或回复丢了）。
"""

import copy
import random
import threading
import time


class ClientEnd:
    def __init__(self, net: "Network", name: str):
        self._net = net
        self.name = name

    def call(self, method: str, args):
        """在对端服务器上调用 server.<method>(args)，返回 (ok, reply)。"""
        return self._net._dispatch(self.name, method, args)


class Network:
    def __init__(self):
        self._mu = threading.Lock()
        self._reliable = True
        self._long_delays = False
        self._long_reordering = False
        self._enabled: dict[str, bool] = {}       # end 名 -> 是否连通
        self._connections: dict[str, object] = {}  # end 名 -> 服务器名
        self._servers: dict[object, object] = {}   # 服务器名 -> 服务器对象
        self._count = 0
        self._done = False

    # ---- 测试框架使用的接口 ----

    def make_end(self, name: str) -> ClientEnd:
        with self._mu:
            self._enabled[name] = False
        return ClientEnd(self, name)

    def connect(self, end_name: str, server_name) -> None:
        with self._mu:
            self._connections[end_name] = server_name

    def enable(self, end_name: str, enabled: bool) -> None:
        with self._mu:
            self._enabled[end_name] = enabled

    def add_server(self, server_name, server) -> None:
        with self._mu:
            self._servers[server_name] = server

    def delete_server(self, server_name) -> None:
        with self._mu:
            self._servers[server_name] = None

    def set_reliable(self, reliable: bool) -> None:
        with self._mu:
            self._reliable = reliable

    def set_long_delays(self, yes: bool) -> None:
        with self._mu:
            self._long_delays = yes

    def set_long_reordering(self, yes: bool) -> None:
        with self._mu:
            self._long_reordering = yes

    def rpc_count(self) -> int:
        with self._mu:
            return self._count

    def cleanup(self) -> None:
        with self._mu:
            self._done = True

    # ---- 内部实现 ----

    def _dispatch(self, end_name: str, method: str, args):
        with self._mu:
            self._count += 1
            if self._done:
                return False, None
            enabled = self._enabled.get(end_name, False)
            server_name = self._connections.get(end_name)
            server = self._servers.get(server_name) if server_name is not None else None
            reliable = self._reliable
            long_delays = self._long_delays
            long_reordering = self._long_reordering

        if not enabled or server is None:
            # 对方不可达：等一个超时再返回失败
            time.sleep(random.random() * (1.5 if long_delays else 0.1))
            return False, None

        if not reliable:
            time.sleep(random.random() * 0.027)
            if random.random() < 0.1:
                return False, None            # 请求丢了

        handler = getattr(server, method, None)
        if handler is None:
            raise RuntimeError(f"server has no RPC handler {method!r}")
        reply = handler(copy.deepcopy(args))

        with self._mu:
            dead = (not self._enabled.get(end_name, False)
                    or self._servers.get(server_name) is not server
                    or self._done)
        if dead:
            return False, None                 # 处理期间对方被断开 / 宕机

        if not reliable and random.random() < 0.1:
            return False, None                 # 回复丢了（但对方已经执行！）

        if long_reordering and random.random() < 0.6:
            time.sleep(0.2 + random.random() * random.random() * 2.0)

        return True, copy.deepcopy(reply)
