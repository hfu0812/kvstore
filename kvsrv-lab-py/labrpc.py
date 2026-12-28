"""
labrpc.py —— 一个"假"的网络，用来模拟 RPC。（框架代码，不需要修改）

对应 Go 版的 src/labrpc。真实的 RPC 会把请求序列化后通过网络发给另一台机器；
这里我们在同一个进程里直接调用服务器对象的方法，但会：

  1. 用 deepcopy 复制参数和返回值 —— 模拟"序列化"，客户端和服务器绝不共享对象。
  2. 在 *不可靠* 模式下：
       - 随机延迟请求（会导致请求乱序到达）
       - 以 10% 概率丢弃请求（服务器根本没收到）
       - 以 10% 概率丢弃回复（服务器 *已经执行了*，但客户端收不到回复！）
     丢包时 call() 会等一个"超时"再返回 (False, None)。

关键点：客户端只能看到 "收到回复" 或 "没收到回复"，
它 **无法区分** 是请求丢了还是回复丢了。这正是本 lab 的核心难点。
"""

import copy
import random
import threading
import time

DROP_PROB = 0.1          # 不可靠模式下请求/回复各自的丢弃概率
MAX_DELAY = 0.027        # 不可靠模式下的最大随机延迟（秒）
MAX_TIMEOUT = 0.1        # 丢包后客户端"等超时"的最长时间（秒）


class Network:
    def __init__(self, reliable: bool = True):
        self._mu = threading.Lock()
        self._reliable = reliable
        self._servers = {}
        self._rpc_count = 0

    def add_server(self, name: str, server) -> None:
        with self._mu:
            self._servers[name] = server

    def make_end(self, server_name: str) -> "ClientEnd":
        """创建一个指向某个服务器的客户端端点。"""
        return ClientEnd(self, server_name)

    def set_reliable(self, reliable: bool) -> None:
        with self._mu:
            self._reliable = reliable

    def is_reliable(self) -> bool:
        with self._mu:
            return self._reliable

    def rpc_count(self) -> int:
        with self._mu:
            return self._rpc_count


class ClientEnd:
    def __init__(self, net: Network, server_name: str):
        self._net = net
        self._server_name = server_name

    def call(self, method: str, args):
        """
        发送一次 RPC：在服务器上调用 server.<method>(args)。

        返回 (ok, reply)：
          ok == True   收到了服务器的回复 reply
          ok == False  在超时时间内没有收到回复（请求或回复丢了），reply 为 None

        用法示例:
            ok, reply = self.clnt.call("get", GetArgs(key="x"))
        """
        net = self._net
        with net._mu:
            net._rpc_count += 1
            reliable = net._reliable
            server = net._servers.get(self._server_name)
        if server is None:
            raise RuntimeError(f"unknown server {self._server_name!r}")

        handler = getattr(server, method, None)
        if handler is None:
            raise RuntimeError(f"server has no RPC handler {method!r}")

        if not reliable:
            time.sleep(random.random() * MAX_DELAY)
            if random.random() < DROP_PROB:
                # 请求丢了：服务器没收到，客户端等到超时
                time.sleep(random.random() * MAX_TIMEOUT)
                return False, None

        # "序列化"：服务器拿到的是一份拷贝
        reply = handler(copy.deepcopy(args))

        if not reliable and random.random() < DROP_PROB:
            # 回复丢了：服务器 *已经执行* 了这个请求，但客户端不知道！
            time.sleep(random.random() * MAX_TIMEOUT)
            return False, None

        return True, copy.deepcopy(reply)
