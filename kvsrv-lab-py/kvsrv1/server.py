"""
KV 服务器。  >>> 你需要修改这个文件 <<<

服务器维护一个内存 map：  key -> (value, version)

规格：
  get(key):
    - key 存在     -> 返回 (value, version, OK)
    - key 不存在   -> 返回 ErrNoKey

  put(key, value, version):
    - key 存在，且 args.version == 服务器上的 version
          -> 写入 value，version += 1，返回 OK
    - key 存在，但版本号不匹配
          -> 返回 ErrVersion（什么都不改）
    - key 不存在，且 args.version == 0
          -> 创建这个 key，value=args.value，version=1，返回 OK
    - key 不存在，且 args.version > 0
          -> 返回 ErrNoKey

注意：多个客户端的 RPC 会在 *不同线程* 里并发调用 get / put。
"""

import threading

from kvsrv1.rpc import (OK, ErrNoKey, ErrVersion, GetArgs, GetReply,
                        PutArgs, PutReply)


class KVServer:
    def __init__(self):
        self.mu = threading.Lock()
        # TODO(任务 1): 定义你的数据结构
        self.data = {}

    def get(self, args: GetArgs) -> GetReply:
        with self.mu:
          if args.key not in self.data:
            return GetReply(err=ErrNoKey)
          res = self.data[args.key]
          return GetReply(value=res[0], version=res[1], err=OK)

    def put(self, args: PutArgs) -> PutReply:
        with self.mu:
          if args.key not in self.data:
            if args.version == 0:
              self.data[args.key] = (args.value, 1)
              return PutReply(err=OK)
            else:
              return PutReply(err=ErrNoKey)
          else:
            if args.version == self.data[args.key][1]:
              self.data[args.key] = (args.value, args.version + 1)
              return PutReply(err=OK)
            else:
              return PutReply(err=ErrVersion)
