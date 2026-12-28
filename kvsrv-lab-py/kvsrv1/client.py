"""
Clerk：客户端库，应用程序通过它访问 KV 服务器。  >>> 你需要修改这个文件 <<<

发送 RPC 的方式：
    ok, reply = self.clnt.call("get", GetArgs(key=key))
    ok, reply = self.clnt.call("put", PutArgs(key=key, value=value, version=version))

  ok == True  表示收到了服务器回复；
  ok == False 表示超时没收到回复（请求丢了 或者 回复丢了，你分不清是哪个）。
"""

import time

from kvsrv1.rpc import (OK, ErrMaybe, ErrNoKey, ErrVersion, GetArgs,
                        GetReply, PutArgs, PutReply, Tversion)
from labrpc import Network


class Clerk:
    def __init__(self, net: Network, server_name: str):
        self.clnt = net.make_end(server_name)

    def get(self, key: str) -> tuple[str, Tversion, str]:
        """
        获取 key 当前的 value 和 version。
        返回 (value, version, err)；key 不存在时 err == ErrNoKey。

        任务 1：发一次 RPC 即可。
        任务 3：网络不可靠时，要一直重试直到收到回复。
        """
        while True:
            ok, reply = self.clnt.call("get", GetArgs(key=key))
            if ok:
                return (reply.value, reply.version, reply.err)
        
    def put(self, key: str, value: str, version: Tversion) -> str:
        """
        仅当 version 与服务器上的版本号一致时才写入。返回 err。

        任务 1：发一次 RPC，返回服务器给的 err。
        任务 3：网络不可靠时要重试。仔细想想：
          - 第一次发送就收到 ErrVersion  -> 应该返回什么？
          - 重发之后才收到 ErrVersion     -> 应该返回什么？为什么？
        """
        is_first = True
        while True:
            ok, reply = self.clnt.call("put", PutArgs(key=key, value=value, version=version))
            if not ok:
                is_first = False
                continue
            if is_first == False and reply.err == ErrVersion:
                return ErrMaybe
            return reply.err
        
