"""
RPC 的请求 / 回复 / 错误码定义。（对应 Go 版 kvsrv1/rpc/rpc.go，不需要修改）
"""

from dataclasses import dataclass

# ---- 错误码 ----
OK = "OK"
ErrNoKey = "ErrNoKey"        # key 不存在
ErrVersion = "ErrVersion"    # Put 的版本号和服务器上的不匹配
ErrMaybe = "ErrMaybe"        # 只由 Clerk 返回：这个 Put "可能"执行了，也可能没执行

# 版本号就是普通的 int：记录这个 key 被成功写入了多少次
Tversion = int


@dataclass
class PutArgs:
    key: str
    value: str
    version: Tversion


@dataclass
class PutReply:
    err: str = ""


@dataclass
class GetArgs:
    key: str


@dataclass
class GetReply:
    value: str = ""
    version: Tversion = 0
    err: str = ""
