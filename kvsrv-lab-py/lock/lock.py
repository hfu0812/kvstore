"""
用 KV 服务器实现一把分布式锁。  >>> 你需要修改这个文件 <<<

  - 可以有多把相互独立的锁，每把锁有自己的名字 lock_name。
  - 同一时刻，同一把锁只能被一个客户端 acquire 成功；其他客户端必须等它 release。
  - 锁的状态必须存在 KV 服务器里，只能通过 self.ck.get() / self.ck.put() 访问。
  - 可以用 kvtest.rand_value(8) 给每个 Lock 实例生成一个唯一 ID。
  - 等待/重试时记得 sleep 一小会儿（比如 10ms），不要死循环狂发 RPC。

本 lab 不考虑客户端崩溃（真实系统会用 lease 来解决持锁者崩溃的问题）。
"""

import time

import kvtest
from kvsrv1.client import Clerk
from kvsrv1.rpc import OK, ErrMaybe, ErrNoKey, ErrVersion


class Lock:
    def __init__(self, ck: Clerk, lock_name: str):
        self.ck = ck
        self.lock_name = lock_name
        self.ck.put(lock_name, "", 0)
        self.id = kvtest.rand_value(8)
        
    def acquire(self) -> None:
        while True:
            v, version, err = self.ck.get(self.lock_name)
            if err == OK and v == "":
                err_put = self.ck.put(self.lock_name, self.id, version)
                if err_put == OK:
                    return
            if err == OK and v == self.id:
                return 
            # sleep 10ms
            time.sleep(0.01) 
            
    def release(self) -> None:
        v, version, err = self.ck.get(self.lock_name)
        if err == OK and v == self.id:
            err = self.ck.put(self.lock_name, "", version)
        
