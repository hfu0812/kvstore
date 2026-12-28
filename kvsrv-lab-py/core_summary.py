"""Lab 2 核心代码浓缩版（单文件可运行）：python3 core_summary.py"""
import copy, random, string, threading, time

OK, ErrNoKey, ErrVersion, ErrMaybe = "OK", "ErrNoKey", "ErrVersion", "ErrMaybe"

# ---------- 1. 假网络：在调用方线程里直接执行服务器方法，可能丢请求/丢回复 ----------
class Network:
    def __init__(self, server, reliable=True):
        self.server, self.reliable = server, reliable
    def call(self, method, *args):              # 返回 (ok, reply)
        if not self.reliable and random.random() < 0.1:
            return False, None                  # 请求丢了：服务器没执行
        reply = getattr(self.server, method)(*copy.deepcopy(args))
        if not self.reliable and random.random() < 0.1:
            return False, None                  # 回复丢了：服务器【已执行】
        return True, copy.deepcopy(reply)

# ---------- 2. 服务器：被多个客户端线程同时调用，所以要加锁 ----------
class KVServer:
    def __init__(self):
        self.mu = threading.Lock()
        self.data = {}                          # key -> (value, version)

    def get(self, key):
        with self.mu:
            return (*self.data[key], OK) if key in self.data else ("", 0, ErrNoKey)

    def put(self, key, value, version):         # 带版本号的 CAS
        with self.mu:                           # "检查 + 写入" 必须是原子的
            cur = self.data[key][1] if key in self.data else 0
            if key not in self.data and version != 0:
                return ErrNoKey
            if cur != version:
                return ErrVersion
            self.data[key] = (value, version + 1)  # 新建时 version=0 → 1
            return OK

# ---------- 3. 客户端：只有局部变量，不需要锁 ----------
class Clerk:
    def __init__(self, net):
        self.net = net
    def get(self, key):                         # get 是幂等的，一直重试即可
        while True:
            ok, reply = self.net.call("get", key)
            if ok: return reply

    def put(self, key, value, version):
        first = True
        while True:
            ok, err = self.net.call("put", key, value, version)
            if not ok:
                first = False                   # 之后的 ErrVersion 可能是"自己上次成功了"
                continue
            if err == ErrVersion and not first:
                return ErrMaybe
            return err

# ---------- 4. 分布式锁：完全基于 CAS put ----------
class Lock:
    def __init__(self, ck, name):
        self.ck, self.name = ck, name
        self.id = "".join(random.choices(string.ascii_letters, k=8))  # 唯一 ID 用来认领 ErrMaybe
        ck.put(name, "", 0)                     # 只有第一个创建者成功，其他人 ErrVersion 无所谓

    def acquire(self):
        while True:
            v, version, err = self.ck.get(self.name)
            if v == self.id: return             # 上次 put 其实成功了（ErrMaybe 的情况）
            if v == "" and self.ck.put(self.name, self.id, version) == OK: return
            time.sleep(0.01)

    def release(self):
        v, version, err = self.ck.get(self.name)
        if v == self.id:
            self.ck.put(self.name, "", version) # ErrMaybe 也等于成功：持锁期间没人会写

# ---------- 5. 测试：N 个线程抢锁，裁判检查互斥 ----------
def demo(nclients=5, seconds=2.0, reliable=False):
    net = Network(KVServer(), reliable)
    holder, violations, counts = [None], [], [0] * nclients
    stop = threading.Event()

    def client(me):
        lk = Lock(Clerk(net), "l")              # 每个线程自己的 Clerk 和 Lock
        while not stop.is_set():
            lk.acquire()
            if holder[0] is not None: violations.append((me, holder[0]))
            holder[0] = me
            time.sleep(0.005)                   # 临界区
            holder[0] = None
            lk.release()
            counts[me] += 1

    threads = [threading.Thread(target=client, args=(i,)) for i in range(nclients)]
    [t.start() for t in threads]; time.sleep(seconds); stop.set(); [t.join() for t in threads]
    print(f"reliable={reliable} acquires={counts} violations={len(violations)}")

if __name__ == "__main__":
    demo(reliable=True)
    demo(reliable=False)
