"""最小 Redis 服务端（RESP2 协议子集）—— 只为本机没有 Redis 服务端时能跑「真 TCP + 真 redis-py」。

背景：实测「Redis 缓存 / 限流 / 幂等」，但本机没有 Docker / WSL，装不了 Redis 服务端。
fakeredis 是进程内同步模拟（每条命令不让出事件循环），100 并发时会串行排队，压测数字失真。
所以这里按 RESP 协议写一个 150 行的小服务端，支持本项目用到的命令：

    PING  ECHO  SELECT  CLIENT  GET  SET [NX] [EX n]  INCR/INCRBY/DECR/DECRBY
    EXPIRE  TTL  DEL  HSET  HGET  HGETALL  FLUSHALL

**它不是生产 Redis**：单进程、无持久化、无 AOF/RDB、无复制、无 Lua、过期靠惰性清理。
目的只有两个：① 让 redis-py 客户端走真实 TCP（socket await，可真并发）；
② 顺带看清 Redis 协议的报文结构。

单独启动：  python mini_redis.py --port 6379
"""

from __future__ import annotations

import argparse
import asyncio
import time

CRLF = b"\r\n"


class MiniRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.exp: dict[str, float] = {}

    # ---- 过期（惰性） ----
    def _alive(self, key: str) -> bool:
        t = self.exp.get(key)
        if t is not None and t <= time.time():
            self.kv.pop(key, None)
            self.hashes.pop(key, None)
            self.exp.pop(key, None)
            return False
        return True

    def cmd(self, args: list[str]) -> bytes:
        if not args:
            return b"-ERR empty command\r\n"
        name = args[0].upper()
        a = args[1:]
        try:
            if name == "PING":
                return b"+PONG\r\n"
            if name == "ECHO":
                return _bulk(a[0] if a else "")
            if name in ("SELECT", "CLIENT", "QUIT", "COMMAND"):
                # 握手杂音：redis-py 连接时会发 SELECT / CLIENT SETINFO，一律应答成功
                return b"+OK\r\n" if name != "CLIENT" else b"+OK\r\n"
            if name == "FLUSHALL":
                self.kv.clear(), self.hashes.clear(), self.exp.clear()
                return b"+OK\r\n"
            if name == "GET":
                k = a[0]
                if not self._alive(k) or k not in self.kv:
                    return b"$-1\r\n"
                return _bulk(self.kv[k])
            if name == "SET":
                k, v = a[0], a[1]
                opts = [x.upper() for x in a[2:]]
                nx = "NX" in opts
                ex = None
                if "EX" in opts:
                    ex = int(a[2 + opts.index("EX") + 1])
                if nx and self._alive(k) and k in self.kv:
                    return b"$-1\r\n"
                self.kv[k] = v
                self.hashes.pop(k, None)
                if ex is not None:
                    self.exp[k] = time.time() + ex
                else:
                    self.exp.pop(k, None)
                return b"+OK\r\n"
            if name in ("INCR", "INCRBY", "DECR", "DECRBY"):
                k = a[0]
                self._alive(k)
                cur = int(self.kv.get(k, "0"))
                if name in ("INCRBY", "DECRBY"):
                    step = int(a[1])
                    cur += step if name == "INCRBY" else -step
                else:
                    cur += 1 if name == "INCR" else -1
                self.kv[k] = str(cur)
                return f":{cur}\r\n".encode()
            if name == "EXPIRE":
                k, sec = a[0], int(a[1])
                if not self._alive(k) or (k not in self.kv and k not in self.hashes):
                    return b":0\r\n"
                if sec <= 0:
                    self.kv.pop(k, None)
                    self.hashes.pop(k, None)
                    self.exp.pop(k, None)
                    return b":1\r\n"
                self.exp[k] = time.time() + sec
                return b":1\r\n"
            if name == "TTL":
                k = a[0]
                if not self._alive(k) or (k not in self.kv and k not in self.hashes):
                    return b":-2\r\n"
                if k not in self.exp:
                    return b":-1\r\n"
                return f":{int(self.exp[k] - time.time())}\r\n".encode()
            if name == "DEL":
                n = 0
                for k in a:
                    self._alive(k)
                    n += (k in self.kv) + (k in self.hashes)
                    self.kv.pop(k, None)
                    self.hashes.pop(k, None)
                    self.exp.pop(k, None)
                return f":{n}\r\n".encode()
            if name == "HSET":
                k = a[0]
                self._alive(k)
                h = self.hashes.setdefault(k, {})
                self.kv.pop(k, None)
                added = 0
                for i in range(1, len(a) - 1, 2):
                    if a[i] not in h:
                        added += 1
                    h[a[i]] = a[i + 1]
                return f":{added}\r\n".encode()
            if name == "HGET":
                k, f = a[0], a[1]
                if not self._alive(k):
                    return b"$-1\r\n"
                v = self.hashes.get(k, {}).get(f)
                return b"$-1\r\n" if v is None else _bulk(v)
            if name == "HGETALL":
                k = a[0]
                if not self._alive(k):
                    return b"*0\r\n"
                h = self.hashes.get(k, {})
                out = [b"*%d\r\n" % (len(h) * 2)]
                for f, v in h.items():
                    out.append(_bulk(f))
                    out.append(_bulk(v))
                return b"".join(out)
            return f"-ERR unknown command '{name}'\r\n".encode()
        except IndexError:
            return b"-ERR wrong number of arguments\r\n"
        except ValueError:
            return b"-ERR value is not an integer or out of range\r\n"


def _bulk(s: str) -> bytes:
    b = s.encode("utf-8")
    return b"$%d\r\n" % len(b) + b + CRLF


async def _read_command(reader: asyncio.StreamReader) -> list[str] | None:
    line = await reader.readline()
    if not line:
        return None
    if not line.startswith(b"*"):
        # 内联命令（telnet 风格）：PING\r\n
        return line.decode("utf-8", "replace").strip().split()
    n = int(line[1:])
    args = []
    for _ in range(n):
        head = await reader.readline()
        ln = int(head[1:])
        data = await reader.readexactly(ln + 2)
        args.append(data[:-2].decode("utf-8"))
    return args


async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, db: MiniRedis) -> None:
    try:
        while True:
            args = await _read_command(reader)
            if args is None:
                break
            writer.write(db.cmd(args))
            await writer.drain()
    except (ConnectionResetError, asyncio.IncompleteReadError, ValueError):
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


async def serve(port: int) -> None:
    db = MiniRedis()
    server = await asyncio.start_server(lambda r, w: handle(r, w, db), "127.0.0.1", port)
    print(f"mini_redis listening on 127.0.0.1:{port}", flush=True)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=6379)
    asyncio.run(serve(ap.parse_args().port))
