"""sse-chat-service 压测 + 降级切换耗时测量。

用法：
  # 正常链路压测：N 个请求，最大并发 C
  python tests/load_test.py --url http://127.0.0.1:8011 --n 100 --concurrency 100 --max-tokens 64

  # 降级切换耗时（先以 FORCE_PRIMARY_BROKEN=1 启动 server.py）
  python tests/load_test.py --url http://127.0.0.1:8011 --degrade --n 3

指标定义：
  首 token 延迟(TTFT) = 从发出 POST 到收到第一个 event:token 的时间（含所有失败通道的耗时）
  错误率 = 没收到 event:done 的请求 / 总请求数（含全链失败、流中断、HTTP 错误、超时）
"""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import time
import uuid

import httpx

QUESTION = "用一句话说明：为什么接口要做超时控制？"


def pct(values: list[float], p: float) -> float:
    if not values:
        return float("nan")
    s = sorted(values)
    k = (len(s) - 1) * p
    lo, hi = int(k), min(int(k) + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


async def one_request(client: httpx.AsyncClient, url: str, question: str, max_tokens: int) -> dict:
    t0 = time.perf_counter()
    ttft = None
    meta: dict | None = None
    done: dict | None = None
    error: dict | None = None
    tokens = 0
    rid = f"load-{uuid.uuid4().hex[:8]}"
    try:
        async with client.stream(
            "POST",
            url + "/chat/stream",
            json={"question": question, "max_tokens": max_tokens, "request_id": rid},
            timeout=httpx.Timeout(120.0),
        ) as resp:
            if resp.status_code != 200:
                return {"ok": False, "ttft": None, "err": f"HTTP {resp.status_code}", "rid": rid}
            buf = ""
            async for chunk in resp.aiter_text():
                buf += chunk
                while "\n\n" in buf:
                    raw, buf = buf.split("\n\n", 1)
                    event, data = None, None
                    for line in raw.splitlines():
                        if line.startswith("event:"):
                            event = line[6:].strip()
                        elif line.startswith("data:"):
                            data = line[5:].strip()
                    if not event or data is None:
                        continue
                    payload = json.loads(data)
                    if event == "token":
                        if ttft is None:
                            ttft = time.perf_counter() - t0
                        tokens += 1
                    elif event == "meta":
                        meta = payload
                    elif event == "done":
                        done = payload
                    elif event == "error":
                        error = payload
    except Exception as exc:  # noqa: BLE001
        return {"ok": False, "ttft": ttft, "err": f"{type(exc).__name__}: {exc}"[:120], "rid": rid}

    total = time.perf_counter() - t0
    return {
        "ok": done is not None and error is None,
        "ttft": ttft,
        "total": total,
        "tokens": tokens,
        "provider": (meta or done or {}).get("provider"),
        "degraded": (done or meta or {}).get("degraded"),
        "meta": meta,
        "done": done,
        "error": error,
        "err": (error or {}).get("error_code"),
        "rid": rid,
    }


async def run_load(url: str, n: int, concurrency: int, max_tokens: int) -> None:
    sem = asyncio.Semaphore(concurrency)
    results: list[dict] = []

    async with httpx.AsyncClient() as client:
        async def guarded(i: int) -> None:
            async with sem:
                results.append(await one_request(client, url, QUESTION, max_tokens))

        t0 = time.perf_counter()
        await asyncio.gather(*(guarded(i) for i in range(n)))
        wall = time.perf_counter() - t0

    ok = [r for r in results if r["ok"]]
    bad = [r for r in results if not r["ok"]]
    ttfts = [r["ttft"] for r in ok if r["ttft"] is not None]
    totals = [r["total"] for r in ok if r.get("total") is not None]
    errs: dict[str, int] = {}
    for r in bad:
        key = str(r.get("err") or "unknown")
        errs[key] = errs.get(key, 0) + 1

    print("=" * 76)
    print(f"压测：请求数={n}  并发上限={concurrency}  max_tokens={max_tokens}  总墙钟={wall:.2f}s  QPS={n/wall:.1f}")
    print(f"成功={len(ok)}  失败={len(bad)}  错误率={len(bad)/n*100:.1f}%")
    if ttfts:
        print(f"TTFT  ms: P50={pct(ttfts,0.50)*1000:.0f}  P95={pct(ttfts,0.95)*1000:.0f}  "
              f"P99={pct(ttfts,0.99)*1000:.0f}  mean={statistics.mean(ttfts)*1000:.0f}  max={max(ttfts)*1000:.0f}")
    if totals:
        print(f"总耗时 ms: P50={pct(totals,0.50)*1000:.0f}  P95={pct(totals,0.95)*1000:.0f}  mean={statistics.mean(totals)*1000:.0f}")
    if ok:
        prov: dict[str, int] = {}
        for r in ok:
            prov[str(r.get("provider"))] = prov.get(str(r.get("provider")), 0) + 1
        print(f"成功请求的通道分布: {prov}  降级={sum(1 for r in ok if r.get('degraded'))}")
        print(f"平均 tokens: {statistics.mean(r['tokens'] for r in ok):.0f}")
    if errs:
        print("失败明细:")
        for k, v in sorted(errs.items(), key=lambda kv: -kv[1]):
            print(f"  {v:4d} × {k}")
    print("=" * 76)


async def run_degrade(url: str, n: int) -> None:
    """测量降级切换耗时：失败通道耗时 + 降级通道首 token 耗时。"""
    async with httpx.AsyncClient() as client:
        for i in range(1, n + 1):
            r = await one_request(client, url, QUESTION, 64)
            meta = r.get("meta") or {}
            done = r.get("done") or {}
            if not r["ok"]:
                print(f"[{i}] 失败: {r.get('err')} | error={json.dumps(r.get('error'), ensure_ascii=False)[:200]}")
                continue
            tried = meta.get("tried") or []
            failed_ms = sum(t.get("elapsed_ms", 0) for t in tried if "elapsed_ms" in t)
            print(f"[{i}] provider={meta.get('provider')} model={meta.get('model')} degraded={meta.get('degraded')} "
                  f"ttft={meta.get('ttft_ms')}ms")
            print(f"    前置失败通道: {tried}")
            print(f"    降级切换耗时 = 失败通道 {failed_ms:.0f}ms + 降级通道首 token {meta.get('ttft_ms')}ms "
                  f"= {failed_ms + (meta.get('ttft_ms') or 0):.0f}ms ｜ 总输出 {done.get('tokens')} tokens / {done.get('elapsed_ms')}ms")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://127.0.0.1:8011")
    ap.add_argument("--n", type=int, default=10)
    ap.add_argument("--concurrency", type=int, default=10)
    ap.add_argument("--max-tokens", type=int, default=64)
    ap.add_argument("--degrade", action="store_true", help="测降级切换耗时（服务端需 FORCE_PRIMARY_BROKEN=1）")
    args = ap.parse_args()
    if args.degrade:
        asyncio.run(run_degrade(args.url, args.n))
    else:
        asyncio.run(run_load(args.url, args.n, args.concurrency, args.max_tokens))


if __name__ == "__main__":
    main()
