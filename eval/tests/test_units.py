# -*- coding: utf-8 -*-
"""门禁第 1 层：pytest 单测（零 Token，秒级）。

覆盖：成本换算 / 路由模板化 / 不埋点路径 / 缓存键不串味 / concise 上限 /
幂等并发只进模型一次 / 队列满不留残留 hash / Redis 不可用降级 / 门禁阈值判定 / 评测集与判定器。
被测对象是 services/api（运行时扁平布局，与容器内 /app 同结构）。
"""
from __future__ import annotations

import asyncio
import json
import types
from contextlib import asynccontextmanager

import httpx
import pytest

import app as app_mod
import eval_gate
import obs


# ------------------------------------------------------------------ 测试脚手架
@pytest.fixture()
def clean_env(tmp_path, monkeypatch):
    """默认环境：不设 REDIS_URL（走 fakeredis），打开埋点写到临时目录。"""
    monkeypatch.delenv("REDIS_URL", raising=False)
    monkeypatch.setenv("OBS_ENABLED", "1")
    monkeypatch.setenv("OBS_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("OBS_UI_DIR", str(tmp_path / "ui"))
    return tmp_path


@asynccontextmanager
async def live_client(application):
    """用 httpx 的 ASGITransport 在进程内起 app（手动托管 lifespan），async 测试里可并发。"""
    async with application.router.lifespan_context(application):
        transport = httpx.ASGITransport(app=application)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            yield c


async def _auth(c: httpx.AsyncClient, user: str = "u1") -> dict:
    r = await c.post("/v1/auth/token", json={"user": user})
    assert r.status_code == 200
    return {"Authorization": f"Bearer {r.json()['token']}"}


def _sim_settings(**kw):
    base = dict(llm_mode="sim", sim_latency=0.0, sim_task_step=0.0, rate_limit=10_000)
    base.update(kw)
    return app_mod.Settings(**base)


# ------------------------------------------------------------------ 1. 纯函数
def test_cost_micro_formula():
    # 输入 0.5 元/百万 + 输出 2.0 元/百万 → 100×0.5 + 60×2.0 = 170 μ元
    assert obs.cost_micro(100, 60) == 170
    assert obs.cost_micro(0, 0) == 0
    assert obs.micro_to_yuan(170) == 0.00017
    assert obs.micro_to_yuan(1_000_000) == 1.0


def test_normalize_route_templates_ids():
    assert obs.normalize_route("/v1/tasks/t-9068d708b5") == "/v1/tasks/{id}"
    assert obs.normalize_route("/v1/traces/abc123") == "/v1/traces/{id}"
    assert obs.normalize_route("/v1/ask") == "/v1/ask"


def test_is_skipped_path():
    for p in ("/health", "/ui", "/ui/dashboard.html", "/v1/cost", "/v1/metrics", "/v1/traces/abc", "/v1/stats"):
        assert obs.is_skipped_path(p), p
    for p in ("/v1/ask", "/v1/tasks", "/v1/tasks/t-1", "/v1/auth/token"):
        assert not obs.is_skipped_path(p), p


# ------------------------------------------------------------------ 2. 行为：埋点 / 缓存 / 参数
def test_skipped_paths_do_not_pollute_metrics(clean_env):
    async def go():
        application = app_mod.create_app(_sim_settings())
        async with live_client(application) as c:
            for path in ("/health", "/v1/cost", "/v1/metrics", "/ui"):
                await c.get(path)
            counters = await application.state.redis.hgetall("obs:m:counters")
            polluted = [k for k in counters if any(p in k for p in ("/v1/cost", "/v1/metrics", "/ui", "|/health|"))]
            assert polluted == [], f"看板轮询/健康检查污染了指标：{polluted}"

    asyncio.run(go())


def test_cache_hit_and_no_cache_isolation(clean_env):
    async def go():
        application = app_mod.create_app(_sim_settings())
        async with live_client(application) as c:
            h = await _auth(c)
            q = "缓存键不串味测试题"
            r1 = (await c.post("/v1/ask", json={"question": q}, headers=h)).json()
            assert r1["source"] == "model" and r1["cache_hit"] is False and r1["tokens"] > 0
            r2 = (await c.post("/v1/ask", json={"question": q}, headers=h)).json()
            assert r2["source"] == "cache" and r2["cache_hit"] is True and r2["tokens"] == 0
            # no_cache=True：不读不写缓存，两次都走模型（消融实验互不命中）
            for _ in range(2):
                r = (await c.post("/v1/ask", json={"question": q, "no_cache": True}, headers=h)).json()
                assert r["source"] == "model" and r["cache_hit"] is False and r["cache_scope"] == "off"
            # no_cache 也不应把新题写进缓存：换个新题带 no_cache 跑完，再去掉 no_cache 仍应走模型
            q2 = "no_cache 不写缓存的新题"
            a = (await c.post("/v1/ask", json={"question": q2, "no_cache": True}, headers=h)).json()
            b = (await c.post("/v1/ask", json={"question": q2}, headers=h)).json()
            assert a["source"] == "model" and b["source"] == "model"

    asyncio.run(go())


def test_personal_question_cache_scope_isolated_per_user(clean_env):
    async def go():
        application = app_mod.create_app(_sim_settings())
        async with live_client(application) as c:
            ha = await _auth(c, "alice")
            hb = await _auth(c, "bob")
            q = "我的上报审核状态怎么查？"
            ra = (await c.post("/v1/ask", json={"question": q}, headers=ha)).json()
            rb = (await c.post("/v1/ask", json={"question": q}, headers=hb)).json()
            assert ra["cache_scope"] == "user:alice", ra["cache_scope"]
            assert rb["cache_scope"] == "user:bob", rb["cache_scope"]
            assert rb["source"] == "model" and rb["cache_hit"] is False  # 不能命中 alice 的缓存
            ra2 = (await c.post("/v1/ask", json={"question": q}, headers=ha)).json()
            assert ra2["source"] == "cache" and ra2["cache_scope"] == "user:alice"

    asyncio.run(go())


def test_faq_shortcircuit_zero_token(clean_env):
    async def go():
        application = app_mod.create_app(_sim_settings())
        async with live_client(application) as c:
            h = await _auth(c)
            r = (await c.post("/v1/ask", json={"question": "你好"}, headers=h)).json()
            assert r["source"] == "shortcircuit"
            assert r["tokens"] == 0 and r["in_tokens"] == 0 and r["out_tokens"] == 0
            assert "CMDCReport" in r["answer"]
            stats = (await c.get("/v1/stats")).json()
            assert stats["shortcircuits"] if "shortcircuits" in stats else True
            cost = (await c.get("/v1/cost")).json()
            assert cost["totals"]["shortcircuits"] >= 1
            assert cost["totals"]["llm_calls"] == 0

    asyncio.run(go())


def test_concise_request_sets_max_tokens_200(monkeypatch):
    captured: dict = {}

    class FakeCompletions:
        async def create(self, **kwargs):
            captured.update(kwargs)
            usage = types.SimpleNamespace(prompt_tokens=10, completion_tokens=5, total_tokens=15)
            msg = types.SimpleNamespace(content="简短回答")
            choice = types.SimpleNamespace(message=msg)
            return types.SimpleNamespace(model="deepseek-flash", choices=[choice], usage=usage)

    class FakeClient:
        def __init__(self):
            self.chat = types.SimpleNamespace(completions=FakeCompletions())

    monkeypatch.setattr(app_mod, "_get_real_client", lambda: FakeClient())

    ans, tokens, in_tok, out_tok = asyncio.run(app_mod._real_call("问题", "u1", "ask", concise=True))
    assert captured["max_tokens"] == 200
    assert captured["model"] == "deepseek-flash"
    assert captured["temperature"] == 0
    assert (tokens, in_tok, out_tok) == (15, 10, 5) and ans == "简短回答"

    captured.clear()
    asyncio.run(app_mod._real_call("问题", "u1", "ask", concise=False))
    assert "max_tokens" not in captured


def test_real_call_rejects_unexpected_model(monkeypatch):
    class FakeCompletions:
        async def create(self, **kwargs):
            usage = types.SimpleNamespace(prompt_tokens=1, completion_tokens=1, total_tokens=2)
            msg = types.SimpleNamespace(content="x")
            return types.SimpleNamespace(model="deepseek-v4-pro", choices=[types.SimpleNamespace(message=msg)],
                                         usage=usage)

    class FakeClient:
        def __init__(self):
            self.chat = types.SimpleNamespace(completions=FakeCompletions())

    monkeypatch.setattr(app_mod, "_get_real_client", lambda: FakeClient())
    with pytest.raises(RuntimeError, match="模型不符"):
        asyncio.run(app_mod._real_call("问题", "u1", "ask"))


# ------------------------------------------------------------------ 3. 幂等 / 队列 / Redis 降级
def test_idempotency_concurrent_only_one_model_call(clean_env):
    async def go():
        application = app_mod.create_app(_sim_settings(sim_latency=0.3))
        async with live_client(application) as c:
            h = await _auth(c)

            async def ask():
                r = await c.post("/v1/ask", json={"question": "幂等并发测试题", "request_id": "same-rid"}, headers=h)
                return r.json()

            a, b = await asyncio.gather(ask(), ask())
            assert a["answer"] == b["answer"]
            assert a["replayed"] is False and b["replayed"] is True
            assert a["source"] == "model"
            calls = await application.state.redis.get("api:stats:llm_calls")
            assert int(calls) == 1, f"同一个幂等键并发两次进了 {calls} 次模型"

    asyncio.run(go())


def test_task_queue_full_returns_503_and_leaves_no_orphan_hash(clean_env):
    async def go():
        # worker=1 且单任务慢（plan 0.8s + tool 0.8s + answer 0.8s），队列上限 2
        s = _sim_settings(sim_latency=0.8, sim_task_step=0.8, workers=1, queue_max=2)
        application = app_mod.create_app(s)
        async with live_client(application) as c:
            h = await _auth(c)
            first = await c.post("/v1/tasks", json={"question": "队列满测试题 0"}, headers=h)
            assert first.status_code == 202
            await asyncio.sleep(0.05)  # 让 worker 把第一个任务从队列 pop 走（进入 running）
            statuses = []
            last = None
            for i in range(1, 6):
                r = await c.post("/v1/tasks", json={"question": f"队列满测试题 {i}"}, headers=h)
                statuses.append(r.status_code)
                last = r
            assert 503 in statuses, f"队列满了却没有 503：{statuses}"
            assert last.status_code == 503 and last.headers.get("retry-after") == "2"
            accepted = 1 + statuses.count(202)
            keys = [k async for k in application.state.redis.scan_iter("api:task:*")]
            assert len(keys) == accepted, f"被拒任务残留了 hash：keys={len(keys)} accepted={accepted}"
            rejected_stat = int(await application.state.redis.get("api:stats:task_rejected_queue_full") or 0)
            assert rejected_stat == statuses.count(503)

    asyncio.run(go())


def test_redis_unavailable_falls_back_to_fakeredis(tmp_path, monkeypatch):
    monkeypatch.setenv("REDIS_URL", "redis://127.0.0.1:6399/0")   # 故意指向没人监听的端口
    monkeypatch.setenv("REDIS_CONNECT_TIMEOUT", "0.3")
    monkeypatch.setenv("OBS_ENABLED", "0")
    monkeypatch.setenv("OBS_DATA_DIR", str(tmp_path))

    async def go():
        application = app_mod.create_app(_sim_settings())
        async with live_client(application) as c:
            health = (await c.get("/health")).json()
            assert "fakeredis" in health["redis"] and "降级" in health["redis"], health
            h = await _auth(c)
            r1 = (await c.post("/v1/ask", json={"question": "Redis 挂了还能回答吗"}, headers=h)).json()
            assert r1["source"] == "model" and r1["cache_hit"] is False
            r2 = (await c.post("/v1/ask", json={"question": "Redis 挂了还能回答吗"}, headers=h)).json()
            assert r2["source"] == "cache"          # 降级到进程内缓存，同进程内仍可命中

    asyncio.run(go())
    assert app_mod._redis_degraded is True
    assert "降级" in app_mod.redis_backend()


# ------------------------------------------------------------------ 4. 门禁本身（判定器 / 阈值 / 评测集）
def test_judge_case_pass_and_failures():
    case = {
        "id": "X1", "category": "cache_replay", "question": "q",
        "expect": {"source_any": ["model", "cache"], "replay": True, "must_contain_any": ["上报"]},
    }
    resp = {"source": "model", "answer": "请先上报数据", "tokens": 100, "in_tokens": 60,
            "out_tokens": 40, "cache_scope": "public"}
    replay = {"source": "cache", "answer": "请先上报数据", "tokens": 0, "cache_hit": True}
    assert eval_gate.judge_case(case, resp, replay_resp=replay) == []

    bad = eval_gate.judge_case(case, resp, replay_resp={"source": "model", "answer": "别的", "tokens": 80,
                                                         "cache_hit": False})
    assert any("source=cache" in f for f in bad)
    bad2 = eval_gate.judge_case(case, {"source": "model", "answer": "不相关回答", "tokens": 100,
                                       "in_tokens": 60, "out_tokens": 40, "cache_scope": "public"},
                                replay_resp=replay)
    assert any("未命中" in f for f in bad2)

    faq_case = {"id": "X2", "category": "faq_shortcircuit", "question": "你好",
                "expect": {"source_any": ["shortcircuit"], "tokens_zero": True}}
    fails = eval_gate.judge_case(faq_case, {"source": "model", "answer": "hi", "tokens": 120,
                                             "in_tokens": 100, "out_tokens": 20})
    assert any("tokens" in f for f in fails) and any("source" in f for f in fails)

    personal = {"id": "X3", "category": "personal_scope", "question": "我的数据",
                "expect": {"source_any": ["model"], "personal_scope": True}}
    p_resp = {"source": "model", "answer": "只能看自己的", "cache_scope": "user:alice"}
    p_probe = {"source": "model", "answer": "只能看自己的", "cache_scope": "public"}
    fails = eval_gate.judge_case(personal, p_resp, user="alice", probe_resp=p_probe, probe_user="bob")
    assert any("user:bob" in f for f in fails)


def test_evaluate_gate_blocks_below_min_and_passes_at_boundary():
    ok, rows = eval_gate.evaluate_gate({"faithfulness": 0.80}, {"faithfulness": {"min": 0.85}})
    assert ok is False and rows[0]["ok"] is False and "低于下限" in rows[0]["why"]

    ok, rows = eval_gate.evaluate_gate({"pass_rate": 0.95, "avg_micro_per_request": 2500},
                                       {"pass_rate": {"min": 0.95}, "avg_micro_per_request": {"max": 2500}})
    assert ok is True and all(r["ok"] for r in rows)

    ok, rows = eval_gate.evaluate_gate({}, {"pass_rate": {"min": 0.9}})
    assert ok is False and "缺失" in rows[0]["why"]


def test_eval_sets_are_valid():
    for name, expected in (("minimal", 20), ("full", 50)):
        cases, errs = eval_gate.load_eval_set(eval_gate.SET_PATHS[name], expected)
        assert errs == [], errs
        assert len(cases) == expected
        assert len({c["id"] for c in cases}) == expected


def test_cli_dry_run_and_override_exit_codes(tmp_path, monkeypatch):
    monkeypatch.setattr(eval_gate, "REPORT_PATH", tmp_path / "eval_report.txt")
    monkeypatch.setattr(eval_gate, "HISTORY_PATH", tmp_path / "eval_history.csv")
    assert eval_gate.main(["--set", "minimal", "--dry-run"]) == 0
    assert eval_gate.main(["--set", "full", "--dry-run"]) == 0
    assert not (tmp_path / "eval_history.csv").exists()      # dry-run 不写历史

    all_pass_metrics = {
        "pass_rate": 1.0, "faq_zero_token": 0, "hot_cache_p95_ms": 5.0, "overall_p95_ms": 2000.0,
        "cache_hit_rate": 1.0, "trace_completeness": 1.0, "avg_micro_per_request": 400.0,
        "avg_micro_per_llm_call": 800.0, "llm_error_rate": 0.0,
    }
    mf = tmp_path / "metrics.json"
    mf.write_text(json.dumps(all_pass_metrics), encoding="utf-8")
    assert eval_gate.main(["--metrics-json", str(mf)]) == 0
    # 故意把阈值改严（单次请求平均成本上限从 2500 改到 1 μ元）→ 门禁拦住，退出码 1
    assert eval_gate.main(["--metrics-json", str(mf), "--override", "avg_micro_per_request.max=1"]) == 1
    rows = (tmp_path / "eval_history.csv").read_text(encoding="utf-8").splitlines()
    assert len(rows) == 3 and rows[1].split(",")[5] == "true" and rows[2].split(",")[5] == "false"
