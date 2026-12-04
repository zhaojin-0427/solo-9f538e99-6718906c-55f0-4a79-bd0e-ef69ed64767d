"""并发与故障恢复测试：

1. 同节并发实录：两份合法实录只收先入账的一份，另一份回 409（不再 500），
   缺班留痕恰好一条；
2. 手动续排交错：续排计算期间新实录入账，旧结果不得覆盖生效排班；
3. 续排期间本场排班/总览可查、别场照常确认实录；
4. 写入失败整体回滚保留原结果，故障解除后原样重交成功。
"""
import sqlite3
import threading
import time

import pytest
from fastapi.testclient import TestClient

from tests.conftest import create_demo, interp_ids

# 两名 zh->en 译员 + 一名 en->de 译员的小会：同节可提交两份不同的合法实录
SMALL_CONF = {
    "name": "并发小会",
    "sessions": [
        {"source": "zh", "targets": ["en", "de"]},
        {"source": "zh", "targets": ["en", "de"]},
    ],
    "interpreters": [
        {"name": "甲", "directions": [{"source": "zh", "target": "en"}]},
        {"name": "乙", "directions": [{"source": "en", "target": "de"}]},
        {"name": "丙", "directions": [{"source": "zh", "target": "en"}]},
    ],
}


def _create_small(client) -> tuple[int, dict]:
    r = client.post("/conferences", json=SMALL_CONF)
    assert r.status_code == 201, r.text
    cid = r.json()["id"]
    return cid, {p["name"]: p["id"] for p in r.json()["interpreters"]}


def _en_entry(iid: int) -> dict:
    return {"entries": [{"interpreter_id": iid, "source": "zh", "channel": "en"}]}


def test_concurrent_same_slot_two_legal_actuals(client):
    """两位协调员同时交同一节：先入账的 200，另一笔 409；缺班只记一条。"""
    import app.main as main_mod

    cid, ids = _create_small(client)
    client2 = TestClient(main_mod.app)  # 第二个协调员：独立连接/事件循环

    barrier = threading.Barrier(2)
    results = []  # (完成时刻, 标签, 状态码, 响应体)

    def submit(cl, tag, body):
        barrier.wait()
        r = cl.post(f"/conferences/{cid}/sessions/1/actual", json=body)
        results.append((time.monotonic(), tag, r.status_code, r.json()))

    t1 = threading.Thread(target=submit, args=(client, "A(甲)", _en_entry(ids["甲"])))
    t2 = threading.Thread(target=submit, args=(client2, "B(丙)", _en_entry(ids["丙"])))
    t1.start(); t2.start(); t1.join(10); t2.join(10)

    results.sort()
    print("\n回包先后:")
    for i, (_ts, tag, code, body) in enumerate(results, 1):
        print(f"  #{i} {tag} -> HTTP {code} {str(body)[:80]}")

    codes = sorted(r[2] for r in results)
    assert codes == [200, 409], f"应一笔 200 一笔 409，实际 {codes}"
    loser = [r for r in results if r[2] == 409][0]
    assert "已确认" in loser[3]["detail"]

    # 只入账一份实录；缺班留痕恰好一条（并发下不多记）
    actuals = client.get(f"/conferences/{cid}/actuals").json()
    assert len(actuals) == 1 and actuals[0]["slot"] == 1
    assert actuals[0]["missing_channels"] == ["de"]
    viols = client.get(f"/conferences/{cid}/violations").json()
    shortfalls = [v for v in viols if v["code"] == "shortfall"]
    assert len(shortfalls) == 1 and shortfalls[0]["slot"] == 1

    # 排班与总览一致：第 1 节 de 缺班
    plan = client.get(f"/conferences/{cid}/plan").json()
    assert plan[0]["missing_channels"] == ["de"]
    status = client.get(f"/conferences/{cid}/status").json()
    assert status["confirmed_slots"] == [1]
    assert status["shortfalls"] == [{"slot": 1, "missing_channels": ["de"]}]


def test_resubmit_same_payload_after_success_is_409(client):
    """已确认后原样重交：409 且状态不变（幂等安全）。"""
    cid, ids = _create_small(client)
    body = _en_entry(ids["甲"])
    r = client.post(f"/conferences/{cid}/sessions/1/actual", json=body)
    assert r.status_code == 200, r.text
    r = client.post(f"/conferences/{cid}/sessions/1/actual", json=body)
    assert r.status_code == 409
    assert len(client.get(f"/conferences/{cid}/actuals").json()) == 1
    shortfalls = [v for v in client.get(f"/conferences/{cid}/violations").json()
                  if v["code"] == "shortfall"]
    assert len(shortfalls) == 1


def _install_build_plans_gate(monkeypatch):
    """给 build_plans 装闸门：首次调用阻塞，直到测试放行（模拟续排计算耗时）。"""
    import app.main as main_mod

    orig = main_mod.build_plans
    entered = threading.Event()
    release = threading.Event()
    fired = []

    def gated(*a, **k):
        if not fired:
            fired.append(True)
            entered.set()
            assert release.wait(timeout=10), "测试未及时放行续排计算"
        return orig(*a, **k)

    monkeypatch.setattr(main_mod, "build_plans", gated)
    return entered, release


def _run_replan_in_thread(app, cid):
    import app.main as main_mod  # noqa: F401
    client2 = TestClient(app)
    box = {}

    def run():
        box["resp"] = client2.post(f"/conferences/{cid}/plan")

    t = threading.Thread(target=run)
    t.start()
    return t, box


def test_replan_must_not_overwrite_newer_actual(client, monkeypatch):
    """手动续排算完时已有新实录：旧结果不得覆盖生效排班。"""
    import app.main as main_mod

    cid = create_demo(client)
    plan1 = client.get(f"/conferences/{cid}/plan").json()[0]
    # 只确认前两路（en/fr），de 临场缺班 —— 与续排启动时的旧计划明显不同
    body = {"entries": [
        {"interpreter_id": a["interpreter_id"], "source": a["source"],
         "channel": a["channel"]}
        for a in plan1["assignments"][:2]
    ]}

    entered, release = _install_build_plans_gate(monkeypatch)
    t, box = _run_replan_in_thread(main_mod.app, cid)
    try:
        assert entered.wait(timeout=10), "续排未进入计算"
        # 续排仍在计算（基于旧快照）时，新实录入账
        r = client.post(f"/conferences/{cid}/sessions/1/actual", json=body)
        assert r.status_code == 200, r.text
    finally:
        release.set()
    t.join(timeout=10)

    r = box["resp"]
    assert r.status_code == 200, r.text
    # 续排返回的必须是吸收了新实录的结果（发现版本变化后重算），而非旧快照
    slot1 = r.json()[0]
    assert slot1["missing_channels"] == ["de"]
    assert len(slot1["assignments"]) == 2
    # 生效排班同样是新结果：旧结果没有覆盖上来
    plan = client.get(f"/conferences/{cid}/plan").json()
    assert plan[0]["missing_channels"] == ["de"]
    assert len(plan[0]["assignments"]) == 2
    # 总览的确认节次/缺班与同次发布的排班相符
    st = client.get(f"/conferences/{cid}/status").json()
    assert st["confirmed_slots"] == [1]
    assert st["plans"][0]["missing_channels"] == ["de"]
    assert {"slot": 1, "missing_channels": ["de"]} in st["shortfalls"]


def test_reads_and_other_conference_progress_during_replan(client, monkeypatch):
    """续排进行期间：本场排班/总览可查，别场照常确认实录。"""
    import app.main as main_mod

    cid = create_demo(client)
    cid2 = create_demo(client)  # 别场
    entered, release = _install_build_plans_gate(monkeypatch)
    t, box = _run_replan_in_thread(main_mod.app, cid)
    try:
        assert entered.wait(timeout=10), "续排未进入计算"
        # 本场排班、总览照常可查（不被续排阻塞）
        assert client.get(f"/conferences/{cid}/plan").status_code == 200
        assert client.get(f"/conferences/{cid}/status").status_code == 200
        # 别场照常确认实录
        plan1 = client.get(f"/conferences/{cid2}/plan").json()[0]
        body = {"entries": [
            {"interpreter_id": a["interpreter_id"], "source": a["source"],
             "channel": a["channel"]}
            for a in plan1["assignments"]
        ]}
        r = client.post(f"/conferences/{cid2}/sessions/1/actual", json=body)
        assert r.status_code == 200, r.text
        assert client.get(f"/conferences/{cid2}/actuals").json()[0]["slot"] == 1
    finally:
        release.set()
    t.join(timeout=10)
    assert box["resp"].status_code == 200, box["resp"].text


def test_write_failure_rolls_back_and_retry_succeeds(client, monkeypatch):
    """写入失败：实录/缺班/续排整体回滚保留原结果；故障解除后原样重交成功。"""
    import app.db as db_mod

    cid, ids = _create_small(client)
    plan_before = client.get(f"/conferences/{cid}/plan").json()
    body = _en_entry(ids["甲"])

    # 模拟续排落库时存储故障（upsert_plan 抛错）
    orig_upsert = db_mod.upsert_plan
    fail = {"on": True}

    def flaky_upsert(conn, cid_, slot, plan):
        if fail["on"]:
            raise sqlite3.OperationalError("simulated storage failure")
        return orig_upsert(conn, cid_, slot, plan)

    monkeypatch.setattr(db_mod, "upsert_plan", flaky_upsert)

    r = client.post(f"/conferences/{cid}/sessions/1/actual", json=body)
    assert r.status_code == 503, r.text
    assert "重交" in r.json()["detail"]

    # 整体回滚：实录没占节次、缺班没留痕、排班保持原结果
    assert client.get(f"/conferences/{cid}/actuals").json() == []
    assert client.get(f"/conferences/{cid}/violations").json() == []
    assert client.get(f"/conferences/{cid}/plan").json() == plan_before

    # 故障解除后原样重交：成功且只生效一次
    fail["on"] = False
    r = client.post(f"/conferences/{cid}/sessions/1/actual", json=body)
    assert r.status_code == 200, r.text
    assert r.json()["missing_channels"] == ["de"]
    actuals = client.get(f"/conferences/{cid}/actuals").json()
    assert len(actuals) == 1
    shortfalls = [v for v in client.get(f"/conferences/{cid}/violations").json()
                  if v["code"] == "shortfall"]
    assert len(shortfalls) == 1
    # 续排已基于实录生效：第 2 节 de 可经 en 串译排齐
    plan2 = client.get(f"/conferences/{cid}/plan").json()[1]
    assert plan2["feasible"] is True and plan2["relay_channels"] == ["de"]
