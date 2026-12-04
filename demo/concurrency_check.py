"""并发与一致性实况核查：对运行中的服务验证实录确认的并发语义。

用法: BASE_URL=http://127.0.0.1:8000 python demo/concurrency_check.py

场景:
  A. 两位协调员同时交同一节实录（内容不同但都合法）:
     记录回包先后，应一笔 200 一笔 409；实录与缺班留痕各恰好一条。
  B. 同一节重复原样重交（已确认后）: 应 409，状态不变。
  C. 手动续排与实录确认交错连发: 每节都并发 POST /plan 与 POST actual，
     不应出现 5xx；最终总览的确认节次/缺班与已发布排班一致。
"""
import os
import sys
import threading
import time

import httpx

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000")

CONF = {
    "name": "并发核查会",
    "sessions": [
        {"source": "zh", "targets": ["en", "de"]},
        {"source": "zh", "targets": ["en", "de"]},
        {"source": "zh", "targets": ["en", "de"]},
    ],
    "interpreters": [
        {"name": "甲", "directions": [{"source": "zh", "target": "en"}]},
        {"name": "乙", "directions": [{"source": "en", "target": "de"}]},
        {"name": "丙", "directions": [{"source": "zh", "target": "en"}]},
    ],
}

failures = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    if not ok:
        failures.append(name)


def banner(t: str) -> None:
    print("\n" + "=" * 72 + f"\n{t}\n" + "=" * 72)


def main() -> int:
    c = httpx.Client(base_url=BASE, timeout=15)

    banner("A) 两位协调员同时交同一节实录（记录回包先后）")
    r = c.post("/conferences", json=CONF)
    r.raise_for_status()
    cid = r.json()["id"]
    ids = {p["name"]: p["id"] for p in r.json()["interpreters"]}
    print(f"会议 id={cid} 译员={ids}")

    pa = {"entries": [{"interpreter_id": ids["甲"], "source": "zh", "channel": "en"}]}
    pb = {"entries": [{"interpreter_id": ids["丙"], "source": "zh", "channel": "en"}]}
    barrier = threading.Barrier(2)
    results = []

    def submit(tag, body):
        barrier.wait()
        t0 = time.monotonic()
        resp = c.post(f"/conferences/{cid}/sessions/1/actual", json=body)
        results.append((time.monotonic(), tag, resp.status_code,
                        time.monotonic() - t0, resp.text[:120]))

    ts = [threading.Thread(target=submit, args=(t, p))
          for t, p in (("A(甲)", pa), ("B(丙)", pb))]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    results.sort()
    print("回包先后:")
    for i, (_ts, tag, code, dt, body) in enumerate(results, 1):
        print(f"  #{i} {tag} -> HTTP {code}  耗时 {dt*1000:.0f}ms  {body}")

    codes = sorted(r[2] for r in results)
    check("一笔 200 一笔 409（无 500）", codes == [200, 409], f"实际 {codes}")
    actuals = c.get(f"/conferences/{cid}/actuals").json()
    check("实录恰好入账一条", len(actuals) == 1, f"实际 {len(actuals)} 条")
    shortfalls = [v for v in c.get(f"/conferences/{cid}/violations").json()
                  if v["code"] == "shortfall"]
    check("缺班留痕恰好一条", len(shortfalls) == 1, f"实际 {len(shortfalls)} 条")

    banner("B) 同一节原样重交（已确认后）")
    r = c.post(f"/conferences/{cid}/sessions/1/actual", json=pa)
    check("重交回 409", r.status_code == 409, f"实际 {r.status_code}")
    check("实录仍只有一条", len(c.get(f"/conferences/{cid}/actuals").json()) == 1)

    banner("C) 手动续排与实录确认交错连发（不应 5xx，最终一致）")
    plan = c.get(f"/conferences/{cid}/plan").json()
    interleave_codes = []
    for slot in (2, 3):
        entries = {"entries": [
            {"interpreter_id": a["interpreter_id"], "source": a["source"],
             "channel": a["channel"]}
            for a in plan[slot - 1]["assignments"]
        ]}
        # 第 2 节只交 en 一路，制造缺班，验证缺班与续排一起生效
        if slot == 2:
            entries = {"entries": [
                {"interpreter_id": ids["甲"], "source": "zh", "channel": "en"}]}
        barrier = threading.Barrier(2)
        box = {}

        def fire_replan():
            barrier.wait()
            box["replan"] = c.post(f"/conferences/{cid}/plan")

        def fire_actual():
            barrier.wait()
            box["actual"] = c.post(f"/conferences/{cid}/sessions/{slot}/actual",
                                   json=entries)

        t1 = threading.Thread(target=fire_replan)
        t2 = threading.Thread(target=fire_actual)
        t1.start(); t2.start(); t1.join(); t2.join()
        pair = (box["replan"].status_code, box["actual"].status_code)
        interleave_codes.append(pair)
        print(f"  第{slot}节交错: 续排 HTTP {pair[0]} / 实录 HTTP {pair[1]}")
        plan = c.get(f"/conferences/{cid}/plan").json()  # 下一节以最新排班为稿

    check("交错请求无 5xx",
          all(all(c < 500 for c in pair) for pair in interleave_codes),
          f"实际 {interleave_codes}")
    check("交错请求均成功（200）",
          all(all(c == 200 for c in pair) for pair in interleave_codes),
          f"实际 {interleave_codes}")

    st = c.get(f"/conferences/{cid}/status").json()
    plan = c.get(f"/conferences/{cid}/plan").json()
    check("总览确认节次 = [1, 2, 3]", st["confirmed_slots"] == [1, 2, 3],
          f"实际 {st['confirmed_slots']}")
    plan_missing = {p["slot"]: p["missing_channels"] for p in plan if p["missing_channels"]}
    status_missing = {s["slot"]: s["missing_channels"] for s in st["shortfalls"]}
    check("总览缺班与已发布排班一致", plan_missing == status_missing,
          f"排班 {plan_missing} / 总览 {status_missing}")
    shortfalls = [v for v in c.get(f"/conferences/{cid}/violations").json()
                  if v["code"] == "shortfall"]
    check("缺班留痕条数与缺班节次一致",
          sorted(v["slot"] for v in shortfalls) == sorted(plan_missing),
          f"留痕节次 {sorted(v['slot'] for v in shortfalls)} / 缺班节次 {sorted(plan_missing)}")

    print("\n" + ("全部通过。" if not failures else f"存在失败项: {failures}"))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
