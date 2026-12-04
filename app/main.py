"""FastAPI 路由：会议录入、排班、实录确认、违规与状态查询。

并发与一致性约定：
- 每场会议一把锁（`_conf_lock`）：同一会议的实录确认串行执行，
  两位协调员同时交同一节时，先入账者生效，后到者在事务内复查时发现
  节次已被确认，回 409（不再出现 500，也不会重复记缺班）。
- 实录确认是原子事务：实录、由它产生的缺班提示（shortfall）与整份续排
  在同一个事务里提交——要么一起生效，要么整体回滚保留原结果；
  写入失败回 503，故障解除后可原样重交（此前什么都没写入）。
- 手动续排（POST /plan）采用乐观并发：先按当前实录快照计算，落库前
  在同一事务里复查实录版本号；若期间已有新实录入账，则丢弃旧结果按
  最新实录重算，绝不用过期结果覆盖生效排班。
- 查询接口（GET plan / status / actuals / violations）不加锁、不落库，
  在只读快照事务里一次取齐，总览的确认节次与缺班始终与同次发布的
  排班一致；续排/确认进行期间查询照常可用，别场会议互不影响。
"""
from __future__ import annotations

import json
import sqlite3
import threading
from typing import Optional

from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException
from fastapi.responses import RedirectResponse

from . import db
from .models import (
    MAX_INTERPRETERS,
    MAX_SESSIONS,
    ActualIn,
    ActualOut,
    Assignment,
    ConferenceIn,
    ConferenceOut,
    SessionPlan,
    ViolationOut,
)
from .scheduler import (
    Assignment as EngineAssignment,
    Interp,
    WorkState,
    build_plans,
    validate_actual,
)

@asynccontextmanager
async def lifespan(app: FastAPI):
    conn = db.connect()
    db.init_db(conn)
    conn.close()
    yield


app = FastAPI(
    title="同传轮休排班 API",
    version="1.0.0",
    lifespan=lifespan,
    description=(
        "录入至多 5 节议程（发言语种 + 听众所需语种）与至多 6 名译员的听译方向，"
        "自动排班：每路最多两次翻译（最多一次串译）、每人每节一路、连译两节休一节。"
        "支持节末实录确认、违规退回、按实录续排与缺班提示。"
        "实录确认原子生效：实录、缺班提示与整份续排同事务提交；"
        "同节并发确认只收先入账的一份，另一份回 409。"
    ),
)


def get_conn() -> sqlite3.Connection:
    conn = db.connect()
    try:
        yield conn
    finally:
        conn.close()


@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse("/docs")


# ---------- 每场会议一把锁：同会实录确认串行，别场互不影响 ----------

_LOCKS_GUARD = threading.Lock()
_CONF_LOCKS: dict[int, threading.Lock] = {}


def _conf_lock(cid: int) -> threading.Lock:
    with _LOCKS_GUARD:
        lock = _CONF_LOCKS.get(cid)
        if lock is None:
            lock = _CONF_LOCKS[cid] = threading.Lock()
        return lock


def _load_domain(conn: sqlite3.Connection, cid: int):
    conf = db.get_conference(conn, cid)
    if conf is None:
        raise HTTPException(404, f"会议 {cid} 不存在")
    rows = db.get_sessions(conn, cid)
    sessions = [
        {
            "slot": r["slot"],
            "title": r["title"],
            "source": r["source"],
            "targets": json.loads(r["targets_json"]),
        }
        for r in rows
    ]
    interp_rows = db.get_interpreters(conn, cid)
    interpreters = [
        Interp(id=r["id"], name=r["name"],
               directions=frozenset(db.get_directions(conn, r["id"])))
        for r in interp_rows
    ]
    return conf, sessions, interpreters


def _actuals_map(rows) -> dict[int, list[EngineAssignment]]:
    """数据库实录行 -> 引擎用的 {slot: [Assignment, ...]}。"""
    actuals: dict[int, list[EngineAssignment]] = {}
    for r in rows:
        actuals[r["slot"]] = [
            EngineAssignment(
                interpreter_id=e["interpreter_id"],
                source=e["source"],
                channel=e["channel"],
                hops=e["hops"],
            )
            for e in json.loads(r["entries_json"])
        ]
    return actuals


def _compute_plans(conn: sqlite3.Connection, cid: int,
                   sessions: list[dict], interpreters: list[Interp]) -> list[dict]:
    """按当前已确认实录（含本事务内未提交的新实录）计算整份排班，不落库。"""
    actuals = _actuals_map(db.list_actuals(conn, cid))
    return build_plans(sessions, interpreters, actuals)


def _persist_plans(conn: sqlite3.Connection, cid: int, plans: list[dict]) -> None:
    """把整份排班写入 plans 表（不提交；调用方负责事务）。"""
    for p in plans:
        db.upsert_plan(conn, cid, p["slot"], p)


def _stored_or_computed_plans(conn: sqlite3.Connection, cid: int,
                              sessions: list[dict],
                              interpreters: list[Interp]) -> list[dict]:
    """优先返回已发布（落库）的排班；没有则按当前实录临时计算（不落库）。"""
    rows = db.get_plans(conn, cid)
    if rows:
        return [json.loads(r["plan_json"]) for r in rows]
    return _compute_plans(conn, cid, sessions, interpreters)


def _storage_error(exc: sqlite3.Error) -> HTTPException:
    return HTTPException(
        503,
        f"写入失败，已保留原结果，故障解除后可原样重交（{type(exc).__name__}: {exc}）",
    )


# ---------------- conference ----------------

@app.post("/conferences", response_model=ConferenceOut, status_code=201,
          tags=["会议"])
def create_conference(payload: ConferenceIn, conn=Depends(get_conn)):
    if len(payload.sessions) > MAX_SESSIONS:
        raise HTTPException(422, f"议程最多 {MAX_SESSIONS} 节")
    if len(payload.interpreters) > MAX_INTERPRETERS:
        raise HTTPException(422, f"译员最多 {MAX_INTERPRETERS} 名")
    config = payload.model_dump()
    cid = db.create_conference(
        conn, payload.name, config,
        [s.model_dump() for s in payload.sessions],
        [i.model_dump() for i in payload.interpreters],
    )
    conf, sessions, interpreters = _load_domain(conn, cid)
    plans = _compute_plans(conn, cid, sessions, interpreters)
    try:
        with db.transaction(conn):
            _persist_plans(conn, cid, plans)
    except sqlite3.Error as exc:
        raise _storage_error(exc)
    return _conference_out(conf, interpreters)


@app.get("/conferences", tags=["会议"])
def list_conferences(conn=Depends(get_conn)):
    out = []
    for r in db.list_conferences(conn):
        cfg = json.loads(r["config_json"])
        out.append({"id": r["id"], "name": r["name"],
                    "session_count": len(cfg["sessions"]),
                    "interpreter_count": len(cfg["interpreters"]),
                    "created_at": r["created_at"]})
    return out


@app.get("/conferences/{cid}", response_model=ConferenceOut, tags=["会议"])
def get_conference(cid: int, conn=Depends(get_conn)):
    conf, _s, interpreters = _load_domain(conn, cid)
    return _conference_out(conf, interpreters)


def _conference_out(conf: sqlite3.Row, interpreters: list[Interp]) -> dict:
    cfg = json.loads(conf["config_json"])
    return {
        "id": conf["id"],
        "name": conf["name"],
        "sessions": cfg["sessions"],
        "interpreters": [
            {"id": p.id, "name": p.name,
             "directions": [{"source": s, "target": t} for s, t in sorted(p.directions)]}
            for p in interpreters
        ],
        "created_at": conf["created_at"],
    }


# ---------------- plan ----------------

class _PlansStale(Exception):
    """落库前发现已有新实录入账：本次计算结果过期，不得覆盖生效排班。"""


_REPLAN_MAX_ATTEMPTS = 3


@app.post("/conferences/{cid}/plan", response_model=list[SessionPlan],
          tags=["排班"])
def replan(cid: int, conn=Depends(get_conn)):
    """按最新实录重新续排（乐观并发：过期结果绝不覆盖生效排班）。"""
    _conf, sessions, interpreters = _load_domain(conn, cid)
    for _attempt in range(_REPLAN_MAX_ATTEMPTS):
        # 1) 一致性快照：实录版本号 + 实录内容
        with db.transaction(conn, immediate=False):
            version = db.count_actuals(conn, cid)
            actuals = _actuals_map(db.list_actuals(conn, cid))
        # 2) 事务外计算（纯函数，不阻塞其他读写）
        plans = build_plans(sessions, interpreters, actuals)
        # 3) 落库前复查版本：期间若有新实录入账，丢弃旧结果重算
        try:
            with db.transaction(conn):
                if db.count_actuals(conn, cid) != version:
                    raise _PlansStale
                _persist_plans(conn, cid, plans)
            return plans
        except _PlansStale:
            continue
        except sqlite3.Error as exc:
            raise _storage_error(exc)
    # 极端交错下多次未赢：直接返回当前已发布排班（与最新实录一致）
    return _stored_or_computed_plans(conn, cid, sessions, interpreters)


@app.get("/conferences/{cid}/plan", response_model=list[SessionPlan],
         tags=["排班"])
def get_plan(cid: int, conn=Depends(get_conn)):
    _conf, sessions, interpreters = _load_domain(conn, cid)
    with db.transaction(conn, immediate=False):
        return _stored_or_computed_plans(conn, cid, sessions, interpreters)


# ---------------- actuals ----------------

def _state_before_slot(interpreters: list[Interp],
                       actual_entries: dict[int, list[EngineAssignment]],
                       slot: int) -> WorkState:
    """按已确认实录推进到 slot 之前的译员连译状态。"""
    state = WorkState()
    for s in range(1, slot):
        working = {a.interpreter_id for a in actual_entries.get(s, [])}
        state = state.advance(s, working)
    return state


@app.post("/conferences/{cid}/sessions/{slot}/actual",
          response_model=ActualOut, tags=["实录确认"])
def confirm_actual(cid: int, slot: int, payload: ActualIn,
                   conn=Depends(get_conn)):
    # 同会串行：两位协调员同时交同一节时，后到者等先交者落账后再判定
    with _conf_lock(cid):
        _conf, sessions, interpreters = _load_domain(conn, cid)
        slot_map = {s["slot"]: s for s in sessions}
        if slot not in slot_map:
            raise HTTPException(404, f"节次 {slot} 不存在（共 {len(sessions)} 节）")

        # 必须按节次顺序确认
        for s in range(1, slot):
            if db.get_actual(conn, cid, s) is None:
                raise HTTPException(409, f"须先确认第 {s} 节实录后才能确认第 {slot} 节")
        if db.get_actual(conn, cid, slot) is not None:
            raise HTTPException(409, f"第 {slot} 节实录已确认，不可覆盖（出勤照旧）")

        known = _actuals_map(db.list_actuals(conn, cid))
        session = slot_map[slot]
        state = _state_before_slot(interpreters, known, slot)
        raw = [e.model_dump() for e in payload.entries]
        result = validate_actual(
            session["source"], session["targets"], raw, interpreters, state
        )

        if not result.ok:
            # 结构性违规：整体退回，不写出勤；违规逐条留痕（同事务），此前出勤照旧
            try:
                with db.transaction(conn):
                    for code, detail in result.violations:
                        db.add_violation(conn, cid, slot, code, detail, raw)
            except sqlite3.Error as exc:
                raise _storage_error(exc)
            raise HTTPException(
                422,
                {"error": "实录校验未通过，已退回且不写出勤",
                 "violations": [{"code": c, "detail": d} for c, d in result.violations]},
            )

        # 合法实录：出勤 + 缺班提示 + 整份续排，同一事务一起生效
        entries = result.entries
        by_id = {p.id: p for p in interpreters}
        entry_dicts = [a.to_dict(by_id[a.interpreter_id]) for a in entries]
        relay = sorted(a.channel for a in entries if a.relayed)

        prev_working: Optional[set[int]] = None
        if slot > 1:
            prev = known.get(slot - 1)
            if prev is not None:
                prev_working = {a.interpreter_id for a in prev}
        working = {a.interpreter_id for a in entries}
        changes = None if prev_working is None else len(working - prev_working)

        missing = result.missing
        try:
            with db.transaction(conn):
                # 事务内复查：双保险，并发下后到者在此拿到 409 而非 500
                if db.get_actual(conn, cid, slot) is not None:
                    raise HTTPException(
                        409, f"第 {slot} 节实录已确认，不可覆盖（出勤照旧）")
                if missing:
                    # 缺班留痕（提示性质，与实录同一事务，不会多记/少记）
                    db.add_violation(
                        conn, cid, slot, "shortfall",
                        f"合法实录已确认，但听众所需频道未接通：{', '.join(missing)}",
                        {"missing_channels": missing, "confirmed_entries": raw},
                    )
                db.insert_actual(conn, cid, slot, entry_dicts, relay, missing, changes)
                # 基于含本节实录的最新状态续排，整份排班随实录一起提交；
                # 后几节排不齐只是 feasible=false/缺班提示，不影响确认生效
                _persist_plans(conn, cid, _compute_plans(conn, cid, sessions, interpreters))
        except HTTPException:
            raise
        except sqlite3.IntegrityError:
            # 唯一约束兜底：同节已入账（极端并发下锁被绕过时也不报 500）
            raise HTTPException(409, f"第 {slot} 节实录已确认，不可覆盖（出勤照旧）")
        except sqlite3.Error as exc:
            # 写入失败：事务已整体回滚，原结果保留，可原样重交
            raise _storage_error(exc)

        saved = db.get_actual(conn, cid, slot)
        return {
            "id": saved["id"],
            "slot": slot,
            "entries": json.loads(saved["entries_json"]),
            "relay_channels": json.loads(saved["relay_json"]),
            "missing_channels": json.loads(saved["missing_json"]),
            "changes_from_prev": saved["changes_from_prev"],
            "confirmed_at": saved["confirmed_at"],
        }


@app.get("/conferences/{cid}/actuals", response_model=list[ActualOut],
         tags=["实录确认"])
def list_actuals(cid: int, conn=Depends(get_conn)):
    _load_domain(conn, cid)
    return [
        {
            "id": r["id"],
            "slot": r["slot"],
            "entries": json.loads(r["entries_json"]),
            "relay_channels": json.loads(r["relay_json"]),
            "missing_channels": json.loads(r["missing_json"]),
            "changes_from_prev": r["changes_from_prev"],
            "confirmed_at": r["confirmed_at"],
        }
        for r in db.list_actuals(conn, cid)
    ]


@app.get("/conferences/{cid}/violations",
         response_model=list[ViolationOut], tags=["违规"])
def get_violations(cid: int, conn=Depends(get_conn)):
    _load_domain(conn, cid)
    return [
        {
            "id": r["id"],
            "conference_id": r["conference_id"],
            "slot": r["slot"],
            "code": r["code"],
            "detail": r["detail"],
            "rejected_payload": json.loads(r["payload_json"]),
            "created_at": r["created_at"],
        }
        for r in db.list_violations(conn, cid)
    ]


@app.get("/conferences/{cid}/status", tags=["状态总览"])
def conference_status(cid: int, conn=Depends(get_conn)):
    """一页看全：排班、已确认实录、缺班、违规。

    只读快照事务一次取齐：确认节次、缺班与同时发布的排班必然相符；
    确认/续排进行期间本接口照常可查（WAL 快照读，不被写阻塞）。
    """
    _conf, sessions, interpreters = _load_domain(conn, cid)
    with db.transaction(conn, immediate=False):
        plans = _stored_or_computed_plans(conn, cid, sessions, interpreters)
        actual_slots = {r["slot"] for r in db.list_actuals(conn, cid)}
        violations = db.list_violations(conn, cid)
    shortfalls = [
        {"slot": p["slot"], "missing_channels": p["missing_channels"]}
        for p in plans if p["missing_channels"]
    ]
    return {
        "conference_id": cid,
        "total_slots": len(sessions),
        "confirmed_slots": sorted(actual_slots),
        "plans": plans,
        "shortfalls": shortfalls,
        "violation_count": len(violations),
        "violations": [
            {"slot": r["slot"], "code": r["code"], "detail": r["detail"]}
            for r in violations
        ],
    }
