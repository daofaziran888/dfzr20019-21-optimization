"""失败投递历史查询与重试交接。

设计要点：
- 失败历史以「目标平台 + 批次编号 + 尝试序号」唯一归档，同编号批次在不同目标、
  不同尝试下各自独立，不会互相串档。
- 列表采用键集翻页（失败时刻 + 记录 id 游标），按时间升序穿透任意深度的历史，
  不再受「最近 100 条」限制；翻页期间有新失败写入也不会跳过或重复旧记录。
- 重试转交以失败记录为单位生成稳定待办号：重复提交返回同一待办，原投递已成功
  办结时拒绝再产生补发。
- 待办按「目标平台 + 名额窗口」计数占用名额，名额不足时排队；所有写操作在
  BEGIN IMMEDIATE 事务内串行判定，并发申请的结果明确可查。
"""
from __future__ import annotations

import base64
import json
import os
import sqlite3
import time
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, ConfigDict, Field

router = APIRouter(prefix="/api/dispatch", tags=["失败重试"])

DEFAULT_WINDOW = "今晚"
TICKET_STATES = ("占额", "排队", "办理中", "已办结")
GRANTED_STATES = ("占额", "办理中", "已办结")


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class FailureIn(_Strict):
    target: str = Field(min_length=1, max_length=100)
    batch: str = Field(min_length=1, max_length=100)
    reason: str = Field(min_length=1, max_length=500)
    reference: str | None = Field(default=None, max_length=100)
    attempt: int | None = Field(default=None, ge=1)
    failed_at: str | float | None = None


class RetryIn(_Strict):
    slot_window: str | None = Field(default=None, min_length=1, max_length=100)


class QuotaIn(_Strict):
    quota_limit: int = Field(ge=0)
    slot_window: str | None = Field(default=None, min_length=1, max_length=100)


class AcceptIn(_Strict):
    worker: str = Field(min_length=1, max_length=100)


class CompleteIn(_Strict):
    token: str = Field(min_length=1, max_length=100)


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA foreign_keys=ON")
        # 与 dispatch_feature 的投递表保持同一结构，便于核验原投递是否已成功。
        conn.execute(
            "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS delivery_failures (
                id INTEGER PRIMARY KEY,
                target TEXT NOT NULL,
                batch TEXT NOT NULL,
                attempt INTEGER NOT NULL,
                reference TEXT,
                reason TEXT NOT NULL,
                failed_at REAL NOT NULL,
                created_at REAL NOT NULL,
                UNIQUE(target, batch, attempt)
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_failures_target_batch ON delivery_failures(target, batch)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_failures_failed_at ON delivery_failures(failed_at, id)"
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS retry_tickets (
                id INTEGER PRIMARY KEY,
                ticket_no TEXT UNIQUE NOT NULL,
                failure_id INTEGER UNIQUE NOT NULL,
                target TEXT NOT NULL,
                batch TEXT NOT NULL,
                attempt INTEGER NOT NULL,
                slot_window TEXT NOT NULL,
                state TEXT NOT NULL,
                worker TEXT,
                token TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_tickets_target_window ON retry_tickets(target, slot_window, state)"
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS retry_quota (
                target TEXT NOT NULL,
                slot_window TEXT NOT NULL,
                quota_limit INTEGER NOT NULL CHECK(quota_limit >= 0),
                updated_at REAL NOT NULL,
                PRIMARY KEY(target, slot_window)
            )
            """
        )
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def parse_time(value: str | float | int | None) -> float:
    """接受 epoch 数字或 ISO-8601 字符串，统一转成 epoch 秒。"""
    if value is None:
        return time.time()
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    try:
        return float(text)
    except ValueError:
        pass
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=f"无法识别的时刻：{value}") from exc


def encode_cursor(failed_at: float, row_id: int) -> str:
    raw = json.dumps([failed_at, row_id], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode()


def decode_cursor(cursor: str) -> tuple[float, int]:
    try:
        failed_at, row_id = json.loads(base64.urlsafe_b64decode(cursor.encode()))
        return float(failed_at), int(row_id)
    except (ValueError, TypeError, json.JSONDecodeError) as exc:
        raise HTTPException(status_code=422, detail="翻页游标无效") from exc


def failure_public(row: sqlite3.Row, ticket_id: Any = None) -> dict[str, Any]:
    return {
        "id": row["id"],
        "目标平台": row["target"],
        "批次编号": row["batch"],
        "尝试序号": row["attempt"],
        "关联投递编号": row["reference"],
        "失败原因": row["reason"],
        "失败时刻": row["failed_at"],
        "已转交": ticket_id is not None,
        "重试待办号": ticket_id,
    }


def ticket_public(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "id": row["id"],
        "待办号": row["ticket_no"],
        "失败记录": row["failure_id"],
        "目标平台": row["target"],
        "批次编号": row["batch"],
        "尝试序号": row["attempt"],
        "名额窗口": row["slot_window"],
        "状态": row["state"],
        "受理人": row["worker"],
        "创建时刻": row["created_at"],
        "更新时刻": row["updated_at"],
    }


@router.post("/failures", status_code=201)
def register_failure(item: FailureIn) -> dict[str, Any]:
    """登记一条失败历史；同目标同批次的尝试序号自动递增。"""
    failed_at = parse_time(item.failed_at)
    with database() as conn:
        if item.attempt is None:
            row = conn.execute(
                "SELECT COALESCE(MAX(attempt), 0) + 1 AS next_attempt "
                "FROM delivery_failures WHERE target=? AND batch=?",
                (item.target, item.batch),
            ).fetchone()
            attempt = row["next_attempt"]
        else:
            attempt = item.attempt
            duplicate = conn.execute(
                "SELECT id FROM delivery_failures WHERE target=? AND batch=? AND attempt=?",
                (item.target, item.batch, attempt),
            ).fetchone()
            if duplicate is not None:
                raise HTTPException(status_code=409, detail="该目标与批次的本次尝试失败已登记")
        if item.reference is not None:
            delivery = conn.execute(
                "SELECT id, done FROM deliveries WHERE reference=?", (item.reference,)
            ).fetchone()
            if delivery is None:
                raise HTTPException(status_code=404, detail="关联的原投递不存在，无法登记失败历史")
            if delivery["done"]:
                raise HTTPException(status_code=409, detail="该投递已成功办结，不得再登记失败")
        cursor = conn.execute(
            "INSERT INTO delivery_failures(target, batch, attempt, reference, reason, failed_at, created_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?)",
            (item.target, item.batch, attempt, item.reference, item.reason, failed_at, time.time()),
        )
        row = conn.execute(
            "SELECT * FROM delivery_failures WHERE id=?", (cursor.lastrowid,)
        ).fetchone()
        return failure_public(row)


@router.get("/failures")
def list_failures(
    target: str | None = None,
    batch: str | None = None,
    failed_after: str | None = None,
    failed_before: str | None = None,
    unhandled_only: bool = True,
    cursor: str | None = None,
    limit: int = 50,
) -> dict[str, Any]:
    """按目标、批次、失败时刻窗口筛选失败历史，键集翻页按失败时刻升序遍历。"""
    if not 1 <= limit <= 200:
        raise HTTPException(status_code=422, detail="limit 必须在 1 到 200 之间")
    clauses: list[str] = []
    params: list[Any] = []
    if target and target.strip():
        clauses.append("f.target=?")
        params.append(target.strip())
    if batch and batch.strip():
        clauses.append("f.batch=?")
        params.append(batch.strip())
    if failed_after is not None:
        clauses.append("f.failed_at>=?")
        params.append(parse_time(failed_after))
    if failed_before is not None:
        clauses.append("f.failed_at<=?")
        params.append(parse_time(failed_before))
    if unhandled_only:
        clauses.append(
            "NOT EXISTS (SELECT 1 FROM retry_tickets t WHERE t.failure_id=f.id)"
        )
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    with database() as conn:
        total = conn.execute(
            f"SELECT COUNT(*) AS n FROM delivery_failures f {where}", params
        ).fetchone()["n"]
        if cursor:
            cursor_at, cursor_id = decode_cursor(cursor)
            where += (" AND " if where else "WHERE ") + "(f.failed_at, f.id) > (?, ?)"
            params.extend([cursor_at, cursor_id])
        rows = conn.execute(
            f"""
            SELECT f.*,
                   (SELECT t.id FROM retry_tickets t WHERE t.failure_id=f.id) AS ticket_id
            FROM delivery_failures f
            {where}
            ORDER BY f.failed_at ASC, f.id ASC
            LIMIT ?
            """,
            params + [limit],
        ).fetchall()
        items = [failure_public(row, row["ticket_id"]) for row in rows]
        next_cursor = (
            encode_cursor(rows[-1]["failed_at"], rows[-1]["id"])
            if len(rows) == limit
            else None
        )
        return {
            "items": items,
            "total": total,
            "limit": limit,
            "next_cursor": next_cursor,
        }


@router.get("/failures/{failure_id}")
def get_failure(failure_id: int) -> dict[str, Any]:
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM delivery_failures WHERE id=?", (failure_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="失败记录不存在或已归档")
        ticket_id = conn.execute(
            "SELECT id FROM retry_tickets WHERE failure_id=?", (failure_id,)
        ).fetchone()
        return failure_public(row, ticket_id["id"] if ticket_id else None)


@router.post("/failures/{failure_id}/retry")
def handoff_to_retry(failure_id: int, item: RetryIn | None = None) -> dict[str, Any]:
    """把一笔失败记录转交重试队列；重复提交保持同一待办号。"""
    window = (item.slot_window if item and item.slot_window else DEFAULT_WINDOW)
    with database() as conn:
        failure = conn.execute(
            "SELECT * FROM delivery_failures WHERE id=?", (failure_id,)
        ).fetchone()
        if failure is None:
            raise HTTPException(status_code=404, detail="失败记录不存在或已归档")
        existing = conn.execute(
            "SELECT * FROM retry_tickets WHERE failure_id=?", (failure_id,)
        ).fetchone()
        if existing is not None:
            return ticket_public(existing)
        if failure["reference"] is not None:
            delivery = conn.execute(
                "SELECT done FROM deliveries WHERE reference=?", (failure["reference"],)
            ).fetchone()
            if delivery is not None and delivery["done"]:
                raise HTTPException(status_code=409, detail="原投递已成功办结，不得产生新的补发")
        quota = conn.execute(
            "SELECT quota_limit FROM retry_quota WHERE target=? AND slot_window=?",
            (failure["target"], window),
        ).fetchone()
        granted = conn.execute(
            "SELECT COUNT(*) AS n FROM retry_tickets "
            "WHERE target=? AND slot_window=? AND state IN (?, ?, ?)",
            (failure["target"], window, *GRANTED_STATES),
        ).fetchone()["n"]
        state = (
            "占额"
            if quota is not None and granted < quota["quota_limit"]
            else "排队"
        )
        ticket_no = f"RT-{failure['target']}-{failure['batch']}-A{failure['attempt']}"
        now = time.time()
        cursor = conn.execute(
            "INSERT INTO retry_tickets(ticket_no, failure_id, target, batch, attempt,"
            " slot_window, state, worker, token, created_at, updated_at)"
            " VALUES (?, ?, ?, ?, ?, ?, ?, NULL, NULL, ?, ?)",
            (
                ticket_no,
                failure_id,
                failure["target"],
                failure["batch"],
                failure["attempt"],
                window,
                state,
                now,
                now,
            ),
        )
        row = conn.execute(
            "SELECT * FROM retry_tickets WHERE id=?", (cursor.lastrowid,)
        ).fetchone()
        return ticket_public(row)


@router.get("/retry-tickets")
def list_retry_tickets(
    target: str | None = None,
    batch: str | None = None,
    state: str | None = None,
    cursor: int | None = None,
    limit: int = 50,
) -> dict[str, Any]:
    if not 1 <= limit <= 200:
        raise HTTPException(status_code=422, detail="limit 必须在 1 到 200 之间")
    if state is not None and state not in TICKET_STATES:
        raise HTTPException(
            status_code=422, detail=f"待办状态必须是：{'、'.join(TICKET_STATES)}"
        )
    clauses: list[str] = []
    params: list[Any] = []
    if target and target.strip():
        clauses.append("target=?")
        params.append(target.strip())
    if batch and batch.strip():
        clauses.append("batch=?")
        params.append(batch.strip())
    if state is not None:
        clauses.append("state=?")
        params.append(state)
    if cursor is not None:
        clauses.append("id>?")
        params.append(cursor)
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    with database() as conn:
        total = conn.execute(
            f"SELECT COUNT(*) AS n FROM retry_tickets {where}", params
        ).fetchone()["n"]
        rows = conn.execute(
            f"SELECT * FROM retry_tickets {where} ORDER BY id ASC LIMIT ?",
            params + [limit],
        ).fetchall()
        items = [ticket_public(row) for row in rows]
        return {
            "items": items,
            "total": total,
            "limit": limit,
            "next_cursor": rows[-1]["id"] if len(rows) == limit else None,
        }


@router.get("/retry-tickets/{ticket_id}")
def get_retry_ticket(ticket_id: int) -> dict[str, Any]:
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM retry_tickets WHERE id=?", (ticket_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="重试待办不存在或已归档")
        return ticket_public(row)


@router.post("/retry-tickets/{ticket_id}/accept")
def accept_retry_ticket(ticket_id: int, item: AcceptIn) -> dict[str, Any]:
    """交接单受理：待办进入办理中并发放受理凭证，重复受理返回同一凭证。"""
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM retry_tickets WHERE id=?", (ticket_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="重试待办不存在或已归档")
        if row["state"] == "已办结":
            raise HTTPException(status_code=409, detail="该待办已办结，不能再次受理")
        if row["worker"] is not None and row["worker"] != item.worker:
            raise HTTPException(
                status_code=409, detail=f"待办已由 {row['worker']} 受理，交接单冲突"
            )
        token = row["token"] or uuid4().hex
        conn.execute(
            "UPDATE retry_tickets SET state='办理中', worker=?, token=?, updated_at=? WHERE id=?",
            (item.worker, token, time.time(), ticket_id),
        )
        updated = conn.execute(
            "SELECT * FROM retry_tickets WHERE id=?", (ticket_id,)
        ).fetchone()
        result = ticket_public(updated)
        result["token"] = token
        return result


@router.post("/retry-tickets/{ticket_id}/complete")
def complete_retry_ticket(ticket_id: int, item: CompleteIn) -> dict[str, Any]:
    """凭受理凭证办结；各待办独立办结，互不影响名额。"""
    with database() as conn:
        row = conn.execute(
            "SELECT * FROM retry_tickets WHERE id=?", (ticket_id,)
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="重试待办不存在或已归档")
        if row["state"] == "已办结":
            raise HTTPException(status_code=409, detail="该待办已办结")
        if row["token"] != item.token:
            raise HTTPException(status_code=409, detail="交接凭证不符，受理后才能办结")
        conn.execute(
            "UPDATE retry_tickets SET state='已办结', updated_at=? WHERE id=?",
            (time.time(), ticket_id),
        )
        updated = conn.execute(
            "SELECT * FROM retry_tickets WHERE id=?", (ticket_id,)
        ).fetchone()
        return ticket_public(updated)


def _quota_status(conn: sqlite3.Connection, target: str, window: str) -> dict[str, Any]:
    """在已打开的事务连接上汇报名额，供路由复用，避免嵌套事务锁库。"""
    quota = conn.execute(
        "SELECT quota_limit FROM retry_quota WHERE target=? AND slot_window=?",
        (target, window),
    ).fetchone()
    counts = {
        row["state"]: row["n"]
        for row in conn.execute(
            "SELECT state, COUNT(*) AS n FROM retry_tickets"
            " WHERE target=? AND slot_window=? GROUP BY state",
            (target, window),
        )
    }
    granted = sum(counts.get(state, 0) for state in GRANTED_STATES)
    limit = quota["quota_limit"] if quota is not None else None
    return {
        "目标平台": target,
        "名额窗口": window,
        "名额上限": limit,
        "占额数": counts.get("占额", 0),
        "排队数": counts.get("排队", 0),
        "办理中数": counts.get("办理中", 0),
        "已办结数": counts.get("已办结", 0),
        "剩余名额": None if limit is None else max(0, limit - granted),
    }


@router.put("/retry-quota/{target}")
def configure_quota(target: str, item: QuotaIn) -> dict[str, Any]:
    """设置某目标在一个名额窗口内可补发的上限（交接单）。"""
    window = item.slot_window or DEFAULT_WINDOW
    with database() as conn:
        conn.execute(
            "INSERT INTO retry_quota(target, slot_window, quota_limit, updated_at)"
            " VALUES (?, ?, ?, ?)"
            " ON CONFLICT(target, slot_window) DO UPDATE SET quota_limit=excluded.quota_limit,"
            " updated_at=excluded.updated_at",
            (target, window, item.quota_limit, time.time()),
        )
        return _quota_status(conn, target, window)


@router.get("/retry-quota/{target}")
def quota_status(target: str, slot_window: str | None = None) -> dict[str, Any]:
    """汇报名额上限、各状态待办数与剩余名额，便于接班人判断占额还是排队。"""
    window = slot_window or DEFAULT_WINDOW
    with database() as conn:
        return _quota_status(conn, target, window)
