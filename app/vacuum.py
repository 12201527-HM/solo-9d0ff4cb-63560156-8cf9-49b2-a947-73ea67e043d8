"""items 表的常规 VACUUM 与“旧行版本为什么还留着”排查。

值班场景：商品反复改价产生大量旧行版本，值班员需要一个常规清理入口，
并能查清旧版本为什么还留着。本模块提供：

- 用**独立维护连接**执行 ``VACUUM (VERBOSE) items``——不占用只读查询
  连接池，清理期间原有只读查询照常可用；
- 从 VERBOSE 的 INFO 汇总里解析本次**已移除 / 暂不能移除**的行版本数，
  以及**本次回收边界**（removable cutoff，即本轮 VACUUM 实际使用的
  最老 xmin）；
- 清理前记录本库**候选会话**（持有快照、可能挡住回收的会话：PID、事务
  开始时间、backend_xmin）；每次查询结果时重新核实——会话结束或换了
  事务的候选会被移出；找不到可核实的会话时给出“原因待查”，并附上
  复制槽 / 预备事务等非会话占位者数量作为排查线索；
- 同一时刻只跑一轮清理：清理期间的重复请求得到“正在清理”。
"""

from __future__ import annotations

import asyncio
import logging
import re
from contextlib import asynccontextmanager, suppress
from datetime import datetime, timezone
from typing import Any

import psycopg

logger = logging.getLogger("vacuum")

TABLE = "items"

# ---------------------------------------------------------------- SQL

# 本库候选会话：持有快照（backend_xmin）的会话，可能挡住旧行版本回收。
_CANDIDATES_SQL = """
SELECT pid, usename, application_name, client_addr::text, state,
       backend_start, xact_start, backend_xmin::text::bigint,
       left(query, 120)
  FROM pg_stat_activity
 WHERE datname = current_database()
   AND pid <> pg_backend_pid()
   AND backend_xmin IS NOT NULL
 ORDER BY backend_xmin
"""

# 非会话类“占位者”数量（复制槽 / 本库预备事务），用于“原因待查”时给出线索。
_PINNERS_SQL = """
SELECT
  (SELECT count(*) FROM pg_replication_slots
     WHERE xmin IS NOT NULL AND xmin::text::bigint <= %s) AS replication_slots,
  (SELECT count(*) FROM pg_prepared_xacts
     WHERE database = current_database()
       AND "transaction"::text::bigint <= %s) AS prepared_xacts
"""

# 重新核实候选会话：会话还在、还是同一个事务、仍持有快照才保留。
_VERIFY_SQL = """
SELECT pid, backend_start, xact_start, backend_xmin::text::bigint, state,
       left(query, 120)
  FROM pg_stat_activity
 WHERE pid = ANY(%s::int[])
"""

# ---------------------------------------------------------------- 解析

# VACUUM (VERBOSE) 的汇总 INFO（英文消息；若服务器本地化消息导致解析失败，
# 会走入“拿不到本次统计”分支并返回原因）。目标表与它的 TOAST 表各有
# 一条汇总，按表名后缀精确匹配目标表。
_FINISHED_PREFIX = 'finished vacuuming "'
_TUPLES_RE = re.compile(
    r"tuples: (\d+) removed, (\d+) remain, (\d+) are dead but not yet removable")
_CUTOFF_RE = re.compile(
    r"removable cutoff: (\d+), which was (-?\d+) XIDs old")


def parse_vacuum_stats(notices: list[str], table: str) -> dict | None:
    """从 VACUUM (VERBOSE) 的 INFO 消息里解析目标表的行版本统计。

    返回 removed / nonremovable（暂不能移除）/ 回收边界 cutoff 等；
    找不到目标表汇总或字段不完整时返回 None。
    """
    suffix = f'.{table}":'
    msg = next((m for m in notices
                if _FINISHED_PREFIX in m and suffix in m), None)
    if msg is None:
        return None
    tuples = _TUPLES_RE.search(msg)
    cutoff = _CUTOFF_RE.search(msg)
    if tuples is None or cutoff is None:
        return None
    return {
        "removed": int(tuples.group(1)),
        "nonremovable": int(tuples.group(3)),
        "cutoff": int(cutoff.group(1)),
        "cutoff_age_xacts": int(cutoff.group(2)),
    }


def _iso(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt is not None else None


# ---------------------------------------------------------------- 管理器

class VacuumManager:
    """串行执行 items 的常规 VACUUM，并保留最近一次清理的记录。"""

    def __init__(self, dsn: dict, cost_delay_ms: int = 0, cost_limit: int = 200):
        self._dsn = dict(dsn)
        self._cost_delay_ms = cost_delay_ms
        self._cost_limit = cost_limit
        self._task: asyncio.Task | None = None
        self._start_lock = asyncio.Lock()
        self._run_counter = 0
        self._last: dict | None = None  # 最近一次清理的内部记录（含 datetime）

    # ------------------------------------------------------------ 生命周期

    async def close(self) -> None:
        """服务关停时取消未完成的清理（VACUUM 可安全中断）。"""
        task = self._task
        if task is not None and not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    @property
    def running(self) -> bool:
        return self._task is not None and not self._task.done()

    async def start(self) -> tuple[bool, asyncio.Task]:
        """没有清理在进行就启动新一轮；返回 (是否本次新启动, 任务)。"""
        async with self._start_lock:
            if self.running:
                return False, self._task
            self._run_counter += 1
            run: dict[str, Any] = {
                "run_id": self._run_counter,
                "status": "running",
                "started_at": datetime.now(timezone.utc),
                "finished_at": None,
                "removed": None,
                "nonremovable": None,
                "stats_error": None,
                "error": None,
                "boundary": None,      # 本次回收边界（removable cutoff）
                "candidates": [],      # 清理前记录的本库候选会话
                "pinners": None,       # 非会话占位者数量（复制槽/预备事务）
                "notices": [],
            }
            self._last = run
            self._task = asyncio.create_task(self._execute(run))
            return True, self._task

    # ------------------------------------------------------------ 清理执行

    @asynccontextmanager
    async def _connect(self):
        """独立维护连接：可写会话（VACUUM 不允许只读事务），不占连接池。"""
        conn = await psycopg.AsyncConnection.connect(
            **self._dsn,
            autocommit=True,
            application_name="ro-api-maintenance",
            connect_timeout=5,
        )
        try:
            if self._cost_delay_ms > 0:
                async with conn.cursor() as cur:
                    # 常规清理的节流：降低对在线查询的 IO 冲击
                    await cur.execute(
                        "SELECT set_config('vacuum_cost_delay', %s, false)",
                        (str(self._cost_delay_ms),))
                    await cur.execute(
                        "SELECT set_config('vacuum_cost_limit', %s, false)",
                        (str(self._cost_limit),))
            yield conn
        finally:
            with suppress(Exception):
                await conn.close()

    async def _execute(self, run: dict) -> None:
        try:
            async with self._connect() as conn:
                # 1) 清理前记录本库候选会话（此刻的快照持有者即回收边界的
                #    来源；VACUUM 内部 cutoff 在清理后从输出里解析）
                async with conn.cursor() as cur:
                    await cur.execute(_CANDIDATES_SQL)
                    rows = await cur.fetchall()
                run["candidates"] = [
                    dict(zip(
                        ("pid", "usename", "application_name", "client_addr",
                         "state", "backend_start", "xact_start",
                         "backend_xmin", "query"),
                        row))
                    for row in rows
                ]
                # 2) VACUUM (VERBOSE)，收集 INFO 消息
                notices: list[str] = []

                def on_notice(diag) -> None:
                    msg = getattr(diag, "message_primary", None)
                    if msg:
                        sev = getattr(diag, "severity_nonlocalized", None) or "INFO"
                        notices.append(f"{sev}: {msg}")

                conn.add_notice_handler(on_notice)
                try:
                    async with conn.cursor() as cur:
                        await cur.execute(f"VACUUM (VERBOSE) {TABLE}")
                finally:
                    conn.remove_notice_handler(on_notice)
                run["notices"] = notices
                # 3) 解析本次统计与回收边界
                stats = parse_vacuum_stats(notices, TABLE)
                if stats is None:
                    run["stats_error"] = (
                        f"未从 VACUUM (VERBOSE) 输出中解析到 {TABLE} 的"
                        "行版本统计（原始输出见 vacuum_log）")
                else:
                    run["removed"] = stats["removed"]
                    run["nonremovable"] = stats["nonremovable"]
                    run["boundary"] = {
                        "oldest_xmin": stats["cutoff"],
                        "cutoff_age_xacts": stats["cutoff_age_xacts"],
                    }
                    if stats["nonremovable"] > 0:
                        async with conn.cursor() as cur:
                            await cur.execute(
                                _PINNERS_SQL, (stats["cutoff"], stats["cutoff"]))
                            slots, prepared = await cur.fetchone()
                        run["pinners"] = {
                            "replication_slots": slots,
                            "prepared_xacts": prepared,
                        }
                run["status"] = "done"
        except asyncio.CancelledError:
            run["status"] = "failed"
            run["error"] = "清理被取消（服务关停）"
            raise
        except Exception as exc:  # noqa: BLE001 - 失败原因须如实返回
            logger.exception("vacuum run failed")
            run["status"] = "failed"
            run["error"] = f"{type(exc).__name__}: {exc}"
        finally:
            run["finished_at"] = datetime.now(timezone.utc)

    # ------------------------------------------------------------ 结果查询

    async def snapshot(self) -> dict:
        """最近一次清理的对外视图；候选会话在每次查询时重新核实。"""
        run = self._last
        if run is None:
            return {"status": "idle", "detail": "尚未执行过清理"}
        if run["status"] == "running":
            return {
                "status": "running",
                "run_id": run["run_id"],
                "started_at": _iso(run["started_at"]),
                "detail": "正在清理，完成后可用 GET /items/vacuum 查看结果",
            }
        out: dict[str, Any] = {
            "status": run["status"],
            "run_id": run["run_id"],
            "table": TABLE,
            "started_at": _iso(run["started_at"]),
            "finished_at": _iso(run["finished_at"]),
            "duration_seconds": (
                round((run["finished_at"] - run["started_at"]).total_seconds(), 3)
                if run["finished_at"] else None),
            "removed_row_versions": run["removed"],
            "nonremovable_row_versions": run["nonremovable"],
            "stats_error": run["stats_error"],
            "error": run["error"],
            "reclaim_boundary": run["boundary"],
            "non_session_pinners": run["pinners"],
            "vacuum_log": run["notices"][-8:],
        }
        if run["status"] == "done" and run["nonremovable"]:
            candidates, note = await self._verified_candidates(run)
            out["candidates"] = candidates
            out["candidates_note"] = note
        elif run["status"] == "done" and run["nonremovable"] == 0:
            out["candidates"] = []
            out["candidates_note"] = "无暂不能移除的行版本"
        else:
            out["candidates"] = []
            out["candidates_note"] = None
        return out

    async def _verified_candidates(self, run: dict) -> tuple[list, str | None]:
        """按本次回收边界重新核实候选会话。

        会话结束（pid 复用也算）或换了事务的候选移出结果；一个都核实
        不到时返回“原因待查”说明。
        """
        stored = run["candidates"]
        cutoff = (run["boundary"] or {}).get("oldest_xmin")
        if not stored:
            return [], ("原因待查：本次回收边界内未找到持有快照的本库会话；"
                        "可能由复制槽或预备事务持有（见 non_session_pinners）")
        try:
            async with self._connect() as conn:
                async with conn.cursor() as cur:
                    await cur.execute(
                        _VERIFY_SQL, ([c["pid"] for c in stored],))
                    rows = await cur.fetchall()
        except Exception as exc:  # noqa: BLE001
            logger.warning("candidate verify failed: %s", exc)
            return [], f"原因待查：核实会话状态失败（{type(exc).__name__}: {exc}）"
        alive = {}
        for pid, bstart, xstart, xmin, state, query in rows:
            if xmin is not None:  # 仍持有快照才算
                alive[pid] = (bstart, xstart, xmin, state, query)
        verified = []
        for c in stored:
            cur = alive.get(c["pid"])
            if cur is None:
                continue  # 会话已结束或快照已释放
            bstart, xstart, xmin, state, query = cur
            if bstart != c["backend_start"] or xstart != c["xact_start"]:
                continue  # 会话重建（pid 复用）或换了事务
            verified.append({
                "pid": c["pid"],
                "xact_start": _iso(xstart),
                "backend_start": _iso(bstart),
                "backend_xmin": xmin,
                "pins_reclaim_boundary": cutoff is not None and xmin == cutoff,
                "state": state,
                "usename": c["usename"],
                "application_name": c["application_name"],
                "client_addr": c["client_addr"],
                "query": query,
            })
        if not verified:
            return [], "原因待查：清理时记录的候选会话均已结束或更换事务"
        return verified, None
