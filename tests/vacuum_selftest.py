#!/usr/bin/env python3
"""items 常规 VACUUM 入口的端到端自测。

场景（对应“商品反复改价后，旧行版本为什么还留着”）：

1. 旧快照 S1 期间反复改价 —— 死元组无法被 UPDATE 顺带修剪，积累下来；
2. 释放 S1，再开旧快照 S2，继续改价 —— 这批死元组被 S2 挡住；
3. POST /items/vacuum：本次已移除 > 0、暂不能移除 > 0，候选会话里能
   看到 S2（PID + 事务开始时间），且其 backend_xmin 正是本次回收边界；
4. S2 换了事务后，候选被移出结果，显示“原因待查”；
5. 清理后端被终止时，POST 返回 500 且 GET 显示失败原因；
6. S2 结束后再次清理：暂不能移除 = 0，旧版本被回收（释放后的回收）。

另覆盖：清理期间重复请求返回 202“正在清理”、只读查询照常可用、
VERBOSE 统计解析的单元检查。

前置：docker compose up（API 在 127.0.0.1:8000，DB 在 127.0.0.1:5432）。
用法：python3 tests/vacuum_selftest.py
"""

from __future__ import annotations

import asyncio
import os
import sys
import time
from datetime import datetime
from pathlib import Path

import httpx
import psycopg

BASE = os.environ.get("BASE_URL", "http://127.0.0.1:8000")
DSN = os.environ.get("PGDSN", "postgresql://app:app@127.0.0.1:5432/demo")
ROWS = 20
UPDATES_A = 500   # 批次 A：旧快照 S1 期间改价（之后 S1 释放 → 可移除）
UPDATES_B = 100   # 批次 B：旧快照 S2 期间改价（被 S2 挡住 → 暂不能移除）
UPDATES_C = 300   # 批次 C：给“清理失败”用例制造清理窗口

failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name}"
          + (f"  -- {detail}" if detail and not cond else ""))
    if not cond:
        failures.append(f"{name}: {detail}")


async def bloat(conn: psycopg.AsyncConnection, n: int) -> None:
    """反复改价 n 轮，每轮为每行产生一个旧行版本。"""
    async with conn.cursor() as cur:
        for _ in range(n):
            await cur.execute("UPDATE items SET price = price + 1")


async def wait_running(client: httpx.AsyncClient, timeout: float = 10) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        r = await client.get("/items/vacuum")
        if r.json().get("status") == "running":
            return True
        await asyncio.sleep(0.02)
    return False


async def main() -> int:
    timeout = httpx.Timeout(120.0)
    async with httpx.AsyncClient(base_url=BASE, timeout=timeout) as client:
        for _ in range(60):
            try:
                if (await client.get("/pool/stats")).status_code == 200:
                    break
            except Exception:  # noqa: BLE001
                await asyncio.sleep(1)
        else:
            print(f"API not reachable at {BASE}")
            return 2
        print(f"API up at {BASE}, db = {DSN}")

        conn = await psycopg.AsyncConnection.connect(DSN, autocommit=True)

        # ---- 阶段 0：重置 items，保证计数可预期
        await conn.execute("TRUNCATE items RESTART IDENTITY")
        await conn.execute(
            "INSERT INTO items (name, price) "
            "SELECT 'item-' || g, round((random() * 100)::numeric, 2) "
            "FROM generate_series(1, 20) AS g")

        # ---- 阶段 1：旧快照 S1 期间改价（批次 A）。S1 先不释放：
        # 否则后续 UPDATE 的页面修剪会把这批死元组提前清掉，轮不到 VACUUM。
        s1 = await psycopg.AsyncConnection.connect(DSN, autocommit=True)
        await s1.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        await s1.execute("SELECT 1")
        await bloat(conn, UPDATES_A)

        # ---- 阶段 2：旧快照 S2（“值班员要找的会话”）期间改价（批次 B）
        blocker = await psycopg.AsyncConnection.connect(DSN, autocommit=True)
        await blocker.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        await blocker.execute("SELECT count(*) FROM items")
        cur = await blocker.execute(
            "SELECT pg_backend_pid(), "
            "       (SELECT backend_xmin::text::bigint FROM pg_stat_activity"
            "         WHERE pid = pg_backend_pid()), "
            "       (SELECT xact_start FROM pg_stat_activity"
            "         WHERE pid = pg_backend_pid())")
        blocker_pid, blocker_xmin, blocker_xact_start = await cur.fetchone()
        check("setup: blocker holds snapshot", blocker_xmin is not None,
              f"pid={blocker_pid}")
        await bloat(conn, UPDATES_B)

        # ---- 阶段 3：此刻释放 S1（之后不再有 UPDATE，批次 A 留待 VACUUM
        # 回收），触发清理；期间重复请求返回“正在清理”，只读照常
        await s1.execute("ROLLBACK")
        await s1.close()
        post1 = asyncio.create_task(client.post("/items/vacuum"))
        running_seen = await wait_running(client)
        check("vacuum: running state observable", running_seen)
        r = await client.post("/items/vacuum")
        check("vacuum: duplicate -> 202 正在清理",
              r.status_code == 202 and "正在清理" in r.text,
              f"{r.status_code} {r.text[:200]}")
        r = await client.get("/items/vacuum")
        check("vacuum: GET during run -> 正在清理",
              r.json().get("status") == "running" and "正在清理" in r.text,
              r.text[:200])
        r = await client.post("/query/normal", json={"limit": 3})
        check("vacuum: read-only queries unaffected",
              r.status_code == 200 and len(r.json().get("rows", [])) == 3,
              r.text[:200])
        resp1 = await post1
        check("vacuum: first run 200", resp1.status_code == 200,
              f"{resp1.status_code} {resp1.text[:300]}")
        body = resp1.json()
        removed = body.get("removed_row_versions") or 0
        nonremovable = body.get("nonremovable_row_versions") or 0
        check("vacuum: removed ≈ 批次 A（S1 释放后被回收）",
              removed >= UPDATES_A * ROWS * 0.9,
              f"removed={removed} expect>={UPDATES_A * ROWS * 0.9:.0f}")
        check("vacuum: nonremovable ≈ 批次 B（旧快照仍在）",
              nonremovable >= UPDATES_B * ROWS * 0.9,
              f"nonremovable={nonremovable} expect>={UPDATES_B * ROWS * 0.9:.0f}")
        boundary = body.get("reclaim_boundary") or {}
        check("vacuum: 回收边界 ==  blocker 的 backend_xmin",
              boundary.get("oldest_xmin") == blocker_xmin,
              f"boundary={boundary} blocker_xmin={blocker_xmin}")
        cands = body.get("candidates") or []
        hit = [c for c in cands if c.get("pid") == blocker_pid]
        check("vacuum: 候选会话包含 blocker（PID）", len(hit) == 1,
              f"candidates={cands}")
        if hit:
            got_xact = datetime.fromisoformat(hit[0]["xact_start"])
            check("vacuum: 候选事务开始时间正确",
                  got_xact == blocker_xact_start,
                  f"{got_xact} != {blocker_xact_start}")
            check("vacuum: 候选正是顶住回收边界的会话",
                  hit[0].get("pins_reclaim_boundary") is True
                  and hit[0].get("backend_xmin") == blocker_xmin,
                  str(hit[0]))

        # ---- 阶段 4：会话未变时，再次查询仍能核实该候选
        r = await client.get("/items/vacuum")
        cands = r.json().get("candidates") or []
        check("vacuum: GET 重新核实后候选仍在",
              any(c.get("pid") == blocker_pid for c in cands),
              f"candidates={cands}")

        # ---- 阶段 5：会话换了事务 → 候选移出结果，显示原因待查
        await blocker.execute("COMMIT")
        await blocker.execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        await blocker.execute("SELECT 1")  # 新事务、新快照
        r = await client.get("/items/vacuum")
        body = r.json()
        check("vacuum: 换事务后候选被移出", body.get("candidates") == [],
              f"candidates={body.get('candidates')}")
        check("vacuum: 找不到可核实会话 -> 原因待查",
              "原因待查" in (body.get("candidates_note") or ""),
              f"note={body.get('candidates_note')}")

        # ---- 阶段 6：清理失败（后端被终止）时返回原因
        await bloat(conn, UPDATES_C)
        postf = asyncio.create_task(client.post("/items/vacuum"))
        check("failrun: running state observable", await wait_running(client))
        maint_pid = None
        for _ in range(250):
            cur = await conn.execute(
                "SELECT pid FROM pg_stat_activity "
                "WHERE application_name = 'ro-api-maintenance' "
                "  AND query ILIKE 'VACUUM%'")
            row = await cur.fetchone()
            if row:
                maint_pid = row[0]
                break
            await asyncio.sleep(0.02)
        check("failrun: maintenance backend found", maint_pid is not None)
        if maint_pid is not None:
            await conn.execute("SELECT pg_terminate_backend(%s)", (maint_pid,))
        respf = await postf
        check("failrun: POST -> 500 vacuum_failed",
              respf.status_code == 500
              and respf.json().get("error") == "vacuum_failed"
              and bool(respf.json().get("detail")),
              f"{respf.status_code} {respf.text[:300]}")
        r = await client.get("/items/vacuum")
        body = r.json()
        check("failrun: GET -> failed 且带原因",
              body.get("status") == "failed" and bool(body.get("error")),
              f"{body.get('status')} error={body.get('error')}")

        # ---- 阶段 7：释放 S2 后再次清理 → 旧版本全部回收
        await blocker.execute("ROLLBACK")
        await blocker.close()
        resp = await client.post("/items/vacuum")
        check("release: run 200", resp.status_code == 200,
              f"{resp.status_code} {resp.text[:300]}")
        body = resp.json()
        check("release: 暂不能移除 == 0",
              body.get("nonremovable_row_versions") == 0,
              f"nonremovable={body.get('nonremovable_row_versions')}")
        check("release: 批次 B 被回收（释放后的回收）",
              (body.get("removed_row_versions") or 0) >= UPDATES_B * ROWS * 0.9,
              f"removed={body.get('removed_row_versions')}")
        check("release: 无候选会话",
              body.get("candidates") == []
              and "无暂不能移除" in (body.get("candidates_note") or ""),
              f"note={body.get('candidates_note')}")

        # ---- 阶段 8：VERBOSE 统计解析的单元检查
        sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "app"))
        from vacuum import parse_vacuum_stats  # noqa: E402

        sample = [
            'INFO: vacuuming "demo.public.items"',
            'INFO: finished vacuuming "demo.public.items": index scans: 0\n'
            'pages: 0 removed, 5 remain, 5 scanned (100.00% of total)\n'
            'tuples: 40 removed, 20 remain, 7 are dead but not yet removable\n'
            'removable cutoff: 745, which was 3 XIDs old when operation ended\n',
            'INFO: finished vacuuming "demo.pg_toast.pg_toast_16391": '
            'index scans: 0\ntuples: 1 removed, 0 remain, '
            '0 are dead but not yet removable\nremovable cutoff: 745, '
            'which was 3 XIDs old when operation ended\n',
        ]
        stats = parse_vacuum_stats(sample, "items")
        check("parse: 解析目标表统计（跳过 TOAST）",
              stats is not None and stats["removed"] == 40
              and stats["nonremovable"] == 7 and stats["cutoff"] == 745,
              str(stats))
        check("parse: 缺汇总 -> None（对应 stats_error 分支）",
              parse_vacuum_stats(["INFO: vacuuming \"demo.public.items\""],
                                 "items") is None)

        # ---- 阶段 9：收尾，只读查询与连接池仍健康
        r = await client.post("/query/normal", json={"limit": 2})
        check("final: normal query 200", r.status_code == 200, r.text[:200])
        r = await client.get("/pool/stats")
        s = r.json()
        check("final: pool healthy",
              s["idle"] == s["size"] and s["cleaning"] == 0, str(s))
        await conn.close()

    print()
    if failures:
        print(f"{len(failures)} FAILURE(S):")
        for f in failures:
            print(" -", f)
        return 1
    print("ALL VACUUM TESTS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
