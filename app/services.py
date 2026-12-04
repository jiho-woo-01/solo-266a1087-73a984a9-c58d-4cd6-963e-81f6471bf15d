"""核心业务逻辑：分库校验、原子合库、重号换号、中心开单、单号对照查询。

关键规则：
1. 只有与中心库现有 order_no 重号的迁入旧单才换号，换号格式 `原单号-门店编码`，
   仍冲突时追加 -2/-3；不重号则保留原单号。
2. 所有迁入订单（含未换号）都写 number_mappings，客服凭 门店+原单号 可查。
3. 明细按原单号跟随订单；发现孤儿明细（明细的 order_no 在订单表中不存在）时，
   合库事务整体回滚，订单、明细、对照均不生效。
4. 重号判定以合库时中心库已入库的单号集合为准（入库在先者保留单号）。
"""
from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .db import connect, now_ms, now_text  # noqa: F401  (now_ms 供外部复用)

log = logging.getLogger("store_merge.services")


class MergeError(Exception):
    """合库/开单业务错误基类，kind 写入批次与任务的 error_kind。"""

    kind = "merge_error"


class BranchSchemaError(MergeError):
    kind = "schema"


class BranchDataError(MergeError):
    kind = "data"


class OrphanDetailError(MergeError):
    kind = "orphan_detail"

    def __init__(self, missing: list[str], shown: int, total_orders: int, total_items: int):
        self.missing = missing
        self.shown = shown
        self.total_orders = total_orders
        self.total_items = total_items
        preview = "、".join(missing[:10])
        more = " 等" if len(missing) > 10 else ""
        super().__init__(
            f"发现 {len(missing)} 个明细单号在订单表中找不到原单（如 {preview}{more}）；"
            f"本批 {total_orders} 张订单、{total_items} 条明细及单号对照全部不生效。"
        )


class OrderValidationError(MergeError):
    kind = "validation"


class OrderNoConflictError(MergeError):
    kind = "order_no_conflict"


class RevokeError(MergeError):
    """批次撤销业务错误（状态不允许、撤销写入失败等）。"""

    kind = "revoke"


class RevokeVerificationError(RevokeError):
    """留存原件不足以确认接替关系/内容：整次撤销不生效。"""

    kind = "revoke_verification"


# ---------------------------------------------------------------- 分库结构识别

ORDER_TABLE_CANDIDATES = ["orders", "order", "order_main", "订单"]
ITEM_TABLE_CANDIDATES = ["order_items", "order_item", "items", "order_details", "details", "订单明细", "明细"]

ORDER_COLUMNS: dict[str, list[str]] = {
    "order_no": ["order_no", "order_number", "orderno", "order_sn", "bill_no", "order_code", "单号"],
    "store_code": ["store_code", "store_id", "shop_code", "store_no", "store", "门店编码"],
    "store_name": ["store_name", "shop_name", "store_title", "门店名称"],
    "customer_name": ["customer_name", "customer", "buyer_name", "client", "客户名称", "客户"],
    "contact": ["contact", "phone", "mobile", "customer_phone", "联系电话", "联系方式"],
    "total_amount": ["total_amount", "order_total", "total_price", "total", "amount", "total_money", "金额"],
    "status": ["status", "order_status", "state", "状态"],
    "occurred_at": ["order_time", "created_at", "create_time", "order_date", "ordered_at", "下单时间"],
    "remark": ["remark", "note", "memo", "comments", "备注"],
}

ITEM_COLUMNS: dict[str, list[str]] = {
    "order_no": ["order_no", "order_number", "orderno", "order_sn", "bill_no", "order_code", "单号"],
    "line_no": ["line_no", "line_seq", "seq", "line", "sort_no", "行号"],
    "sku": ["sku", "product_code", "goods_code", "item_code", "sku_code", "商品编码"],
    "product_name": ["product_name", "goods_name", "item_name", "name", "product", "商品名称"],
    "quantity": ["quantity", "qty", "num", "count", "goods_qty", "数量"],
    "unit_price": ["unit_price", "price", "unit_price_amount", "单价"],
    "amount": ["amount", "subtotal", "line_amount", "line_total", "total_price", "金额"],
}


@dataclass
class BranchData:
    order_table: str
    item_table: str
    orders: list[dict[str, Any]] = field(default_factory=list)
    items: list[dict[str, Any]] = field(default_factory=list)


def sha256_file(path: str | Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            block = f.read(chunk)
            if not block:
                break
            h.update(block)
    return h.hexdigest()


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _table_columns(con: sqlite3.Connection, table: str) -> dict[str, str]:
    """返回 {小写列名: 实际列名}（SQLite 列名大小写不敏感）。"""
    out: dict[str, str] = {}
    for row in con.execute(f"PRAGMA table_info({_quote_ident(table)})"):
        out[str(row["name"]).lower()] = row["name"]
    return out


def _resolve_column(cols: dict[str, str], candidates: list[str]) -> str | None:
    for cand in candidates:
        actual = cols.get(cand.lower())
        if actual is not None:
            return actual
    return None


def _text(v: Any) -> str:
    if v is None:
        return ""
    return str(v).strip()


def _number(v: Any, default: float = 0.0) -> float:
    if v is None or v == "":
        return default
    if isinstance(v, (int, float)):
        return float(v)
    s = str(v).strip().replace(",", "").replace("¥", "").replace("￥", "").replace(" ", "")
    try:
        return float(s)
    except ValueError:
        return default


def _pick_table(user_tables: list[str], candidates: list[str]) -> str | None:
    lower_map = {t.lower(): t for t in user_tables}
    for cand in candidates:
        hit = lower_map.get(cand.lower())
        if hit is not None:
            return hit
    return None


def inspect_branch(path: str | Path) -> BranchData:
    """以只读方式打开分库，识别两张表并做结构/数据/孤儿明细校验。

    本函数不触碰中心库；任何校验失败都不会产生中心库写入。
    """
    uri = f"file:{Path(path).as_posix()}?mode=ro"
    con = sqlite3.connect(uri, uri=True, timeout=15)
    con.row_factory = sqlite3.Row
    try:
        try:
            rows = con.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        except sqlite3.DatabaseError as exc:
            raise BranchSchemaError(
                f"上传文件不是有效的 SQLite 数据库或已损坏，无法读取订单/明细表：{exc}"
            ) from exc
        user_tables = [r[0] for r in rows if not str(r[0]).startswith("sqlite_")]

        order_table = _pick_table(user_tables, ORDER_TABLE_CANDIDATES)
        item_table = _pick_table(user_tables, ITEM_TABLE_CANDIDATES)
        if order_table is None:
            raise BranchSchemaError(
                f"分库中找不到订单表（需要 orders）。该文件包含的用户表：{user_tables or '无'}"
            )
        if item_table is None:
            raise BranchSchemaError(
                f"分库中找不到明细表（需要 order_items）。该文件包含的用户表：{user_tables or '无'}"
            )
        extra = [t for t in user_tables if t != order_table and t != item_table]
        if extra:
            raise BranchSchemaError(
                f"分库只能包含订单、明细两张表，发现额外表 {extra}；请移除后重新上传。"
            )

        ocols = _table_columns(con, order_table)
        icols = _table_columns(con, item_table)
        o_no_col = _resolve_column(ocols, ORDER_COLUMNS["order_no"])
        i_no_col = _resolve_column(icols, ITEM_COLUMNS["order_no"])
        if not o_no_col:
            raise BranchSchemaError(f"订单表 {order_table} 缺少单号列（候选：{ORDER_COLUMNS['order_no']}）")
        if not i_no_col:
            raise BranchSchemaError(f"明细表 {item_table} 缺少关联原单号列（候选：{ITEM_COLUMNS['order_no']}）")

        o_select: list[tuple[str, str]] = []
        for canonical, candidates in ORDER_COLUMNS.items():
            actual = o_no_col if canonical == "order_no" else _resolve_column(ocols, candidates)
            if actual:
                o_select.append((canonical, actual))
        i_select: list[tuple[str, str]] = []
        for canonical, candidates in ITEM_COLUMNS.items():
            actual = i_no_col if canonical == "order_no" else _resolve_column(icols, candidates)
            if actual:
                i_select.append((canonical, actual))

        o_sql = "SELECT " + ", ".join(
            f"{_quote_ident(actual)} AS {_quote_ident(canonical)}" for canonical, actual in o_select
        ) + f" FROM {_quote_ident(order_table)}"
        i_sql = "SELECT " + ", ".join(
            f"{_quote_ident(actual)} AS {_quote_ident(canonical)}" for canonical, actual in i_select
        ) + f" FROM {_quote_ident(item_table)}"

        orders: list[dict[str, Any]] = []
        for row in con.execute(o_sql):
            d = {canonical: row[canonical] for canonical, _ in o_select}
            order_no = _text(d.get("order_no"))
            if not order_no:
                raise BranchDataError(f"订单表 {order_table} 中存在空单号记录，无法迁入。")
            orders.append(
                {
                    "order_no": order_no,
                    "store_code": _text(d.get("store_code")),
                    "store_name": _text(d.get("store_name")),
                    "customer_name": _text(d.get("customer_name")),
                    "contact": _text(d.get("contact")),
                    "total_amount": _number(d.get("total_amount")),
                    "status": _text(d.get("status")),
                    "occurred_at": _text(d.get("occurred_at")),
                    "remark": _text(d.get("remark")),
                }
            )

        seen: set[str] = set()
        dup: list[str] = []
        for o in orders:
            if o["order_no"] in seen:
                dup.append(o["order_no"])
            seen.add(o["order_no"])
        if dup:
            raise BranchDataError(
                f"订单表内存在重复原单号 {sorted(set(dup))[:10]}；分库订单单号必须唯一。"
            )

        items: list[dict[str, Any]] = []
        for row in con.execute(i_sql):
            d = {canonical: row[canonical] for canonical, _ in i_select}
            order_no = _text(d.get("order_no"))
            qty = _number(d.get("quantity"), 0.0)
            price = _number(d.get("unit_price"), 0.0)
            amount = _number(d.get("amount"), 0.0)
            if not amount:
                amount = round(qty * price, 2)
            items.append(
                {
                    "order_no": order_no,
                    "line_no": int(_number(d.get("line_no"), 0)),
                    "sku": _text(d.get("sku")),
                    "product_name": _text(d.get("product_name")),
                    "quantity": qty,
                    "unit_price": price,
                    "amount": round(amount, 2),
                }
            )

        order_nos = {o["order_no"] for o in orders}
        missing = sorted({it["order_no"] for it in items if it["order_no"] not in order_nos})
        if missing:
            raise OrphanDetailError(missing, len(missing), len(orders), len(items))

        return BranchData(order_table=order_table, item_table=item_table, orders=orders, items=items)
    finally:
        con.close()


# ---------------------------------------------------------------- 批次管理

def new_batch_uuid() -> str:
    return uuid.uuid4().hex


def find_batch_by_file(db_path: str | Path, store_code: str, sha256: str) -> sqlite3.Row | None:
    con = connect(db_path)
    try:
        return con.execute(
            "SELECT * FROM merge_batches WHERE store_code=? AND file_sha256=?",
            (store_code, sha256),
        ).fetchone()
    finally:
        con.close()


def create_batch(
    db_path: str | Path,
    *,
    store_code: str,
    store_name: str,
    filename: str,
    file_path: str | Path,
    sha256: str,
    file_size: int,
) -> int:
    con = connect(db_path, autocommit=True)
    try:
        cur = con.execute(
            """INSERT INTO merge_batches(
                   batch_uuid, store_code, store_name, filename, file_path,
                   file_sha256, file_size, status, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, 'queued', ?)""",
            (new_batch_uuid(), store_code, store_name, filename, str(file_path),
             sha256, file_size, now_text()),
        )
        con.execute(
            """INSERT INTO stores(store_code, store_name, created_at) VALUES (?, ?, ?)
               ON CONFLICT(store_code) DO UPDATE SET
                 store_name = CASE WHEN excluded.store_name <> ''
                                   THEN excluded.store_name ELSE stores.store_name END""",
            (store_code, store_name, now_text()),
        )
        return int(cur.lastrowid)
    finally:
        con.close()


def mark_batch_failed(db_path: str | Path, batch_id: int, kind: str, message: str,
                       **counts: int) -> None:
    con = connect(db_path, autocommit=True)
    try:
        con.execute(
            """UPDATE merge_batches
               SET status='failed', finished_at=?, error_kind=?, message=?,
                   total_orders=CASE WHEN ? > 0 THEN ? ELSE total_orders END,
                   total_items=CASE WHEN ? > 0 THEN ? ELSE total_items END
               WHERE id=?""",
            (now_text(), kind, message[:1000],
             counts.get("total_orders", 0), counts.get("total_orders", 0),
             counts.get("total_items", 0), counts.get("total_items", 0), batch_id),
        )
    finally:
        con.close()


# ---------------------------------------------------------------- 合库主流程

def _renumber_original(original_no: str, store_code: str, used: set[str]) -> str:
    """重号旧单换号：优先 `原单号-门店编码`，撞号则追加 -2/-3。"""
    base = f"{original_no}-{store_code}".strip("-") if store_code else f"{original_no}-M"
    candidate = base
    suffix = 2
    while candidate in used:
        candidate = f"{base}-{suffix}"
        suffix += 1
    return candidate


def _apply_merge_transaction(
    con: sqlite3.Connection, batch: sqlite3.Row, branch: BranchData
) -> dict[str, int]:
    """在已开启的 IMMEDIATE 事务内完成全部迁入；出错由调用方回滚。"""
    store_code = batch["store_code"]
    fallback_store_name = batch["store_name"] or ""
    ts = now_text()

    used_numbers: set[str] = {r[0] for r in con.execute("SELECT order_no FROM orders")}
    mapped_originals: set[str] = {
        r[0]
        for r in con.execute(
            "SELECT original_order_no FROM number_mappings WHERE store_code=?", (store_code,)
        )
    }
    items_by_order: dict[str, list[dict[str, Any]]] = {}
    for it in branch.items:
        items_by_order.setdefault(it["order_no"], []).append(it)

    stats = {
        "total_orders": len(branch.orders),
        "total_items": len(branch.items),
        "inserted_orders": 0,
        "inserted_items": 0,
        "renumbered": 0,
        "skipped_existing": 0,
        "mappings_count": 0,
    }

    for bo in branch.orders:
        original_no = bo["order_no"]

        # 同一门店的同一原单若已随更早的批次入库，按“入库在先”保留首次结果。
        if original_no in mapped_originals:
            stats["skipped_existing"] += 1
            continue

        target_no = original_no
        renumbered = 0
        if original_no in used_numbers:
            target_no = _renumber_original(original_no, store_code, used_numbers)
            renumbered = 1
            stats["renumbered"] += 1

        order_lines = items_by_order.get(original_no, [])
        total = bo["total_amount"]
        if not total:
            total = round(sum(it["amount"] for it in order_lines), 2)

        cur = con.execute(
            """INSERT INTO orders(
                   order_no, store_code, store_name, original_order_no, source, status,
                   customer_name, contact, remark, total_amount, item_count,
                   occurred_at, batch_id, created_at)
               VALUES (?, ?, ?, ?, 'merged', ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                target_no,
                store_code,
                bo["store_name"] or fallback_store_name,
                original_no,
                bo["status"] or "已迁入",
                bo["customer_name"],
                bo["contact"],
                bo["remark"],
                round(float(total), 2),
                len(order_lines),
                bo["occurred_at"],
                batch["id"],
                ts,
            ),
        )
        order_id = int(cur.lastrowid)

        for idx, it in enumerate(order_lines, start=1):
            con.execute(
                """INSERT INTO order_items(
                       order_id, line_no, sku, product_name, quantity, unit_price, amount, created_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    order_id,
                    it["line_no"] or idx,
                    it["sku"],
                    it["product_name"],
                    float(it["quantity"]),
                    float(it["unit_price"]),
                    round(float(it["amount"]), 2),
                    ts,
                ),
            )

        con.execute(
            """INSERT INTO number_mappings(
                   batch_id, store_code, store_name, original_order_no,
                   central_order_no, order_id, renumbered, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                batch["id"],
                store_code,
                bo["store_name"] or fallback_store_name,
                original_no,
                target_no,
                order_id,
                renumbered,
                ts,
            ),
        )

        used_numbers.add(target_no)
        used_numbers.add(original_no)
        mapped_originals.add(original_no)
        stats["inserted_orders"] += 1
        stats["inserted_items"] += len(order_lines)
        stats["mappings_count"] += 1

    return stats


def _rollback_if_active(con: sqlite3.Connection) -> None:
    try:
        con.execute("ROLLBACK")
    except sqlite3.Error:
        pass  # 没有活动事务（校验阶段失败时尚未 BEGIN）


def run_merge(db_path: str | Path, batch_id: int, job_id: int | None = None) -> dict[str, Any]:
    """执行一个合库批次（由队列 worker 调用）。

    校验在事务外完成；所有写入在单个 IMMEDIATE 事务内，失败整体回滚，
    随后把批次状态落为 failed（批次自身的状态记录不属于“订单/明细/对照”数据）。
    """
    db_path = str(db_path)
    con = connect(db_path, autocommit=True)
    try:
        batch = con.execute("SELECT * FROM merge_batches WHERE id=?", (batch_id,)).fetchone()
        if batch is None:
            raise MergeError(f"合库批次不存在: id={batch_id}")

        con.execute(
            "UPDATE merge_batches SET status='processing', started_at=?, "
            "job_id=COALESCE(job_id, ?) WHERE id=?",
            (now_text(), job_id, batch_id),
        )

        # 1) 只读校验分库（结构、重复单号、孤儿明细）
        try:
            branch = inspect_branch(batch["file_path"])
        except OrphanDetailError as exc:
            _rollback_if_active(con)
            mark_batch_failed(
                db_path, batch_id, exc.kind, str(exc),
                total_orders=exc.total_orders, total_items=exc.total_items,
            )
            raise
        except MergeError as exc:
            _rollback_if_active(con)
            mark_batch_failed(db_path, batch_id, exc.kind, str(exc))
            raise

        # 2) 单事务迁入；任何写入期错误都整体回滚，三类数据均不生效
        try:
            con.execute("BEGIN IMMEDIATE")
            stats = _apply_merge_transaction(con, batch, branch)
            message = (
                f"迁入订单 {stats['inserted_orders']} 张、明细 {stats['inserted_items']} 条、"
                f"单号对照 {stats['mappings_count']} 条；重号换号 {stats['renumbered']} 张"
                + (f"；跳过已入库原单 {stats['skipped_existing']} 张" if stats["skipped_existing"] else "")
            )
            con.execute(
                """UPDATE merge_batches
                   SET status='succeeded', finished_at=?, message=?,
                       total_orders=?, total_items=?, inserted_orders=?, inserted_items=?,
                       renumbered=?, skipped_existing=?, mappings_count=?
                   WHERE id=?""",
                (
                    now_text(), message,
                    stats["total_orders"], stats["total_items"],
                    stats["inserted_orders"], stats["inserted_items"],
                    stats["renumbered"], stats["skipped_existing"], stats["mappings_count"],
                    batch_id,
                ),
            )
            con.execute("COMMIT")
        except Exception as exc:
            _rollback_if_active(con)
            kind = getattr(exc, "kind", "merge_error")
            mark_batch_failed(db_path, batch_id, kind, f"{type(exc).__name__}: {exc}")
            raise

        return {"batch_id": batch_id, "store_code": batch["store_code"], **stats, "message": message}
    finally:
        con.close()


def handle_merge(db_path: str | Path, payload: dict[str, Any], job: sqlite3.Row | None = None) -> dict[str, Any]:
    return run_merge(db_path, int(payload["batch_id"]), job_id=job["id"] if job is not None else None)


# ---------------------------------------------------------------- 批次撤销（误交分库回滚）
#
# 语义（见任务说明）：
# - 只能从 status='succeeded' 的批次发起；撤销本身是队列任务（revoke_batch），与合库/开单
#   共用单 worker FIFO，核查原件期间新的合库/开单照常受理并排队，任务页记录真实等待时长。
# - 归在被撤批次名下的，是当前 number_mappings.batch_id 指向该批的全部对照（含此前由别的
#   撤销转归过来的对照）；中心订单行 id 与中心单号始终不变，旧详情链接 /orders/<id> 继续可用。
# - 对每张原单，在“撤销生效时刻”同门店其他 status='succeeded' 且未撤销的批次留存原件中，
#   按合库成功先后（finished_at, id）取最早一份包含该原单的分库，用其订单内容与明细整体替换；
#   单号对照的 batch_id 转归接替批次（central_order_no / order_id / renumbered 保持不变）。
# - 没有任何接替来源的订单，连同 order_items 与 number_mappings 一并删除。
# - 任一候选留存分库缺失/损坏/结构异常，以致无法确认最早接替关系或内容时，抛
#   RevokeVerificationError：不开启写入事务（或事务回滚），整次撤销不生效，原批次仍 succeeded。
# - 全部决策在单个 BEGIN IMMEDIATE 事务内提交，客服查单在 WAL 下只会看到撤销前或撤销后
#   的完整状态，绝不会看到“替换了一半”的订单。


def get_latest_revocation(db_path: str | Path, batch_id: int) -> sqlite3.Row | None:
    con = connect(db_path)
    try:
        return con.execute(
            "SELECT * FROM batch_revocations WHERE batch_id=? ORDER BY id DESC LIMIT 1",
            (batch_id,),
        ).fetchone()
    finally:
        con.close()


def find_active_revoke_job(db_path: str | Path, batch_id: int) -> sqlite3.Row | None:
    """返回该批次仍在 queued/running 的撤销任务（防重复点击/重复入队）。"""
    con = connect(db_path)
    try:
        rows = con.execute(
            "SELECT job_uuid, payload FROM jobs WHERE kind='revoke_batch' "
            "AND status IN ('queued','running') ORDER BY id DESC"
        ).fetchall()
    finally:
        con.close()
    for row in rows:
        try:
            payload = json.loads(row["payload"] or "{}")
        except (ValueError, TypeError):
            continue
        if int(payload.get("batch_id", -1)) == batch_id:
            return row
    return None


def _candidate_batches(con: sqlite3.Connection, store_code: str, batch_id: int) -> list[sqlite3.Row]:
    """撤销生效时刻的接替来源集合：同门店、其他、已成功且未撤销的批次，按合库成功先后排序。"""
    return con.execute(
        """SELECT * FROM merge_batches
           WHERE store_code=? AND id<>? AND status='succeeded'
           ORDER BY COALESCE(finished_at, '') ASC, id ASC""",
        (store_code, batch_id),
    ).fetchall()


def _parse_candidate_branches(candidates: list[sqlite3.Row]) -> dict[int, BranchData]:
    """只读核查全部候选留存原件；任一异常都转换为 RevokeVerificationError（整次不生效）。"""
    branches: dict[int, BranchData] = {}
    for cb in candidates:
        try:
            branches[cb["id"]] = inspect_branch(cb["file_path"])
        except OrphanDetailError as exc:
            raise RevokeVerificationError(
                f"候选接替批次 #{cb['id']} 的留存分库「{cb['filename']}」自身含孤儿明细，"
                f"不能作为可靠接替内容：{exc}"
            ) from exc
        except MergeError as exc:
            raise RevokeVerificationError(
                f"候选接替批次 #{cb['id']} 的留存分库「{cb['filename']}」无法读取或结构异常，"
                f"无法确认最早接替关系与订单内容，整次撤销不生效。原因：{exc}"
            ) from exc
        except (OSError, sqlite3.Error) as exc:
            raise RevokeVerificationError(
                f"候选接替批次 #{cb['id']} 的留存原件缺失或不可读（路径 {cb['file_path']}）："
                f"{type(exc).__name__}: {exc}；留存分库不足以确认接替关系或内容，整次撤销不生效。"
            ) from exc
    return branches


def _revocation_result_from_audit(row: sqlite3.Row) -> dict[str, Any]:
    try:
        plan = json.loads(row["plan_json"] or "{}")
    except (ValueError, TypeError):
        plan = {}
    return {
        "batch_id": plan.get("batch_id"),
        "revocation_id": row["id"],
        "already_revoked": True,
        "replaced_orders": row["replaced_orders"],
        "replaced_items": row["replaced_items"],
        "deleted_orders": row["deleted_orders"],
        "deleted_items": row["deleted_items"],
        "deleted_mappings": row["deleted_mappings"],
        "transferred_mappings": row["replaced_orders"],
        "decisions": plan.get("decisions", []),
        "message": row["message"],
    }


def revoke_batch(db_path: str | Path, batch_id: int, job_id: int | None = None) -> dict[str, Any]:
    """执行一次批次撤销（由队列 worker 串行调用）。

    核查与计划在写入事务前完成；真正的删改与原批次标记在单个 IMMEDIATE 事务内提交。
    任何核查/写入失败都回滚并写一条 failed 审计后抛出，批次保持 succeeded
    （重复撤销由状态守卫幂等返回首次结果）。
    """
    db_path = str(db_path)
    con = connect(db_path, autocommit=True)
    candidate_meta: list[dict[str, Any]] = []
    decisions: list[dict[str, Any]] = []
    try:
        batch = con.execute("SELECT * FROM merge_batches WHERE id=?", (batch_id,)).fetchone()
        if batch is None:
            raise RevokeError(f"撤销失败：合库批次不存在 id={batch_id}")

        # 幂等守卫：该批次已撤销 → 直接返回首次撤销结果，不重复执行
        if batch["status"] == "revoked":
            audit = con.execute(
                "SELECT * FROM batch_revocations WHERE batch_id=? AND status='succeeded' "
                "ORDER BY id DESC LIMIT 1",
                (batch_id,),
            ).fetchone()
            if audit is not None:
                result = _revocation_result_from_audit(audit)
                result["batch_id"] = batch_id
                return result
            return {
                "batch_id": batch_id, "already_revoked": True,
                "replaced_orders": 0, "replaced_items": 0,
                "deleted_orders": 0, "deleted_items": 0, "deleted_mappings": 0,
                "transferred_mappings": 0, "decisions": [], "message": "批次已撤销（无审计明细）",
            }
        if batch["status"] != "succeeded":
            raise RevokeError(
                f"只有“已完成”的成功批次可以撤销；批次 #{batch_id} 当前状态为 {batch['status']}。"
            )

        store_code = batch["store_code"]
        fallback_store_name = batch["store_name"] or ""
        ts = now_text()

        # 1) 当前归在该批名下的全部对照（一个门店原单只有一条生效对照）
        owned = con.execute(
            """SELECT m.id AS mapping_id, m.original_order_no, m.central_order_no,
                      m.order_id, m.renumbered
               FROM number_mappings m
               WHERE m.batch_id=?
               ORDER BY m.id""",
            (batch_id,),
        ).fetchall()

        # 2) 接替候选（生效时刻快照）并逐份只读核查留存原件；任一异常即整次不生效
        candidates = _candidate_batches(con, store_code, batch_id)
        branches = _parse_candidate_branches(candidates)
        orders_by_no: dict[int, dict[str, dict[str, Any]]] = {}
        items_by_order: dict[int, dict[str, list[dict[str, Any]]]] = {}
        for cb in candidates:
            bd = branches[cb["id"]]
            orders_by_no[cb["id"]] = {o["order_no"]: o for o in bd.orders}
            grouped: dict[str, list[dict[str, Any]]] = {}
            for it in bd.items:
                grouped.setdefault(it["order_no"], []).append(it)
            items_by_order[cb["id"]] = grouped
        candidate_meta = [
            {"batch_id": cb["id"], "filename": cb["filename"],
             "finished_at": cb["finished_at"] or "", "file_path": cb["file_path"]}
            for cb in candidates
        ]

        # 3) 逐单决策：取最早包含该原单的候选批次；无则删除
        plan_applies: list[dict[str, Any]] = []
        for m in owned:
            original_no = m["original_order_no"]
            chosen = None
            for cb in candidates:  # 候选已按合库成功先后排序
                src_order = orders_by_no[cb["id"]].get(original_no)
                if src_order is not None:
                    chosen = (cb, src_order, items_by_order[cb["id"]].get(original_no, []))
                    break
            base = {
                "original_order_no": original_no,
                "central_order_no": m["central_order_no"],
                "order_id": m["order_id"],
                "mapping_id": m["mapping_id"],
            }
            if chosen is None:
                old_items = con.execute(
                    "SELECT COUNT(*) c FROM order_items WHERE order_id=?", (m["order_id"],)
                ).fetchone()["c"]
                decisions.append({**base, "action": "delete", "deleted_items": int(old_items)})
                plan_applies.append({"kind": "delete", "row": m, "old_items": int(old_items)})
            else:
                cb, src_order, src_items = chosen
                total = src_order["total_amount"]
                if not total:
                    total = round(sum(it["amount"] for it in src_items), 2)
                decisions.append({
                    **base,
                    "action": "replace",
                    "successor_batch_id": cb["id"],
                    "successor_filename": cb["filename"],
                    "replaced_items": len(src_items),
                    "new_customer": src_order["customer_name"],
                    "new_total": round(float(total), 2),
                })
                plan_applies.append({
                    "kind": "replace", "row": m, "cb": cb,
                    "src_order": src_order, "src_items": src_items,
                    "total": round(float(total), 2),
                })

        # 4) 单事务生效：替换 / 删除 / 标记原批次 / 写审计，全部原子提交
        stats = {
            "replaced_orders": 0, "replaced_items": 0,
            "deleted_orders": 0, "deleted_items": 0, "deleted_mappings": 0,
        }
        touched_successors: set[int] = set()
        audit_id: int | None = None
        con.execute("BEGIN IMMEDIATE")
        # 事务内再做一次权威状态守卫（串行 worker 下不会有并发任务，这里防御重复/竞态）
        cur_batch = con.execute(
            "SELECT status FROM merge_batches WHERE id=?", (batch_id,)
        ).fetchone()
        if cur_batch is None:
            raise RevokeError(f"撤销失败：合库批次不存在 id={batch_id}")
        if cur_batch["status"] == "revoked":
            con.execute("ROLLBACK")
            return {"batch_id": batch_id, "already_revoked": True,
                    "message": "批次已被并发撤销任务标记，本次不重复执行。"}
        if cur_batch["status"] != "succeeded":
            raise RevokeError(
                f"只有“已完成”的成功批次可以撤销；批次 #{batch_id} 当前状态为 {cur_batch['status']}。"
            )
        live_ids = {r["id"] for r in _candidate_batches(con, store_code, batch_id)}

        for apply in plan_applies:
            m = apply["row"]
            if apply["kind"] == "replace":
                cb = apply["cb"]
                if cb["id"] not in live_ids:
                    raise RevokeVerificationError(
                        f"接替批次 #{cb['id']} 在撤销生效时已不是“成功且未撤销”状态，"
                        "接替关系发生变化，整次撤销不生效。"
                    )
                src = apply["src_order"]
                lines = apply["src_items"]
                con.execute(
                    """UPDATE orders
                       SET store_code=?, store_name=?, customer_name=?, contact=?, remark=?,
                           total_amount=?, item_count=?, status=?, occurred_at=?, batch_id=?
                       WHERE id=?""",
                    (
                        store_code,
                        src["store_name"] or fallback_store_name,
                        src["customer_name"], src["contact"], src["remark"],
                        apply["total"], len(lines),
                        src["status"] or "已迁入", src["occurred_at"],
                        cb["id"], m["order_id"],
                    ),
                )
                con.execute("DELETE FROM order_items WHERE order_id=?", (m["order_id"],))
                for idx, it in enumerate(lines, start=1):
                    con.execute(
                        """INSERT INTO order_items(
                               order_id, line_no, sku, product_name, quantity, unit_price, amount, created_at)
                           VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                        (
                            m["order_id"], it["line_no"] or idx, it["sku"], it["product_name"],
                            float(it["quantity"]), float(it["unit_price"]),
                            round(float(it["amount"]), 2), ts,
                        ),
                    )
                # 单号对照转归接替批次；中心单号/order_id/renumbered 保持不变，旧链接继续可用
                con.execute(
                    "UPDATE number_mappings SET batch_id=?, store_name=? WHERE id=?",
                    (cb["id"], src["store_name"] or fallback_store_name, m["mapping_id"]),
                )
                touched_successors.add(cb["id"])
                stats["replaced_orders"] += 1
                stats["replaced_items"] += len(lines)
            else:
                con.execute("DELETE FROM order_items WHERE order_id=?", (m["order_id"],))
                con.execute("DELETE FROM number_mappings WHERE id=?", (m["mapping_id"],))
                con.execute("DELETE FROM orders WHERE id=?", (m["order_id"],))
                stats["deleted_orders"] += 1
                stats["deleted_items"] += int(apply["old_items"])
                stats["deleted_mappings"] += 1

        message = (
            f"撤销生效：{stats['replaced_orders']} 张订单由其他成功批次的最早合库副本替换内容与明细"
            f"（替换明细 {stats['replaced_items']} 行，单号对照已转归接替批次，原中心单号与详情链接不变）；"
            f"{stats['deleted_orders']} 张无接替来源的订单连同 {stats['deleted_items']} 条明细、"
            f"{stats['deleted_mappings']} 条对照一并删除。"
        )
        plan_payload = {"batch_id": batch_id, "candidates": candidate_meta, "decisions": decisions}
        con.execute(
            """UPDATE merge_batches
               SET status='revoked', revoked_at=?, revoke_job_id=?, revoke_summary=?, message=?
               WHERE id=?""",
            (ts, job_id, json.dumps(plan_payload, ensure_ascii=False), message, batch_id),
        )
        cur = con.execute(
            """INSERT INTO batch_revocations(
                   batch_id, job_id, status, replaced_orders, replaced_items,
                   deleted_orders, deleted_items, deleted_mappings,
                   plan_json, message, created_at, finished_at)
               VALUES (?, ?, 'succeeded', ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                batch_id, job_id,
                stats["replaced_orders"], stats["replaced_items"],
                stats["deleted_orders"], stats["deleted_items"], stats["deleted_mappings"],
                json.dumps(plan_payload, ensure_ascii=False), message, ts, ts,
            ),
        )
        audit_id = int(cur.lastrowid)
        # 接替批次当前名下对照数同步为实时值（含本次转归），保持批次页统计一致
        for succ_id in touched_successors:
            con.execute(
                "UPDATE merge_batches SET mappings_count="
                "(SELECT COUNT(*) FROM number_mappings WHERE batch_id=?) WHERE id=?",
                (succ_id, succ_id),
            )
        con.execute("COMMIT")

        return {
            "batch_id": batch_id,
            "already_revoked": False,
            "revocation_id": audit_id,
            **stats,
            "transferred_mappings": stats["replaced_orders"],
            "decisions": decisions,
            "message": message,
        }
    except Exception as exc:
        # 失败留痕：先结束可能活动的写入事务（回滚），再在同一 autocommit 连接上写 failed 审计
        try:
            con.execute("ROLLBACK")
        except sqlite3.Error:
            pass
        try:
            _insert_revocation_audit(
                con, batch_id=batch_id, job_id=job_id, status="failed",
                error=f"{type(exc).__name__}: {exc}",
                plan={"batch_id": batch_id, "candidates": candidate_meta, "decisions": decisions},
            )
        except Exception:
            log.exception("写入撤销失败审计时出错 batch=#%s", batch_id)
        log.exception("revoke batch #%s failed", batch_id)
        raise
    finally:
        con.close()


def _insert_revocation_audit(
    con: sqlite3.Connection, *, batch_id: int, job_id: int | None, status: str,
    error: str = "", plan: dict[str, Any] | None = None, ts: str | None = None,
    counts: dict[str, int] | None = None,
) -> int:
    """在给定连接上写一条撤销审计（失败留痕用；调用方负责事务边界）。"""
    ts = ts or now_text()
    counts = counts or {}
    cur = con.execute(
        """INSERT INTO batch_revocations(
               batch_id, job_id, status, replaced_orders, replaced_items,
               deleted_orders, deleted_items, deleted_mappings,
               plan_json, message, error, created_at, finished_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, ?)""",
        (
            batch_id, job_id, status,
            counts.get("replaced_orders", 0), counts.get("replaced_items", 0),
            counts.get("deleted_orders", 0), counts.get("deleted_items", 0),
            counts.get("deleted_mappings", 0),
            json.dumps(plan or {}, ensure_ascii=False), error[:2000], ts, ts,
        ),
    )
    return int(cur.lastrowid)


def handle_revoke_batch(db_path: str | Path, payload: dict[str, Any], job: sqlite3.Row | None = None) -> dict[str, Any]:
    return revoke_batch(db_path, int(payload["batch_id"]), job_id=job["id"] if job is not None else None)


# ---------------------------------------------------------------- 中心开单

def _normalize_order_items(raw_items: Any) -> list[dict[str, Any]]:
    if not isinstance(raw_items, list):
        raise OrderValidationError("明细数据格式不正确。")
    normalized: list[dict[str, Any]] = []
    for raw in raw_items:
        if not isinstance(raw, dict):
            continue
        name = _text(raw.get("product_name"))
        sku = _text(raw.get("sku"))
        qty = _number(raw.get("quantity"), 0.0)
        price = _number(raw.get("unit_price"), 0.0)
        if not name and not sku and qty == 0 and price == 0:
            continue  # 表单尾部空行
        if not name:
            raise OrderValidationError("每条明细都需要填写商品名称。")
        if qty <= 0:
            raise OrderValidationError(f"商品「{name}」的数量必须大于 0。")
        if price < 0:
            raise OrderValidationError(f"商品「{name}」的单价不能为负。")
        normalized.append(
            {
                "product_name": name,
                "sku": sku,
                "quantity": qty,
                "unit_price": price,
                "amount": round(qty * price, 2),
            }
        )
    if not normalized:
        raise OrderValidationError("中心订单至少需要一条有效明细。")
    return normalized


def _next_central_order_no(con: sqlite3.Connection, prefix: str) -> str:
    day = time.strftime("%Y%m%d")
    key = f"central_seq_{day}"
    row = con.execute("SELECT value FROM counters WHERE name=?", (key,)).fetchone()
    if row is None:
        con.execute("INSERT INTO counters(name, value) VALUES (?, 1)", (key,))
        seq = 1
    else:
        seq = int(row["value"]) + 1
        con.execute("UPDATE counters SET value=? WHERE name=?", (seq, key))
    candidate = f"{prefix}{day}{seq:06d}"
    while con.execute("SELECT 1 FROM orders WHERE order_no=?", (candidate,)).fetchone():
        seq += 1
        con.execute("UPDATE counters SET value=? WHERE name=?", (seq, key))
        candidate = f"{prefix}{day}{seq:06d}"
    return candidate


def create_central_order(db_path: str | Path, payload: dict[str, Any], prefix: str = "C") -> dict[str, Any]:
    """在中心库开一张订单（由队列 worker 串行调用）。"""
    customer_name = _text(payload.get("customer_name"))
    if not customer_name:
        raise OrderValidationError("请填写客户名称。")
    items = _normalize_order_items(payload.get("items"))
    explicit_no = _text(payload.get("order_no"))
    contact = _text(payload.get("contact"))
    remark = _text(payload.get("remark"))
    status = _text(payload.get("status")) or "已确认"

    con = connect(db_path, autocommit=True)
    try:
        con.execute("BEGIN IMMEDIATE")
        try:
            if explicit_no:
                if con.execute("SELECT 1 FROM orders WHERE order_no=?", (explicit_no,)).fetchone():
                    raise OrderNoConflictError(
                        f"中心单号「{explicit_no}」已存在（更早入库），请更换单号或留空由系统生成。"
                    )
                order_no = explicit_no
            else:
                order_no = _next_central_order_no(con, prefix)

            total = round(sum(it["amount"] for it in items), 2)
            ts = now_text()
            cur = con.execute(
                """INSERT INTO orders(
                       order_no, store_code, store_name, original_order_no, source, status,
                       customer_name, contact, remark, total_amount, item_count, occurred_at,
                       batch_id, created_at)
                   VALUES (?, NULL, '中心', NULL, 'central', ?, ?, ?, ?, ?, ?, '', NULL, ?)""",
                (order_no, status, customer_name, contact, remark, total, len(items), ts),
            )
            order_id = int(cur.lastrowid)
            for idx, it in enumerate(items, start=1):
                con.execute(
                    """INSERT INTO order_items(
                           order_id, line_no, sku, product_name, quantity, unit_price, amount, created_at)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    (order_id, idx, it["sku"], it["product_name"], it["quantity"],
                     it["unit_price"], it["amount"], ts),
                )
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        return {
            "order_id": order_id,
            "order_no": order_no,
            "total_amount": total,
            "item_count": len(items),
        }
    finally:
        con.close()


def handle_create_order(db_path: str | Path, payload: dict[str, Any], job: sqlite3.Row | None = None,
                        prefix: str = "C") -> dict[str, Any]:
    return create_central_order(db_path, payload, prefix=prefix)


# ---------------------------------------------------------------- 查询

def lookup_mapping(db_path: str | Path, store_code: str, original_no: str) -> sqlite3.Row | None:
    con = connect(db_path)
    try:
        return con.execute(
            """SELECT m.id AS mapping_id, m.batch_id, m.store_code, m.store_name AS mapping_store_name,
                      m.original_order_no, m.central_order_no, m.renumbered, m.created_at AS mapped_at,
                      o.id AS order_id, o.order_no, o.status AS order_status, o.customer_name,
                      o.contact, o.remark, o.total_amount, o.item_count, o.created_at AS ingested_at,
                      o.occurred_at, o.source, b.filename AS batch_filename
               FROM number_mappings m
               JOIN orders o ON o.id = m.order_id
               LEFT JOIN merge_batches b ON b.id = m.batch_id
               WHERE m.store_code=? AND m.original_order_no=?""",
            (store_code.strip(), original_no.strip()),
        ).fetchone()
    finally:
        con.close()


def get_order_detail(db_path: str | Path, order_id: int) -> tuple[sqlite3.Row | None, list[sqlite3.Row], sqlite3.Row | None]:
    con = connect(db_path)
    try:
        order = con.execute("SELECT * FROM orders WHERE id=?", (order_id,)).fetchone()
        if order is None:
            return None, [], None
        items = con.execute(
            "SELECT * FROM order_items WHERE order_id=? ORDER BY line_no, id", (order_id,)
        ).fetchall()
        mapping = con.execute(
            "SELECT * FROM number_mappings WHERE order_id=?", (order_id,)
        ).fetchone()
        return order, items, mapping
    finally:
        con.close()
