"""批次撤销（误交分库回滚）测试。

覆盖任务要求的三类自测场景：
- 重叠来源：同一原单出现在多个同店成功批次，撤销时取最早合库成功的副本替换；
- 交错合库：多批次订单集合交叉（先到先得跳过），撤销一个批次时替换/删除混合处置；
- 原件异常：接替留存分库缺失/损坏/不可读时整次撤销不生效、数据原样保留。

另覆盖：原中心单号与详情链接保持可用、对照转归接替批次、重复撤销幂等、
同店同文件重传返回已撤销状态、失败批次不可撤销、撤销链（接替批次再撤销）、
撤销任务的等待时长字段与任务页渲染。
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from urllib.parse import urlencode

import pytest

from app.db import connect, init_db
from app.samplegen import write_branch, write_demo_orphan_bad
from app.services import (
    create_batch,
    revoke_batch,
    run_merge,
    sha256_file,
)
from tests.conftest import batch_status, run_queue, upload_branch


def lookup_api(client, store: str, original_no: str):
    qs = urlencode({"store_code": store, "original_no": original_no})
    return client.get(f"/api/lookup?{qs}")


# ---------------------------------------------------------------- 辅助构造

def make_branch(path: Path, store: str, specs: list[tuple], store_name: str = "撤销测试门店") -> Path:
    """按 (原单号, 客户标记, 商品标记, 数量, 单价) 列表构造只含两表的分库，每单 1 条明细。"""
    orders = []
    items = []
    for i, (no, customer, product, qty, price) in enumerate(specs, start=1):
        amount = round(float(qty) * float(price), 2)
        orders.append(
            {
                "order_no": no, "customer_name": customer, "contact": f"139{ i:08d}"[-11:],
                "total_amount": amount, "status": "已完成",
                "order_time": "2026-12-01 09:00:00", "remark": f"marker-{product}",
            }
        )
        items.append(
            {
                "order_no": no, "line_no": 1, "sku": f"MK-{i:03d}",
                "product_name": product, "quantity": qty, "unit_price": price, "amount": amount,
            }
        )
    return write_branch(path, store_code=store, store_name=store_name, orders=orders, items=items)


def upload_and_merge(client, app, path: Path, store: str, name: str) -> int:
    bid, _ = upload_branch(client, path, store_code=store, store_name="撤销测试门店")
    run_queue(app)
    batch = batch_status(client, bid)
    assert batch["status"] == "succeeded", f"{name} 合库失败: {batch.get('message') or batch.get('error_kind')}"
    return bid


def post_revoke(client, app, batch_id: int):
    """发起撤销 HTTP 流程并同步 drain，返回 (job_dict, location)。"""
    resp = client.post(f"/batches/{batch_id}/revoke")
    assert resp.status_code == 302, resp.data.decode()
    location = resp.headers["Location"]
    assert "/jobs/" in location
    job_uuid = location.rstrip("/").split("/jobs/")[1]
    run_queue(app)
    job = client.get(f"/jobs/{job_uuid}/status").get_json()["job"]
    return job, location


def db_map(db_path: Path, store: str) -> dict[str, sqlite3.Row]:
    con = connect(db_path)
    try:
        return {
            r["original_order_no"]: r
            for r in con.execute(
                "SELECT * FROM number_mappings WHERE store_code=?", (store,)
            ).fetchall()
        }
    finally:
        con.close()


def order_marker(db_path: Path, order_id: int) -> tuple[str, str]:
    """返回订单客户名与首条明细商品名（用于断言替换内容来源）。"""
    con = connect(db_path)
    try:
        o = con.execute("SELECT customer_name FROM orders WHERE id=?", (order_id,)).fetchone()
        it = con.execute(
            "SELECT product_name FROM order_items WHERE order_id=? ORDER BY line_no, id LIMIT 1",
            (order_id,),
        ).fetchone()
        return (o["customer_name"] if o else ""), (it["product_name"] if it else "")
    finally:
        con.close()


def counts(db_path: Path) -> dict[str, int]:
    con = connect(db_path)
    try:
        return {
            "orders": con.execute("SELECT COUNT(*) c FROM orders").fetchone()["c"],
            "items": con.execute("SELECT COUNT(*) c FROM order_items").fetchone()["c"],
            "mappings": con.execute("SELECT COUNT(*) c FROM number_mappings").fetchone()["c"],
            "revoked_batches": con.execute(
                "SELECT COUNT(*) c FROM merge_batches WHERE status='revoked'"
            ).fetchone()["c"],
            "revoke_jobs": con.execute(
                "SELECT COUNT(*) c FROM jobs WHERE kind='revoke_batch'"
            ).fetchone()["c"],
            "rev_ok": con.execute(
                "SELECT COUNT(*) c FROM batch_revocations WHERE status='succeeded'"
            ).fetchone()["c"],
            "rev_failed": con.execute(
                "SELECT COUNT(*) c FROM batch_revocations WHERE status='failed'"
            ).fetchone()["c"],
        }
    finally:
        con.close()


# ---------------------------------------------------------------- 1. 重叠来源 + 交错合库

def test_revoke_interleaved_overlap_replaces_earliest_and_deletes_rest(client, app, paths, tmp_path):
    _, db_path, _ = paths
    store = "ST-RVI"
    # 批次 #1（误交目标）：拥有 O1/O2/O3/O6 四个原单（它是这些原单的首次成功合库）
    b1_file = make_branch(
        tmp_path / "rv1.db", store,
        [
            ("IV-O1", "B1客户-O1", "B1商品-可乐O1", 1, 3.5),
            ("IV-O2", "B1客户-O2", "B1商品-面包O2", 1, 8.0),
            ("IV-O3", "B1客户-O3", "B1商品-幽灵O3", 1, 9.0),
            ("IV-O6", "B1客户-O6", "B1商品-最早来源竞争O6-B1", 1, 1.0),
        ],
    )
    b1 = upload_and_merge(client, app, b1_file, store, "rv1")

    # 批次 #2：与 B1 交错重叠 O2/O6，另有新单 O4；O2/O6 合库时被跳过，仅 O4 入库
    b2_file = make_branch(
        tmp_path / "rv2.db", store,
        [
            ("IV-O2", "B2客户-O2", "B2商品-正确面包O2", 2, 6.0),
            ("IV-O4", "B2客户-O4", "B2商品-新单O4", 1, 12.0),
            ("IV-O6", "B2客户-O6", "B2商品-最早接替O6-B2", 1, 2.0),
        ],
    )
    b2 = upload_and_merge(client, app, b2_file, store, "rv2")
    b2_status = batch_status(client, b2)
    assert b2_status["inserted_orders"] == 1 and b2_status["skipped_existing"] == 2

    # 批次 #3：与 B1/B2 交错重叠 O1/O4/O6；全部已在更早批次名下，0 迁入但仍成功
    b3_file = make_branch(
        tmp_path / "rv3.db", store,
        [
            ("IV-O1", "B3客户-O1", "B3商品-正确可乐O1", 3, 3.0),
            ("IV-O4", "B3客户-O4", "B3商品-不应覆盖O4", 1, 99.0),
            ("IV-O6", "B3客户-O6", "B3商品-更晚来源O6-B3", 1, 3.0),
        ],
    )
    b3 = upload_and_merge(client, app, b3_file, store, "rv3")
    assert batch_status(client, b3)["inserted_orders"] == 0

    # 撤销前记录中心订单 id 与中心单号（必须保持不变）
    con = connect(db_path)
    try:
        before_ids = {
            r["original_order_no"]: (r["order_id"], r["central_order_no"])
            for r in con.execute(
                "SELECT m.original_order_no, m.order_id, m.central_order_no "
                "FROM number_mappings m WHERE m.store_code=? ORDER BY m.original_order_no",
                (store,),
            ).fetchall()
        }
        c_before = counts(db_path)
    finally:
        con.close()
    assert set(before_ids) == {"IV-O1", "IV-O2", "IV-O3", "IV-O4", "IV-O6"}

    # 发起撤销 B1
    job, _loc = post_revoke(client, app, b1)
    assert job["status"] == "succeeded", job.get("error", "")
    result = job["result_obj"]
    # O1←B3（B2 不含 O1）；O2←B2；O6←B2（B2 早于 B3）；O3 无来源删除
    assert result["replaced_orders"] == 3
    assert result["deleted_orders"] == 1
    assert result["deleted_mappings"] == 1
    assert result["replaced_items"] == 3
    decisions = {d["original_order_no"]: d for d in result["decisions"]}
    assert decisions["IV-O1"]["action"] == "replace"
    assert decisions["IV-O1"]["successor_batch_id"] == b3
    assert decisions["IV-O2"]["successor_batch_id"] == b2
    assert decisions["IV-O6"]["successor_batch_id"] == b2  # 最早合库成功的其他批次
    assert decisions["IV-O3"]["action"] == "delete"

    # 批次状态与审计
    assert batch_status(client, b1)["status"] == "revoked"
    after = counts(db_path)
    assert after["revoked_batches"] == 1 and after["rev_ok"] == 1 and after["rev_failed"] == 0
    # 订单总数：5 - 1（O3 删除）= 4；明细：替换不改变行数（各 1 行），删除 O3 一行 → 5-1=4
    assert after["orders"] == c_before["orders"] - 1
    assert after["items"] == c_before["items"] - 1
    assert after["mappings"] == c_before["mappings"] - 1

    maps = db_map(db_path, store)
    # 中心单号与 order_id 全部保持；对照 batch_id 转归接替批次；O3 对照消失
    assert set(maps) == {"IV-O1", "IV-O2", "IV-O4", "IV-O6"}
    assert maps["IV-O1"]["order_id"] == before_ids["IV-O1"][0]
    assert maps["IV-O1"]["central_order_no"] == before_ids["IV-O1"][1] == "IV-O1"
    assert maps["IV-O1"]["batch_id"] == b3
    assert maps["IV-O2"]["order_id"] == before_ids["IV-O2"][0]
    assert maps["IV-O2"]["batch_id"] == b2
    assert maps["IV-O6"]["order_id"] == before_ids["IV-O6"][0]
    assert maps["IV-O6"]["batch_id"] == b2  # 选最早的 B2，而非更晚的 B3
    assert maps["IV-O4"]["batch_id"] == b2  # 未受影响

    # 替换后的内容确实来自所选最早接替副本
    assert order_marker(db_path, before_ids["IV-O1"][0]) == ("B3客户-O1", "B3商品-正确可乐O1")
    assert order_marker(db_path, before_ids["IV-O2"][0]) == ("B2客户-O2", "B2商品-正确面包O2")
    assert order_marker(db_path, before_ids["IV-O6"][0]) == ("B2客户-O6", "B2商品-最早接替O6-B2")
    # O4 保持 B2 原内容（B3 的覆盖副本从未入库，撤销也不应动它）
    assert order_marker(db_path, maps["IV-O4"]["order_id"]) == ("B2客户-O4", "B2商品-新单O4")

    # 被替换订单的旧详情链接（/orders/<原 id>）继续可用且展示新内容
    detail = client.get(f"/orders/{before_ids['IV-O1'][0]}")
    assert detail.status_code == 200
    body = detail.get_data(as_text=True)
    assert "B3商品-正确可乐O1" in body and "B1商品-可乐O1" not in body

    # 客服查单：同一 门店+原单号 仍命中同一中心单号，内容为替换后版本；O3 查无
    api = lookup_api(client, store, "IV-O1")
    assert api.status_code == 200
    mj = api.get_json()["mapping"]
    assert mj["central_order_no"] == "IV-O1" and mj["order_id"] == before_ids["IV-O1"][0]
    assert mj["batch_id"] == b3
    assert lookup_api(client, store, "IV-O3").status_code == 404
    page_o3 = client.get(f"/lookup?{urlencode({'store_code': store, 'original_no': 'IV-O3'})}")
    assert "未找到" in page_o3.get_data(as_text=True)

    # 完整性：无孤儿明细/悬空对照/重复中心单号；没有对照仍挂在已撤销批次下
    con = connect(db_path)
    try:
        assert con.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
        assert con.execute(
            "SELECT COUNT(*) c FROM order_items i LEFT JOIN orders o ON o.id=i.order_id WHERE o.id IS NULL"
        ).fetchone()["c"] == 0
        assert con.execute(
            "SELECT COUNT(*) c FROM number_mappings m LEFT JOIN orders o ON o.id=m.order_id WHERE o.id IS NULL"
        ).fetchone()["c"] == 0
        assert con.execute(
            "SELECT COUNT(*) c FROM number_mappings m JOIN merge_batches b ON b.id=m.batch_id "
            "WHERE b.status='revoked'"
        ).fetchone()["c"] == 0
        dup = con.execute(
            "SELECT COUNT(*) c FROM (SELECT order_no FROM orders GROUP BY order_no HAVING COUNT(*)>1)"
        ).fetchone()["c"]
        assert dup == 0
        # 审计计划可解析且记录了候选快照
        audit = con.execute(
            "SELECT plan_json FROM batch_revocations WHERE batch_id=? AND status='succeeded'", (b1,)
        ).fetchone()
        plan = json.loads(audit["plan_json"])
        assert {c["batch_id"] for c in plan["candidates"]} == {b2, b3}
    finally:
        con.close()

    # 批次页渲染撤销结果（处置表含接替批次链接与删除标记）
    page = client.get(f"/batches/{b1}")
    assert page.status_code == 200
    text = page.get_data(as_text=True)
    assert "已撤销" in text and "撤销处置明细" in text
    assert f"/batches/{b3}" in text and "整单删除" in text


# ---------------------------------------------------------------- 2. 原件异常：缺失/损坏 → 整次不生效

@pytest.mark.parametrize("anomaly", ["missing", "corrupt"])
def test_revoke_aborts_atomically_when_successor_original_unusable(client, app, paths, tmp_path, anomaly):
    _, db_path, _ = paths
    store = "ST-RVA"
    b1_file = make_branch(
        tmp_path / f"a1-{anomaly}.db", store,
        [("A-1", "目标批客户A1", "目标批商品A1", 1, 10.0),
         ("A-2", "目标批客户A2", "目标批商品A2", 1, 10.0)],
    )
    b1 = upload_and_merge(client, app, b1_file, store, "a1")
    b2_file = make_branch(
        tmp_path / f"a2-{anomaly}.db", store,
        [("A-1", "接替批客户A1", "接替批商品A1-正确", 2, 5.0)],
        store_name="撤销测试门店",
    )
    b2 = upload_and_merge(client, app, b2_file, store, "a2")

    # 破坏接替批次留存原件
    con = connect(db_path)
    try:
        succ_path = con.execute("SELECT file_path FROM merge_batches WHERE id=?", (b2,)).fetchone()["file_path"]
    finally:
        con.close()
    if anomaly == "missing":
        Path(succ_path).unlink()
    else:
        Path(succ_path).write_bytes(b"this is not a sqlite database" * 64)

    before = counts(db_path)
    job, _loc = post_revoke(client, app, b1)
    assert job["status"] == "failed"
    assert "撤销不生效" in job["error"] or "无法" in job["error"] or "缺失" in job["error"] or "损坏" in job["error"]

    after = counts(db_path)
    # 没有任何撤销成功；订单/明细/对照计数与撤销前完全一致
    assert after["rev_ok"] == before["rev_ok"] == 0
    assert after["rev_failed"] == before["rev_failed"] + 1
    assert after["orders"] == before["orders"]
    assert after["items"] == before["items"]
    assert after["mappings"] == before["mappings"]
    # 目标批次仍是 succeeded，未被标记撤销
    assert batch_status(client, b1)["status"] == "succeeded"
    # A-1 仍是目标批的旧内容、旧对照归属；客服查单结果不变
    maps = db_map(db_path, store)
    assert maps["A-1"]["batch_id"] == b1 and maps["A-2"]["batch_id"] == b1
    assert order_marker(db_path, maps["A-1"]["order_id"]) == ("目标批客户A1", "目标批商品A1")
    api = lookup_api(client, store, "A-1")
    assert api.status_code == 200 and api.get_json()["mapping"]["batch_id"] == b1
    # 批次页显示最近撤销失败告警且仍提供发起撤销表单
    page = client.get(f"/batches/{b1}")
    assert page.status_code == 200
    assert "最近一次撤销未生效" in page.get_data(as_text=True)


def test_revoke_strict_fail_closed_when_earlier_candidate_corrupt_but_later_good(client, app, paths, tmp_path):
    """更早的候选原件损坏时，即使更晚的候选完好且含原单，也不能猜测接替来源 → 整次不生效。"""
    _, db_path, _ = paths
    store = "ST-RVS"
    b1 = upload_and_merge(
        client, app,
        make_branch(tmp_path / "s1.db", store, [("S-1", "B1", "B1商品", 1, 1.0)]),
        store, "s1",
    )
    b2 = upload_and_merge(
        client, app,
        make_branch(tmp_path / "s2.db", store, [("S-1", "B2", "B2商品-最早候选", 1, 2.0)]),
        store, "s2",
    )
    upload_and_merge(
        client, app,
        make_branch(tmp_path / "s3.db", store, [("S-1", "B3", "B3商品-更晚候选", 1, 3.0)]),
        store, "s3",
    )
    con = connect(db_path)
    try:
        b2_path = con.execute("SELECT file_path FROM merge_batches WHERE id=?", (b2,)).fetchone()["file_path"]
    finally:
        con.close()
    Path(b2_path).write_bytes(b"corrupt" * 200)

    job, _ = post_revoke(client, app, b1)
    assert job["status"] == "failed"
    assert batch_status(client, b1)["status"] == "succeeded"
    maps = db_map(db_path, store)
    assert maps["S-1"]["batch_id"] == b1  # 没有发生任何转归/替换
    assert order_marker(db_path, maps["S-1"]["order_id"])[1] == "B1商品"


# ---------------------------------------------------------------- 3. 幂等 / 路由 / 重传

def test_revoke_repeat_and_reupload_revoked_return_revoked_state(client, app, paths, tmp_path):
    _, db_path, _ = paths
    store = "ST-RID"
    path = make_branch(
        tmp_path / "id.db", store,
        [("ID-1", "客户1", "商品1", 1, 10.0), ("ID-2", "客户2", "商品2", 2, 5.0)],
    )
    b1 = upload_and_merge(client, app, path, store, "id")

    job, _loc = post_revoke(client, app, b1)
    assert job["status"] == "succeeded", job.get("error", "")
    assert job["result_obj"]["deleted_orders"] == 2  # 无接替批次 → 两张都删除
    assert counts(db_path)["revoke_jobs"] == 1

    # 再次 POST 撤销：路由级幂等，302 回批次页（不是任务页），不新增撤销任务
    resp = client.post(f"/batches/{b1}/revoke")
    assert resp.status_code == 302
    assert f"/batches/{b1}" in resp.headers["Location"]
    assert "/jobs/" not in resp.headers["Location"]
    run_queue(app)  # 保险 drain
    assert counts(db_path)["revoke_jobs"] == 1

    page = client.get(f"/batches/{b1}")
    assert page.status_code == 200
    text = page.get_data(as_text=True)
    assert "已撤销" in text and "撤销处置明细" in text

    # 服务层直接重复调用同样幂等：返回首次结果，不新增成功审计
    again = revoke_batch(db_path, b1)
    assert again["already_revoked"] is True
    assert again["deleted_orders"] == 2
    assert counts(db_path)["rev_ok"] == 1

    # 同店同文件重传：仍命中首次（已撤销）批次，页面为已撤销状态
    b_again, loc2 = upload_branch(client, path, store_code=store, store_name="撤销测试门店")
    assert b_again == b1 and "reused=1" in loc2
    landing = client.get(loc2)
    assert landing.status_code == 200
    body = landing.get_data(as_text=True)
    assert "已撤销" in body and "同一文件" in body


def test_revoke_rejected_for_failed_batch(client, app, paths, tmp_path):
    bad = write_demo_orphan_bad(tmp_path / "orphan.db")
    b1, _ = upload_branch(client, bad, store_code="ST-RF", store_name="东郊便民店")
    run_queue(app)
    assert batch_status(client, b1)["status"] == "failed"

    resp = client.post(f"/batches/{b1}/revoke", follow_redirects=True)
    assert resp.status_code == 200
    assert "只有“已完成”的成功批次可以撤销" in resp.get_data(as_text=True)
    assert counts(paths[1])["revoke_jobs"] == 0
    assert batch_status(client, b1)["status"] == "failed"


def test_revoke_unknown_batch_404(client):
    resp = client.post("/batches/999999/revoke")
    assert resp.status_code == 404


# ---------------------------------------------------------------- 4. 撤销链：接替批次自身再撤销

def test_revoke_chain_transfer_then_revoke_successor_deletes(client, app, paths, tmp_path):
    _, db_path, _ = paths
    store = "ST-RCH"
    b1 = upload_and_merge(
        client, app,
        make_branch(tmp_path / "ch1.db", store, [("CH-1", "初代客户", "初代商品", 1, 1.0)]),
        store, "ch1",
    )
    b2 = upload_and_merge(
        client, app,
        make_branch(tmp_path / "ch2.db", store, [("CH-1", "接替客户", "接替商品", 1, 2.0)]),
        store, "ch2",
    )
    # 第一次撤销 B1：CH-1 由 B2 替换，对照转归 B2，订单 id 不变
    job1, _ = post_revoke(client, app, b1)
    assert job1["status"] == "succeeded", job1.get("error", "")
    assert job1["result_obj"]["replaced_orders"] == 1
    maps = db_map(db_path, store)
    order_id = maps["CH-1"]["order_id"]
    assert maps["CH-1"]["batch_id"] == b2
    assert order_marker(db_path, order_id) == ("接替客户", "接替商品")

    # 第二次撤销 B2（现在 CH-1 归在 B2 名下；B1 已撤销不在候选集）→ 无有效来源 → 删除
    job2, _ = post_revoke(client, app, b2)
    assert job2["status"] == "succeeded", job2.get("error", "")
    assert job2["result_obj"]["deleted_orders"] == 1
    assert job2["result_obj"]["deleted_mappings"] == 1

    con = connect(db_path)
    try:
        assert con.execute("SELECT COUNT(*) c FROM orders WHERE id=?", (order_id,)).fetchone()["c"] == 0
        assert con.execute("SELECT COUNT(*) c FROM number_mappings WHERE store_code=?", (store,)).fetchone()["c"] == 0
        statuses = [r["status"] for r in con.execute(
            "SELECT status FROM merge_batches WHERE id IN (?,?) ORDER BY id", (b1, b2)
        ).fetchall()]
        assert statuses == ["revoked", "revoked"]
    finally:
        con.close()
    assert lookup_api(client, store, "CH-1").status_code == 404
    assert client.get(f"/orders/{order_id}").status_code == 404


# ---------------------------------------------------------------- 5. 任务等待字段与页面

def test_revoke_job_records_wait_and_renders_job_page(client, app, paths, tmp_path):
    store = "ST-RW"
    b1 = upload_and_merge(
        client, app,
        make_branch(tmp_path / "w.db", store, [("W-1", "等待客户", "等待商品", 1, 1.0)]),
        store, "w",
    )
    # 在撤销任务前先排一个开单任务，验证 FIFO 串行与等待计时字段
    order_job = app.queue.enqueue(
        "create_order",
        {"customer_name": "排队前开单", "items": [
            {"product_name": "队列商品", "sku": "Q-1", "quantity": 1, "unit_price": 1.0}]},
    )
    rev_job = app.queue.enqueue("revoke_batch", {"batch_id": b1})
    processed = app.queue.drain()
    assert processed >= 2

    job = client.get(f"/jobs/{rev_job['job_uuid']}/status").get_json()["job"]
    assert job["status"] == "succeeded", job.get("error", "")
    assert job["kind"] == "revoke_batch"
    assert job["queue_wait_ms"] >= 0
    assert job["total_wait_ms"] >= job["queue_wait_ms"]
    assert job["result_obj"]["deleted_orders"] == 1  # 无接替批次

    page = client.get(f"/jobs/{rev_job['job_uuid']}")
    assert page.status_code == 200
    text = page.get_data(as_text=True)
    assert "批次撤销任务" in text and "实际等待时长" in text
    assert f"/batches/{b1}" in text

    # 前置开单也成功
    oj = client.get(f"/jobs/{order_job['job_uuid']}/status").get_json()["job"]
    assert oj["status"] == "succeeded", oj.get("error", "")


# ---------------------------------------------------------------- 6. 旧库迁移（Compose 持久化 volume 升级）

LEGACY_BATCH_DDL = """
CREATE TABLE merge_batches (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_uuid      TEXT NOT NULL UNIQUE,
    store_code      TEXT NOT NULL,
    store_name      TEXT NOT NULL DEFAULT '',
    filename        TEXT NOT NULL,
    file_path       TEXT NOT NULL,
    file_sha256     TEXT NOT NULL,
    file_size       INTEGER NOT NULL DEFAULT 0,
    status          TEXT NOT NULL DEFAULT 'queued',
    error_kind      TEXT NOT NULL DEFAULT '',
    message         TEXT NOT NULL DEFAULT '',
    total_orders    INTEGER NOT NULL DEFAULT 0,
    total_items     INTEGER NOT NULL DEFAULT 0,
    inserted_orders INTEGER NOT NULL DEFAULT 0,
    inserted_items  INTEGER NOT NULL DEFAULT 0,
    renumbered      INTEGER NOT NULL DEFAULT 0,
    skipped_existing INTEGER NOT NULL DEFAULT 0,
    mappings_count  INTEGER NOT NULL DEFAULT 0,
    job_id          INTEGER,
    created_at      TEXT NOT NULL,
    started_at      TEXT,
    finished_at     TEXT,
    UNIQUE (store_code, file_sha256)
);
"""


def test_init_db_migrates_legacy_schema_and_revoke_works_on_it(tmp_path):
    """模拟上一版 Docker Compose 持久化的 data/central.db（无撤销列/审计表）。"""
    legacy_db = tmp_path / "legacy" / "central.db"
    legacy_db.parent.mkdir(parents=True)
    raw = sqlite3.connect(str(legacy_db))
    try:
        raw.executescript(LEGACY_BATCH_DDL)
        raw.commit()
    finally:
        raw.close()

    # 应用启动建表 + 增量迁移
    init_db(legacy_db)

    con = connect(legacy_db)
    try:
        cols = {r["name"] for r in con.execute("PRAGMA table_info(merge_batches)")}
        assert {"revoked_at", "revoke_job_id", "revoke_summary"} <= cols
        assert con.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='batch_revocations'"
        ).fetchone()[0] == 1
    finally:
        con.close()

    # 迁移后的旧库上，合库 → 撤销（无接替来源，整单删除）全链路可用
    branch = make_branch(
        tmp_path / "legacy_branch.db", "ST-LEG", [("L-1", "迁移客户", "迁移商品", 1, 1.0)]
    )
    digest = sha256_file(branch)
    bid = create_batch(
        legacy_db, store_code="ST-LEG", store_name="迁移门店", filename="legacy_branch.db",
        file_path=branch, sha256=digest, file_size=branch.stat().st_size,
    )
    merged = run_merge(legacy_db, bid)
    assert merged["inserted_orders"] == 1
    result = revoke_batch(legacy_db, bid)
    assert result["deleted_orders"] == 1 and result["deleted_mappings"] == 1
    con = connect(legacy_db)
    try:
        assert con.execute("SELECT status FROM merge_batches WHERE id=?", (bid,)).fetchone()["status"] == "revoked"
        assert con.execute("SELECT COUNT(*) c FROM orders").fetchone()["c"] == 0
        assert con.execute(
            "SELECT COUNT(*) c FROM batch_revocations WHERE status='succeeded'"
        ).fetchone()["c"] == 1
        assert con.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    finally:
        con.close()
