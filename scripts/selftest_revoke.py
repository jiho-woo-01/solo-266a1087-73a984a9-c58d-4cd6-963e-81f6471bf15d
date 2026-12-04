#!/usr/bin/env python3
"""撤销功能端到端自测：用与 Dockerfile 相同的 gunicorn 入口启动真实网页，验证

  1. 重叠来源 + 交错合库：三个订单集合交叉的成功批次，撤销最早误交批时
     按“最早合库成功的其他未撤销批次”逐单替换内容/明细、对照转归、中心单号与
     详情链接不变；无接替来源的订单连同明细/对照删除；
  2. 重复撤销 / 同店同文件重传均回到“已撤销”状态且不新增任务；
  3. 排队语义：大合库 processing 期间提交撤销任务与网页开单，二者 FIFO 排队成功，
     撤销任务页记录真实 total_wait_ms；
  4. 原件异常：接替批次留存分库被损坏 → 撤销任务失败、整次不生效、原批仍成功、数据不变；
  5. 收尾完整性与撤销不变量。

用法：
    python scripts/selftest_revoke.py
    python scripts/selftest_revoke.py --base-url http://127.0.0.1:8000 --db /path/central.db
"""
from __future__ import annotations

import argparse
import json
import os
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

REPO = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))

from app.samplegen import write_branch


class Report:
    def __init__(self) -> None:
        self.checks: list[dict] = []

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""), flush=True)
        return bool(ok)

    @property
    def passed(self) -> bool:
        return all(c["ok"] for c in self.checks)


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_health(base: str, proc: subprocess.Popen | None = None, timeout: float = 60) -> None:
    t0 = time.time()
    while time.time() - t0 < timeout:
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"server exited early with code {proc.returncode}")
        try:
            if requests.get(f"{base}/api/health", timeout=3).json().get("ok"):
                return
        except requests.RequestException:
            pass
        time.sleep(0.5)
    raise TimeoutError("health timeout")


def wait_batch(base: str, batch_id: int, timeout: float = 180) -> dict:
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        last = requests.get(f"{base}/batches/{batch_id}/status", timeout=10).json()["batch"]
        if last["status"] in ("succeeded", "failed"):
            return last
        time.sleep(0.2)
    raise TimeoutError(f"batch {batch_id}: {last}")


def wait_job(base: str, uuid_: str, timeout: float = 180) -> dict:
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        last = requests.get(f"{base}/jobs/{uuid_}/status", timeout=10).json()["job"]
        if last["status"] in ("succeeded", "failed"):
            return last
        time.sleep(0.2)
    raise TimeoutError(f"job {uuid_}: {last}")


def upload_file(base: str, path: Path, store: str, store_name: str = "撤销E2E门店") -> tuple[int, str]:
    with open(path, "rb") as fh:
        r = requests.post(
            f"{base}/merge/upload",
            data={"store_code": store, "store_name": store_name},
            files={"branch_file": (path.name, fh, "application/octet-stream")},
            allow_redirects=False, timeout=300,
        )
    if r.status_code not in (302, 303):
        raise AssertionError(f"upload {path.name} -> {r.status_code}: {r.text[:300]}")
    loc = r.headers["Location"]
    return int(loc.split("/batches/")[1].split("?")[0]), loc


def revoke_location(base: str, batch_id: int) -> str:
    r = requests.post(f"{base}/batches/{batch_id}/revoke", allow_redirects=False, timeout=30)
    if r.status_code not in (302, 303):
        raise AssertionError(f"revoke #{batch_id} -> {r.status_code}: {r.text[:300]}")
    return r.headers["Location"]


def write_marker_branch(path: Path, store: str, specs: list[tuple]) -> Path:
    """specs: (原单号, 客户标记, 商品标记, 数量, 单价)，每单 1 条明细。"""
    orders, items = [], []
    for i, (no, customer, product, qty, price) in enumerate(specs, start=1):
        amount = round(float(qty) * float(price), 2)
        orders.append({
            "order_no": no, "customer_name": customer, "contact": "",
            "total_amount": amount, "status": "已完成",
            "order_time": "2026-12-01 09:00:00", "remark": f"e2e-{product}",
        })
        items.append({
            "order_no": no, "line_no": 1, "sku": f"E2E-{i:03d}",
            "product_name": product, "quantity": qty, "unit_price": price, "amount": amount,
        })
    return write_branch(path, store_code=store, store_name="撤销E2E门店", orders=orders, items=items)


def lookup(base: str, store: str, no: str) -> tuple[int, dict]:
    r = requests.get(f"{base}/api/lookup", params={"store_code": store, "original_no": no}, timeout=10)
    return r.status_code, (r.json().get("mapping") if r.status_code == 200 else {})


def spawn_server(workdir: Path, port: int):
    data_dir, upload_dir = workdir / "data", workdir / "uploads"
    data_dir.mkdir(parents=True, exist_ok=True)
    upload_dir.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env.update({
        "CENTRAL_DB": str(data_dir / "central.db"),
        "UPLOAD_DIR": str(upload_dir),
        "SEED_DEMO": "0",
        "RUN_QUEUE_WORKER": "1",
        "MAX_UPLOAD_MB": "128",
        "PYTHONPATH": str(REPO),
        "TZ": "Asia/Shanghai",
    })
    log_fh = open(workdir / "server.log", "wb")  # noqa: SIM115 - 子进程日志，finally 关闭
    cmd = [
        sys.executable, "-m", "gunicorn", "-w", "1", "-k", "gthread", "--threads", "16",
        "-b", f"127.0.0.1:{port}", "--timeout", "300",
        "--access-logfile", "-", "--error-logfile", str(workdir / "gunicorn-error.log"),
        "wsgi:app",
    ]
    proc = subprocess.Popen(cmd, cwd=str(REPO), env=env, stdout=log_fh, stderr=subprocess.STDOUT)
    base = f"http://127.0.0.1:{port}"
    wait_health(base, proc)
    return proc, base, data_dir / "central.db", log_fh


def run_scenarios(base: str, db_path: Path, workdir: Path, rep: Report) -> None:
    h = requests.get(f"{base}/api/health", timeout=10).json()
    rep.check("健康检查 worker 存活", h.get("ok") is True and h.get("worker_alive") is True, json.dumps(h, ensure_ascii=False))

    # ------------------------------------------------------------ 1. 重叠来源 + 交错合库
    store = "ST-RVE"
    f1 = write_marker_branch(workdir / "rv1.db", store, [
        ("E-O1", "B1客户O1", "E2E-B1商品-可乐O1", 1, 3.5),
        ("E-O2", "B1客户O2", "E2E-B1商品-面包O2", 1, 8.0),
        ("E-O3", "B1客户O3", "E2E-B1商品-幽灵O3", 1, 9.0),
        ("E-O6", "B1客户O6", "E2E-B1商品-O6", 1, 1.0),
    ])
    b1, _ = upload_file(base, f1, store)
    rep.check("交错场景 B1（误交目标）合库成功 4 单", wait_batch(base, b1)["inserted_orders"] == 4, f"batch=#{b1}")

    f2 = write_marker_branch(workdir / "rv2.db", store, [
        ("E-O2", "B2客户O2", "E2E-B2商品-正确面包O2", 2, 6.0),
        ("E-O4", "B2客户O4", "E2E-B2商品-新单O4", 1, 12.0),
        ("E-O6", "B2客户O6", "E2E-B2商品-最早接替O6-B2", 1, 2.0),
    ])
    b2, _ = upload_file(base, f2, store)
    rb2 = wait_batch(base, b2)
    rep.check("交错场景 B2 仅新单 O4 入库、2 张重叠跳过",
              rb2["inserted_orders"] == 1 and rb2["skipped_existing"] == 2, f"batch=#{b2} {rb2.get('message')}")

    f3 = write_marker_branch(workdir / "rv3.db", store, [
        ("E-O1", "B3客户O1", "E2E-B3商品-正确可乐O1", 3, 3.0),
        ("E-O4", "B3客户O4", "E2E-B3商品-不应覆盖O4", 1, 99.0),
        ("E-O6", "B3客户O6", "E2E-B3商品-更晚来源O6-B3", 1, 3.0),
    ])
    b3, _ = upload_file(base, f3, store)
    rb3 = wait_batch(base, b3)
    rep.check("交错场景 B3 三张全部已在更早批次名下（0 迁入仍成功）",
              rb3["status"] == "succeeded" and rb3["inserted_orders"] == 0, f"batch=#{b3}")

    con = sqlite3.connect(str(db_path))
    try:
        before = {
            r[0]: (r[1], r[2]) for r in con.execute(
                "SELECT m.original_order_no, m.order_id, m.central_order_no "
                "FROM number_mappings m WHERE m.store_code=?", (store,))
        }
    finally:
        con.close()
    rep.check("撤销前 5 个原单均有对照", set(before) == {"E-O1", "E-O2", "E-O3", "E-O4", "E-O6"}, str(sorted(before)))

    loc = revoke_location(base, b1)
    ruuid = loc.rstrip("/").split("/jobs/")[1]
    rj = wait_job(base, ruuid)
    res = rj.get("result_obj", {})
    rep.check("撤销 B1 任务成功（替换 3 / 删除 1）",
              rj["status"] == "succeeded" and res.get("replaced_orders") == 3
              and res.get("deleted_orders") == 1 and res.get("deleted_mappings") == 1,
              f"status={rj['status']} res={json.dumps(res, ensure_ascii=False)[:400]} err={rj.get('error','')[:200]}")
    decisions = {d["original_order_no"]: d for d in res.get("decisions", [])}
    rep.check("接替选择符合“最早合库成功”：O1←B3、O2←B2、O6←B2（非更晚 B3）、O3 删除",
              decisions.get("E-O1", {}).get("successor_batch_id") == b3
              and decisions.get("E-O2", {}).get("successor_batch_id") == b2
              and decisions.get("E-O6", {}).get("successor_batch_id") == b2
              and decisions.get("E-O3", {}).get("action") == "delete",
              json.dumps(decisions, ensure_ascii=False)[:500])

    code, m1 = lookup(base, store, "E-O1")
    rep.check("E-O1 同中心单号/同订单ID，对照转归 B3",
              code == 200 and m1.get("central_order_no") == "E-O1"
              and m1.get("order_id") == before["E-O1"][0] and m1.get("batch_id") == b3,
              json.dumps(m1, ensure_ascii=False)[:300])
    _, m2 = lookup(base, store, "E-O2")
    _, m6 = lookup(base, store, "E-O6")
    _, m4 = lookup(base, store, "E-O4")
    code3, _ = lookup(base, store, "E-O3")
    rep.check("E-O2→B2、E-O6→B2、E-O4 仍归 B2、E-O3 查无 404",
              m2.get("batch_id") == b2 and m6.get("batch_id") == b2 and m4.get("batch_id") == b2 and code3 == 404,
              f"O2={m2.get('batch_id')} O6={m6.get('batch_id')} O4={m4.get('batch_id')} O3http={code3}")

    detail = requests.get(f"{base}/orders/{before['E-O1'][0]}", timeout=10).text
    rep.check("原详情链接仍可用且内容已替换为 B3 副本（含 B3 商品、不含 B1 商品）",
              "E2E-B3商品-正确可乐O1" in detail and "E2E-B1商品-可乐O1" not in detail, "")
    detail6 = requests.get(f"{base}/orders/{m6['order_id']}", timeout=10).text
    rep.check("O6 替换为最早候选 B2 内容而非 B3",
              "E2E-B2商品-最早接替O6-B2" in detail6 and "E2E-B3商品-更晚来源O6-B3" not in detail6, "")

    bp = requests.get(f"{base}/batches/{b1}", timeout=10).text
    rep.check("B1 批次页显示已撤销与处置明细",
              requests.get(f"{base}/batches/{b1}/status", timeout=10).json()["batch"]["status"] == "revoked"
              and "已撤销" in bp and "撤销处置明细" in bp and f"/batches/{b3}" in bp, "")

    loc2 = revoke_location(base, b1)  # 路由级重复撤销：直接回批次页
    rep.check("重复撤销返回批次页而非新任务页", f"/batches/{b1}" in loc2 and "/jobs/" not in loc2, loc2)
    with sqlite3.connect(str(db_path)) as c:
        n_rev_jobs = c.execute("SELECT COUNT(*) FROM jobs WHERE kind='revoke_batch' AND payload LIKE ?",
                               (f'%"batch_id": {b1}%',)).fetchone()[0]
    rep.check("B1 的撤销任务只有 1 个（重复点击未入队）", n_rev_jobs == 1, f"revoke_jobs={n_rev_jobs}")

    loc3 = upload_file(base, f1, store)[1]
    landing = requests.get(f"{base}{loc3}", timeout=10).text
    rep.check("撤销后同店同文件重传回到已撤销 B1（reused=1 且页面含已撤销）",
              f"/batches/{b1}" in loc3 and "reused=1" in loc3 and "已撤销" in landing, loc3)

    # ------------------------------------------------------------ 2. 排队：核查/撤销期间继续受理
    qstore = "ST-RVQ"
    qt = write_marker_branch(workdir / "rvq_t.db", qstore, [
        ("Q-1", "排队目标旧客户", "E2E-QT-OLD-商品", 1, 1.0),
        ("Q-9", "排队目标幽灵", "E2E-Q9-删除", 1, 1.0),
    ])
    bt, _ = upload_file(base, qt, qstore)
    wait_batch(base, bt)
    qs = write_marker_branch(workdir / "rvq_s.db", qstore, [
        ("Q-1", "排队接替新客户", "E2E-QS-NEW-正确商品", 2, 4.0),
    ])
    bs, _ = upload_file(base, qs, qstore)
    rbs = wait_batch(base, bs)
    rep.check("排队场景前置：目标批与接替批均成功（接替批重叠单跳过）",
              rbs["status"] == "succeeded", f"bt=#{bt} bs=#{bs} {rbs.get('message')}")

    busy = workdir / "rvq_busy.db"
    from app.samplegen import write_stress_branch  # 局部导入避免顶部依赖顺序问题
    write_stress_branch(busy, "ST-RVB", order_count=8000, items_per_order=2)
    bb, _ = upload_file(base, busy, "ST-RVB", "排队压测门店")
    t0 = time.time()
    while time.time() - t0 < 15:
        st = requests.get(f"{base}/batches/{bb}/status", timeout=10).json()["batch"]["status"]
        if st == "processing":
            break
        if st in ("succeeded", "failed"):
            break
        time.sleep(0.05)
    rep.check("大合库已进入 processing（制造排队窗口）", st == "processing", f"status={st}")

    outcomes: dict[str, object] = {}

    def do_revoke():
        try:
            loc = revoke_location(base, bt)
            outcomes["rev_loc"] = loc
            outcomes["rev_uuid"] = loc.rstrip("/").split("/jobs/")[1]
        except Exception as exc:  # noqa: BLE001
            outcomes["rev_err"] = f"{type(exc).__name__}: {exc}"

    def do_order():
        data = [("order_no", ""), ("customer_name", "撤销排队期间开单"), ("contact", ""), ("remark", "rv-e2e")]
        for name, sku, qty, price in [("排队商品", "RQ-1", "1", "12.5")]:
            data += [("item_product_name", name), ("item_sku", sku),
                     ("item_quantity", qty), ("item_unit_price", price)]
        r = requests.post(f"{base}/orders", data=data, allow_redirects=False, timeout=120)
        outcomes["order_uuid"] = r.headers["Location"].rstrip("/").split("/jobs/")[1]

    with ThreadPoolExecutor(max_workers=2) as pool:
        fut_r = pool.submit(do_revoke)
        time.sleep(0.15)  # 保证撤销任务先入队，开单紧随其后形成 FIFO 梯度
        fut_o = pool.submit(do_order)
        fut_r.result(timeout=60)
        fut_o.result(timeout=60)

    rj_q = wait_job(base, outcomes["rev_uuid"], timeout=240)
    oj_q = wait_job(base, outcomes["order_uuid"], timeout=240)
    rres_q = rj_q.get("result_obj", {})
    print(f"  撤销排队等待 total_wait={rj_q.get('total_wait_ms')}ms queue_wait={rj_q.get('queue_wait_ms')}ms "
          f"process={rj_q.get('process_ms')}ms", flush=True)
    print(f"  并发开单等待 total_wait={oj_q.get('total_wait_ms')}ms queue_wait={oj_q.get('queue_wait_ms')}ms "
          f"status={oj_q.get('status')}", flush=True)
    rep.check("大合库期间提交的撤销任务成功（替换 Q-1、删除 Q-9）",
              rj_q["status"] == "succeeded" and rres_q.get("replaced_orders") == 1
              and rres_q.get("deleted_orders") == 1,
              f"status={rj_q['status']} res={json.dumps(rres_q, ensure_ascii=False)[:300]} err={rj_q.get('error','')[:200]}")
    rep.check("撤销任务记录真实等待时长且确有排队（queue_wait >= 50ms）",
              isinstance(rj_q.get("total_wait_ms"), int) and rj_q["total_wait_ms"] >= 0
              and (rj_q.get("queue_wait_ms") or 0) >= 50,
              f"queue_wait={rj_q.get('queue_wait_ms')} total={rj_q.get('total_wait_ms')}")
    rep.check("撤销期间并发提交的网页开单成功", oj_q["status"] == "succeeded",
              f"status={oj_q.get('status')} err={oj_q.get('error','')[:200]}")
    job_page = requests.get(f"{base}/jobs/{outcomes['rev_uuid']}", timeout=10).text
    rep.check("撤销任务页渲染任务类型与实际等待时长", "批次撤销任务" in job_page and "实际等待时长" in job_page, "")
    code_q1, m_q1 = lookup(base, qstore, "Q-1")
    q1_detail = requests.get(f"{base}/orders/{m_q1.get('order_id')}", timeout=10).text if code_q1 == 200 else ""
    code_q9, _ = lookup(base, qstore, "Q-9")
    rep.check("排队场景撤销结果正确：Q-1 内容替换为接替副本、Q-9 查无",
              code_q1 == 200 and "E2E-QS-NEW-正确商品" in q1_detail and "E2E-QT-OLD-商品" not in q1_detail
              and m_q1.get("batch_id") == bs and code_q9 == 404,
              f"Q1http={code_q1} batch={m_q1.get('batch_id')} Q9http={code_q9}")
    wait_batch(base, bb, timeout=240)  # 确保压测合库收尾，避免影响后续计数

    # ------------------------------------------------------------ 3. 原件异常 → 整次不生效
    astore = "ST-RVA"
    at = write_marker_branch(workdir / "rva_t.db", astore, [
        ("A-1", "异常目标客户A1", "E2E-A1-目标商品", 1, 10.0),
        ("A-2", "异常目标客户A2", "E2E-A2-目标商品", 1, 10.0),
    ])
    ta, _ = upload_file(base, at, astore)
    wait_batch(base, ta)
    asf = write_marker_branch(workdir / "rva_s.db", astore, [
        ("A-1", "异常接替客户A1", "E2E-A1-接替正确商品", 2, 5.0),
    ])
    tsa, _ = upload_file(base, asf, astore)
    wait_batch(base, tsa)
    with sqlite3.connect(str(db_path)) as c:
        succ_path = c.execute("SELECT file_path FROM merge_batches WHERE id=?", (tsa,)).fetchone()[0]
    Path(succ_path).write_bytes(b"this branch original is corrupted" * 64)

    loc_a = revoke_location(base, ta)
    auuid = loc_a.rstrip("/").split("/jobs/")[1]
    rj_a = wait_job(base, auuid, timeout=60)
    rep.check("原件损坏时撤销任务失败并提示整次不生效",
              rj_a["status"] == "failed" and "撤销不生效" in (rj_a.get("error") or ""),
              f"error={(rj_a.get('error') or '')[:300]}")
    batch_ta = requests.get(f"{base}/batches/{ta}/status", timeout=10).json()["batch"]
    rep.check("撤销失败后原批次仍为 succeeded（未标记 revoked）", batch_ta["status"] == "succeeded", batch_ta["status"])
    code_a1, m_a1 = lookup(base, astore, "A-1")
    a1_detail = requests.get(f"{base}/orders/{m_a1['order_id']}", timeout=10).text if code_a1 == 200 else ""
    rep.check("失败撤销未改动任何数据：A-1 仍归原批且内容为旧副本",
              code_a1 == 200 and m_a1.get("batch_id") == ta and "E2E-A1-目标商品" in a1_detail
              and "E2E-A1-接替正确商品" not in a1_detail,
              f"http={code_a1} batch={m_a1.get('batch_id')}")
    apage = requests.get(f"{base}/batches/{ta}", timeout=10).text
    rep.check("批次页展示最近撤销失败告警且仍可重新发起", "最近一次撤销未生效" in apage and "/revoke" in apage, "")
    with sqlite3.connect(str(db_path)) as c:
        n_failed_audit = c.execute(
            "SELECT COUNT(*) FROM batch_revocations WHERE batch_id=? AND status='failed'", (ta,)).fetchone()[0]
        n_revoked_a = c.execute(
            "SELECT COUNT(*) FROM merge_batches WHERE store_code=? AND status='revoked'", (astore,)).fetchone()[0]
    rep.check("失败审计留痕 1 条且 ST-RVA 无撤销批次", n_failed_audit == 1 and n_revoked_a == 0,
              f"failed_audit={n_failed_audit} revoked={n_revoked_a}")

    # ------------------------------------------------------------ 4. 完整性与不变量
    with sqlite3.connect(str(db_path)) as c:
        integ = c.execute("PRAGMA integrity_check").fetchone()[0]
        orphan_items = c.execute(
            "SELECT COUNT(*) FROM order_items i LEFT JOIN orders o ON o.id=i.order_id WHERE o.id IS NULL").fetchone()[0]
        map_orphan = c.execute(
            "SELECT COUNT(*) FROM number_mappings m LEFT JOIN orders o ON o.id=m.order_id WHERE o.id IS NULL").fetchone()[0]
        dup_nos = c.execute(
            "SELECT COUNT(*) FROM (SELECT order_no FROM orders GROUP BY order_no HAVING COUNT(*)>1)").fetchone()[0]
        map_on_revoked = c.execute(
            "SELECT COUNT(*) FROM number_mappings m JOIN merge_batches b ON b.id=m.batch_id WHERE b.status='revoked'").fetchone()[0]
        rev_batches = c.execute("SELECT COUNT(*) FROM merge_batches WHERE status='revoked'").fetchone()[0]
        rev_audits_ok = c.execute("SELECT COUNT(*) FROM batch_revocations WHERE status='succeeded'").fetchone()[0]
    rep.check("SQLite integrity_check=ok", integ == "ok", integ)
    rep.check("无孤儿明细/悬空对照/重复中心单号",
              orphan_items == 0 and map_orphan == 0 and dup_nos == 0,
              f"items={orphan_items} maps={map_orphan} dup={dup_nos}")
    rep.check("没有对照挂在已撤销批次下；成功撤销审计与撤销批次数一致",
              map_on_revoked == 0 and rev_batches == 2 and rev_audits_ok == 2,
              f"map_on_revoked={map_on_revoked} rev_batches={rev_batches} audits_ok={rev_audits_ok}")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url")
    parser.add_argument("--db")
    args = parser.parse_args()

    rep = Report()
    workdir = Path(tempfile.mkdtemp(prefix="revoke-selftest-"))
    print(f"revoke selftest workdir: {workdir}", flush=True)
    proc = None
    log_fh = None
    db_path = Path(args.db) if args.db else None
    try:
        if args.base_url:
            base = args.base_url.rstrip("/")
            wait_health(base)
            if db_path is None:
                print("警告：未提供 --db，将跳过直接计数/原件破坏类场景的部分 DB 断言", flush=True)
            print(f"using external server {base}", flush=True)
        else:
            port = free_port()
            proc, base, db_path, log_fh = spawn_server(workdir, port)
            print(f"gunicorn started at {base} (db={db_path})", flush=True)
        if db_path is None:
            raise RuntimeError("本脚本需要临时拉起的服务或 --db 参数以执行原件异常场景")
        run_scenarios(base, db_path, workdir, rep)
    except Exception as exc:  # noqa: BLE001
        rep.check("撤销自测脚本未发生异常", False, f"{type(exc).__name__}: {exc}")
        import traceback
        traceback.print_exc()
        if proc is not None:
            err_log = workdir / "gunicorn-error.log"
            if err_log.exists():
                print("---- gunicorn error log tail ----")
                print(err_log.read_text(errors="replace")[-3000:])
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)
        if log_fh is not None:
            log_fh.close()
        report_path = workdir / "revoke-report.json"
        report_path.write_text(json.dumps(rep.checks, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"\n报告 JSON: {report_path}", flush=True)

    passed = sum(1 for c in rep.checks if c["ok"])
    total = len(rep.checks)
    print(f"\n==== REVOKE SELFTEST {passed}/{total} checks {'PASSED' if rep.passed else 'FAILED'} ====", flush=True)
    return 0 if rep.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
