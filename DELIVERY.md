# 交付说明：门店订单合库台

> 任务：门店停用独立 SQLite 订单库后，用 Flask 做合库页，上传仅含订单/明细两张表的分库；
> 只给与中心重号的旧单换号、明细随原单迁入；孤儿明细整批不生效；合库期间可网页开单且可排队、
> 页面显示实际等待时长；按入库先后判定重号；同店同文件重传返回首次对照；提供 Docker Compose
> 与演示样例；交付前自测并发开单、合库失败、重传并说明实现/实测/未完成项。

## 一、实现内容

### 1. 应用与页面（Flask + 原生 SQLite + 少量原生 JS，无外部 CDN 依赖）

- `app/routes.py`：合库上传页 `/`、批次页 `/batches/<id>`（统计 + 对照表分页/搜索 + 轮询 JSON）、
  客服查单页 `/lookup` 与 JSON `/api/lookup`、中心开单页 `/orders/new` 与提交 `POST /orders`、
  任务页 `/jobs/<uuid>`（实时计时）、订单列表/详情、`/api/health`、`/api/queue`、友好 404/413 页。
- `app/templates/`（9 个中文模板）+ `app/static/style.css`、`app/static/app.js`
  （明细行动态增删与合计、任务/批次状态轮询、等待秒数实时跳动与终态实际时长）。

### 2. 合库核心规则（`app/services.py`）

- **严格分库校验** `inspect_branch`：以 `mode=ro` 只读打开上传文件；识别 `orders`/`order_items`
  （兼容 `order/订单`、`items/order_details/明细` 等别名与常见列名）；要求用户表恰好两张
  （多出表拒绝）、必需单号/关联列存在、订单内原单号唯一；
  做**孤儿明细检查**：任一明细的 `order_no` 不在订单原单号集合中即抛 `OrphanDetailError`，
  并列出缺失单号与数量。非 SQLite 文件给友好 schema 错误。
- **原子合库** `run_merge`：校验全部在事务外完成；写入在单个 `BEGIN IMMEDIATE` 事务内完成
  （订单 → 明细 → 单号对照 → 批次统计），任何异常 `ROLLBACK`，订单/明细/对照三类数据均不生效；
  批次自身状态落为 `failed` 并记录 `error_kind` 与中文原因。
- **重号换号**：事务开始时快照中心全部 `order_no`；遍历分库订单（文件顺序）：
  - 原号不与中心（含本批已分配）撞号 → **保留原号**作为中心单号；
  - 撞号 → 换为 `原单号-门店编码`，仍撞则追加 `-2/-3`；
  - 每张迁入单（含未换号）都写一条 `number_mappings(store_code, original_order_no → central_order_no)`，
    这是客服“门店+原单号”查单的依据；明细按 `order_no` 分组随单插入。
- **入库先后**：重号判定只认合库时刻中心库已提交的单号；网页先开的中心单、更早成功批次的单号
  在先保留，后来的旧单换号。网页显式指定已存在单号开单会失败回滚并提示“已存在（更早入库）”，
  留空则按 `C+yyyyMMdd+6 位序列` 自动生成。
- **幂等重传**：`merge_batches` 上 `UNIQUE(store_code, file_sha256)`；上传先算 SHA-256，
  同门店同字节文件直接 302 到**首次批次**并带 `?reused=1`，页面显示“首次记录·重复上传”；
  并发重传撞唯一约束时回查首次批次跳转；重复上传的临时文件会清理。
- 额外稳健性：同一门店同一原单若已被更早的**不同文件**批次迁入，按入库在先跳过并计
  `skipped_existing`，不产生重复对照。

### 3. 排队与实际等待（`app/queue.py`）

- `jobs` 表持久化任务（`create_order` / `merge`），提交即落库；单 worker 线程按 FIFO 串行执行，
  与合库大事务天然互斥，SQLite 写路径无锁竞争报错（WAL + `busy_timeout=60s`）。
- 记录 `enqueued_ms/started_ms/finished_ms` 与 `queue_wait_ms`（排队）、`process_ms`（处理）、
  `total_wait_ms`（提交→完成，即页面展示的“实际等待时长”）；任务页 JS 在终态前按提交时间戳
  每 100ms 刷新计时，终态显示实测秒数与排队/处理分解。
- 任务领取用 `UPDATE ... WHERE status='queued'` 原子占位；进程重启把残留 `running` 重置为
  `queued` 并恢复队列（合库/开单均事务化，重跑安全）。

### 4. 部署与样例

- `Dockerfile`（python:3.12-slim，安装 requirements，CMD 即自测所用的
  `gunicorn -w 1 -k gthread --threads 8 -b 0.0.0.0:8000 wsgi:app`）；
- `docker-compose.yml`（端口 8000、`./data:/app/data` 持久化、`SEED_DEMO=1`、健康检查、
  `restart: unless-stopped`）；
- `samples/` 三个随仓库分发的分库（由 `app/samplegen.py` + `scripts/make_samples.py` 确定性生成）：
  `branch_store_01.db`（ST01，21 单/37 明细，含与种子中心单重号的 `SO-1001`）、
  `branch_store_02.db`（ST02，16 单/37 明细，含 `SO-1002`）、
  `branch_bad_orphan.db`（ST03，3 单 7 明细，含孤儿单号 `ST03-GHOST-9`）；
  另有 `samples/README.md` 演示脚本。
- 自测资产：`tests/`（15 个 pytest）、`scripts/selftest.py`（自动拉起 gunicorn 的 27 项 E2E）、
  `scripts/smoke_demo.py`（提交样例 + 种子演示路径冒烟）、`requirements-dev.txt`。

## 二、改动核对（交付前自查）

- 全部 Python 代码通过 `python -m compileall app scripts tests`；
- 路由/模板/静态资源经测试客户端与真实 HTTP 双重渲染验证（9 个页面均 200，未知任务/订单 404 页正常）；
- `docker-compose.yml` 通过 YAML 解析（服务 `web`、端口 `8000:8000`、build `.`）；
  `Dockerfile` 关键指令（基础镜像、依赖层、COPY、gunicorn CMD、EXPOSE）核对无误；
- 样例库结构复核：三个文件用户表均恰为 `orders/order_items`；坏样例孤儿单号 1 个；
- `.gitignore` 忽略运行时 `data/` 与 `*.db`，但用 `!samples/*.db` 保留演示样例
  （`git check-ignore` 已确认样例库不被忽略）；
- 当前仓库基线提交 `fba427c` 为空提交，所有交付文件均为工作区新增、**尚未 git commit**
  （按约定仅在用户明确要求时提交）；运行时数据目录 `data/` 为空且被忽略，自测数据全部在 `/tmp`。

## 三、实测结果（本环境真实执行）

环境：Linux 容器（Python 3.11.2、SQLite 3.40.1），独立虚拟环境安装
Flask 3.1.3 / Werkzeug 3.1.9 / gunicorn 27.0.1 / pytest 9.2.0 / requests 2.34.2 / PyYAML。
**本沙箱没有 docker 二进制、没有 `/var/run/docker.sock`、无 root/sudo，因此未能实际执行
`docker compose up`**；改为用与 Dockerfile 完全相同的 gunicorn 命令（同参数、同 `wsgi:app`）
启动真实进程做 E2E，等价覆盖容器启动入口。

### 1. 单元/集成测试：`python -m pytest tests/` → **15 passed**

覆盖：无重号保留原号与明细迁移；中心在先 DUP-1/DUP-2 导致旧单换号且中心单不被覆盖；
孤儿明细整批回滚（计数不变、API 404、无残留）；同店同文件重传回到首次批次且对照不变；
同文件不同门店各自成批；额外表/非 SQLite 文件拒绝；哈希幂等辅助；
开单表单→任务→订单详情；自动单号唯一连续；显式重号开单失败且无部分写入；
24 线程并发入队后串行 drain 全部成功；健康/队列 API；参数校验；404 页。

### 2. 端到端自测：`python scripts/selftest.py` → **27/27 checks PASSED，退出码 0**

脚本自动拉起 gunicorn（最终一次工作目录 `/tmp/merge-selftest-n1ttycw7`，端口 41283），
关键实测输出：

- 健康检查 `worker_alive=true`；前置中心单 `DUP-001` 开单成功（wait=22ms）；
- 上传含 `DUP-001/A-1001/A-1002` 的 ST-A 分库：批次成功，`renumbered=1, inserted_orders=3`，
  API 查 `ST-A/DUP-001` → `DUP-001-ST-A`（renumbered=1），`A-1001` 保留原号；
  订单列表同时可见 `DUP-001` 与 `DUP-001-ST-A`。
- **并发开单**：先上传 30000 单 / 60000 明细的压测分库（文件 8.85 MB；
  单独计时合库约 **2.1s**），批次进入 processing 后用 12 线程并发提交 12 个网页开单：
  - `succeeded=12/12`，无任何错误/锁异常；
  - 页面字段实测 `total_wait_ms` = 1908…2049 ms，`queue_wait_ms` = 1898…2039 ms，
    呈清晰 FIFO 排队梯度（第 1 单约 1.91s、第 12 单约 2.05s），证明开单确实排在合库之后；
  - 并发段中心库新增订单数 = 12 + 30000，与预期精确一致。
- **合库失败**：上传 `branch_bad_orphan.db`（脚本另生成同款孤儿文件）：
  批次 `status=failed, error_kind=orphan_detail`，消息为
  “发现 1 个明细单号在订单表中找不到原单（如 ST03-GHOST-9）；本批 3 张订单、7 条明细及
  单号对照全部不生效。”；失败前后计数
  `orders=30016 / items=60019 / mappings=30003` **完全不变**，仅 `batches 2→3、jobs 15→16`
  （失败批次/任务自身留痕）；`/api/lookup ST03/ST03-0001` → 404；库内无 ST03 订单/对照；
  对应 job 为 failed 且错误一致。
- **重传**：ST-R 首次上传 3 单成功（R-1→R-1）；同文件再传返回
  `302 /batches/4?reused=1`（即首次批次），落地页含“首次”；
  库内 ST-R 批次=1、对照=3、订单=3，`R-1` 对照号不变；场景 1 的 ST-A 文件重传同样回到 `/batches/1?reused=1`。
- 收尾完整性：`PRAGMA integrity_check=ok`；孤儿明细 0、悬空对照 0、重复中心单号 0。

### 3. 提交样例 + Compose 默认种子路径冒烟：`python scripts/smoke_demo.py` → **DEMO SMOKE PASSED**

以 `SEED_DEMO=1`、全新临时库启动同款 gunicorn：种子 `SO-1001/SO-1002` 写入；
上传仓库自带 `samples/branch_store_01.db`（ST01）→ 成功 21 单、**换号恰好 1 张**，
查 `ST01/SO-1001` → `SO-1001-ST01`；`branch_store_02.db`（ST02）→ 16 单、换号 1；
`branch_bad_orphan.db`（ST03）→ orphan_detail 失败、查单 404；
重传 store_01 → 回到批次 #1；`/`、`/lookup`、`/orders/new`、`/orders`、批次页均 200，
`/jobs/nonexistent` 404；种子库上网页开单成功，自动单号 `C20261204000001`（wait=19ms）。

### 4. 入口与静态资源

- `python run.py`（Flask 开发服务器）实际启动，`/api/health`、`/`、`/lookup` 均 200，worker 线程存活；
- gunicorn 入口 `wsgi:app` 在 selftest/smoke 中被反复启动验证；
- `/static/style.css`（200, 9336B）、`/static/app.js`（200, 9619B）正常；
- 所有模板经测试客户端/HTTP 渲染无 Jinja 异常。

### 5. 交付前静态检查与最终回归

- `ruff check app scripts tests run.py wsgi.py` → **All checks passed!**（已清理未用导入/变量、
  统一导入排序、脚本加可执行位；对刻意保留的宽异常与长生命周期日志句柄加了 noqa 说明）；
- lint 清理后重新执行全部验证：`pytest` → **15 passed**；`scripts/smoke_demo.py` → **DEMO SMOKE PASSED**；
  `scripts/selftest.py` → **27/27 checks PASSED，退出码 0**（最终一次
  `/tmp/merge-selftest-*`：12 并发单 `total_wait_ms` 1850–2003、`queue_wait_ms` 1840–1993，
  失败回滚计数与重传幂等断言依旧全部通过）。上文第 2、3 节的详细数字来自清理前同构代码的真实运行，
  清理仅涉及导入排序、未用变量与注释，不改变运行行为，且清理后已全量重跑确认。

## 四、未完成项与已知限制

1. **未在真实 Docker 守护进程中 `docker compose up`**：本沙箱无 Docker/容器运行时且无权限安装；
   Dockerfile/compose 已做静态校验，容器内运行命令与已通过 E2E 的 gunicorn 命令一致。
   在有 Docker 的机器上首次构建需拉取 `python:3.12-slim` 与 PyPI 依赖（网络可用时约 1–2 分钟）。
2. **单进程队列假设**：队列是进程内 FIFO + SQLite `jobs` 持久化/恢复；Compose 固定
   `gunicorn -w 1`（多线程）。已加任务原子领取以防重复，但未做跨进程/多副本分布式队列；
   如需水平扩展，应把队列改为外部 broker 或用 SQLite 行锁抢占的独立 worker 容器。
3. **无认证/授权/CSRF/审计**：定位为内网客服工具，未做登录与权限；表单未启用 CSRF 令牌。
   若暴露到公网，需要在前置网关加鉴权或补 Flask-Login/CSRF。
4. **合库采用单事务且整文件读入内存校验**：3 万单/6 万明细约 2 秒、内存占用可控；
   百万级超大分库建议改流式读取与分批（但孤儿校验仍需先收集单号集合）。
5. **重叠快照的明细级合并未做**：不同文件含同一门店同一原单号时，按“入库在先”跳过整单
   （计入 `skipped_existing`），不会把新文件的额外明细合并进已迁入订单；同文件重传由哈希幂等覆盖。
6. **分库 schema 为约定 + 别名兼容**：支持常见列名与“恰好两张表”约束；高度自定义的列名/
   带触发器/视图的库需要按错误提示调整（样例生成器即标准模板）。
7. **未做浏览器视觉/截图回归**：UI 为响应式原生 CSS，功能与渲染经 HTTP 状态、页面文案断言和
   测试客户端覆盖；建议人工按 `samples/README.md` 走一遍界面。
8. **Git 提交未执行**：交付物在工作区（14 个新增顶层条目），按“仅在用户要求时提交”的约定未 commit；
   需要的话可在 `main` 上整理一次提交（含 Co-Authored-By 署名）。

## 五、复现命令

```bash
# 安装运行依赖（Docker 方式无需本机安装）
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt

# 测试
python -m pytest tests/
python scripts/selftest.py
python scripts/smoke_demo.py

# Docker 演示
docker compose up --build
# 打开 http://localhost:8000，按 samples/README.md 上传 samples/ 下样例
# （含本轮新增的 ST04 撤销演示一对文件）
```

---

# 六、本轮新增交付：成功批次撤销（门店误交分库回滚）

> 本轮任务：门店误交一份分库后，运维可从成功批次页发起撤销；重叠原单取同店其他未撤销成功批次中
> **最早合库成功**的副本替换内容与明细、单号对照转归接替批次，原中心单号与详情链接继续可用；
> 其余订单连同明细、对照删除；留存分库不足以确认接替关系/内容时整次撤销不生效；核查原件期间继续
> 受理开单/合库并允许排队、任务页显示实际等待时长；生效来源以撤销生效时已成功且未撤销批次为准；
> 撤销后标记原批次，重复撤销/同店同文件重传仍返回已撤销状态；沿用 Docker Compose 与网页演示；
> 自测重叠来源、交错合库、原件异常并核对实际改动。

## 6.1 实现内容

### 数据模型（`app/schema.sql`、`app/db.py`）

- `merge_batches.status` 增加终态 `revoked`（无 CHECK 约束，旧值兼容）；新增列
  `revoked_at TEXT`、`revoke_job_id INTEGER`、`revoke_summary TEXT`（撤销决策 JSON）；
  新增 `idx_batches_status`。
- 新表 `batch_revocations`：每次撤销一条审计（`running/succeeded/failed`、替换/删除计数、
  `plan_json` 候选快照与逐单决策、错误、时间戳），并建 `(batch_id, id)` 索引。
- `init_db` 增加幂等 `_migrate()`：对旧版持久化库（Compose `./data/central.db`）
  `PRAGMA table_info` 后 `ALTER TABLE ADD COLUMN` 补三列；新表由 `CREATE TABLE IF NOT EXISTS`
  自动建立。已用“旧 schema DDL → init_db → 合库 → 撤销”的 pytest 用例验证升级链路。

### 撤销核心（`app/services.py`）

- 新异常 `RevokeError(kind='revoke')` 与 `RevokeVerificationError(kind='revoke_verification')`。
- `revoke_batch(db_path, batch_id, job_id)`（由队列 `revoke_batch` handler 调用）：
  1. **状态守卫**：批次不存在 404 式报错；已 `revoked` 直接从成功审计重建结果幂等返回；
     非 `succeeded`（queued/processing/failed）拒绝。
  2. **处置对象**：取当前 `number_mappings.batch_id = 本批` 的全部对照（含历史撤销转归过来的对照）。
  3. **候选来源**：同门店、`id≠本批`、`status='succeeded'`，按 `COALESCE(finished_at,''), id`
     升序——即撤销生效时刻“已成功且未撤销”的集合，最早合库成功者优先。
  4. **原件核查（fail-closed）**：对每份候选留存文件调用只读 `inspect_branch`（结构/列/重复单号/
     孤儿明细全套校验）并建立 `原单号 → 订单/明细` 索引；任一文件缺失、损坏、非 SQLite、结构异常、
     自身孤儿，立即抛 `RevokeVerificationError`，**不开启写入事务**。
  5. **逐单计划**：按候选顺序找第一个包含该原单的文件 → `replace`（记录接替批、来源文件、明细数、
     新客户/金额）；都不含 → `delete`（记录旧明细行数）。
  6. **单事务生效**（`BEGIN IMMEDIATE`）：事务内重查批次状态与候选集合做权威守卫；
     - replace：`UPDATE orders` 替换客户/联系方式/备注/金额/状态/下单时间/门店名/`item_count`
       与 `batch_id=接替批`（**不动 `id`、`order_no`、`created_at`、`source`**）；
       删旧明细后按接替副本逐行插入；`UPDATE number_mappings SET batch_id=接替批, store_name=...`
       （**不动 `id/order_id/central_order_no/renumbered/created_at`**）；
     - delete：显式删 `order_items` → 删 `number_mappings` → 删 `orders`（外键 + 显式删除双保险）；
     - 原批次置 `revoked` + `revoked_at/revoke_job_id/revoke_summary/message`；插入成功审计；
       同步刷新被转归接替批的 `mappings_count` 为实时对照数；`COMMIT`。
  7. **失败留痕**：任何异常先 `ROLLBACK`，再在同一 autocommit 连接写一条 `failed` 审计
     （含错误与已生成计划），记日志后原样抛出（队列据此把 job 置 failed）。
- `find_active_revoke_job`：查找该批仍 queued/running 的撤销任务，路由据此复用任务页，防双击重复入队。

### 队列与路由（`app/queue.py` 无需改结构；`app/__init__.py`、`app/routes.py`）

- 注册 `revoke_batch` handler；撤销与 merge/create_order 共用单 worker FIFO 与毫秒等待计时，
  重启恢复机制同样覆盖。
- 新路由 `POST /batches/<id>/revoke`：已撤销 → flash + 302 批次页（`?revoked=1`，不建任务）；
  非成功 → 错误 flash 回批次页；有活动撤销任务 → 跳该任务页；否则入队并 302 到
  `/jobs/<uuid>`（与开单一致，任务页展示实际等待）。未知批次 404。
- `GET /batches/<id>` 附带最新 `batch_revocations` 行与解析后的 `plan_json`；
  首页统计新增 `batches_revoked`；上传命中既有 `(store, sha256)` 批次时区分其 `revoked` 状态，
  flash 文案与跳转参数（`reused=1&revoked=1`）体现“返回已撤销状态”（含并发 IntegrityError 竞态分支）。
- `GET /jobs/<uuid>` 额外传 `payload`，失败时撤销任务可一键回批次页重试。

### 页面与交互（模板 + 原生 JS/CSS，无新依赖）

- `batch.html`：状态徽章字典与样式新增「已撤销」(`badge-revoked`)；成功批次页底部新增红色
  **危险操作区**（规则说明 + 必填确认复选框 + `confirm` 二次确认 + 发起按钮）；
  已撤销批次页渲染撤销横幅、4 张计数卡（替换订单/替换明细/删除订单/删除明细·对照）与
  **“撤销处置明细”表**（逐单：原单号、原中心单号与仍可用的 `/orders/<id>` 链接、
  替换/删除徽章、接替批次链接与原件文件名、明细行数、查单入口）；最近一次撤销失败且批次仍成功时
  显示红色告警。成功页“单号对照”卡改用实时 `total_map`（转归后计数一致）。
- `job.html`：标题按 kind 显示「批次撤销任务」；成功结果块渲染替换/删除计数与回批次页按钮；
  失败块对撤销任务提供“返回批次页（撤销未生效，可修正后重试）”。
- `index.html`：最近批次表与统计卡展示「已撤销」计数；首页样例提示增加 ST04 撤销一对文件。
- `app.js`：`renderJobResult` 增加 `revoke_batch` 结果卡片（含 already_revoked 幂等文案）；
  批次轮询状态映射补 `revoked`。
- `style.css`：新增 `.badge-revoked`、实心 `.btn-danger`、`.danger-zone`、`.revoke-confirm`。

### 演示样例与脚本

- `app/samplegen.py` 新增确定性生成器 `write_demo_st04_wrong`（ST04 西关便民店误交版：
  `ST04-RV-001/002` 错误内容 + 独有幽灵单 `RV-003/004`，4 单 4 明细）与
  `write_demo_st04_fixed`（正确版：`RV-001/002` 正确内容各 2 行明细 + 新增 `RV-005`，3 单 5 明细）；
  `scripts/make_samples.py` 目标列表加入二者并已重新生成 `samples/branch_st04_wrong.db`、
  `samples/branch_st04_fixed.db`（均恰含 orders/order_items 两表）。
- `scripts/smoke_demo.py` 扩展 ST04 全路径断言（上传顺序、跳过计数、撤销计数、转归、链接内容、
  重复撤销、重传已撤销、页面状态）。
- 新增 `scripts/selftest_revoke.py`：自动拉起与 Dockerfile 同参数的 gunicorn，30 项 HTTP 断言
  覆盖交错三源、最早选择、排队等待、原件损坏 fail-closed、幂等与完整性。
- `.dockerignore` 增补 `.venv/`、`venv/`、`.ruff_cache/`，避免本地虚拟环境进入构建上下文。
- 文档：`README.md`（需求对照、撤销规则专节、路由表、演示步骤、自测命令）、
  `samples/README.md`（ST04 撤销演示 7 步 + 异常演练说明）同步更新。

## 6.2 改动核对（完成前自查）

- `python -m compileall app scripts tests run.py wsgi.py` 通过。
- `ruff check app scripts tests run.py wsgi.py`（ruff 0.17.6）→ **All checks passed!**
  （清理了未用导入/变量、未用 noqa；新脚本已加可执行位）。
- `docker-compose.yml` 通过 PyYAML 解析（服务 `web`、`8000:8000`、build `.`、卷 `./data:/app/data`）；
  `.dockerignore` 已含 `.venv` 等。本沙箱仍无 `docker/podman/buildah/nerdctl` 与 root，
  未能真实 `docker compose up`；容器启动命令与 `scripts/smoke_demo.py` 使用的 gunicorn
  （`-w 1 -k gthread --threads 8 -b 127.0.0.1:<port> wsgi:app`）一致，撤销 E2E 另用
  `--threads 16` 复现并发。
- 实际改动文件（相对基线提交 `5a22c0b`，该提交内容与开工时工作树基线逐字节一致）：
  修改 `app/schema.sql`、`app/db.py`、`app/services.py`、`app/__init__.py`、`app/routes.py`、
  `app/templates/batch.html`、`app/templates/index.html`、`app/templates/job.html`、
  `app/static/app.js`、`app/static/style.css`、`app/samplegen.py`、`scripts/make_samples.py`、
  `scripts/smoke_demo.py`、`.dockerignore`、`README.md`、`samples/README.md`；
  新增 `tests/test_revoke.py`、`scripts/selftest_revoke.py`、`samples/branch_st04_wrong.db`、
  `samples/branch_st04_fixed.db`、本 `.venv`（gitignore 已忽略）。git 索引在本环境被清空
  （`git ls-files` 为 0，基线文件在 HEAD），故用 `git show HEAD:<file>` 与工作树逐文件比对核对，
  未做 git commit（用户未要求）。
- 运行时数据仍全部在 `/tmp` 临时目录或 pytest `tmp_path`；仓库内无 `data/` 残留。

## 6.3 实测结果（本环境真实执行，Python 3.11.2 / SQLite 3.40.1 / Flask 3.1.3 / gunicorn 27.0.1 / pytest 9.2.0 / requests 2.34.2）

### 1. 全量 pytest：`python -m pytest tests/` → **25 passed**（基线 15 + 撤销新增 10）

`tests/test_revoke.py` 10 项全部通过：

- 交错重叠三批次（B1 拥有 O1/O2/O3/O6；B2 交错含 O2/O4/O6；B3 交错含 O1/O4/O6，后两批重叠单
  按既有“入库在先”跳过）撤销 B1：任务结果 `replaced=3/deleted=1`；断言 O1←B3、O2←B2、
  **O6 在 B2/B3 双来源下选更早的 B2**、O3 删除；所有被替换单 `order_id` 与中心单号不变、
  `/orders/<id>` 200 且页面为接替副本商品名；对照 `batch_id` 转归正确；O4 不受影响；
  integrity_check=ok、无孤儿/悬空/重复、无对照挂在 revoked 批、审计 plan 候选快照正确；批次页渲染处置表。
- 原件异常参数化（文件**缺失**与**被垃圾字节覆盖损坏**）：撤销任务 failed 且错误含“整次撤销不生效”；
  批次仍 succeeded；orders/items/mappings 计数前后完全一致；A-1 旧内容与旧归属不变；
  `batch_revocations` 新增 1 条 failed；批次页显示失败告警。
- 严格 fail-closed：更早候选 B2 文件损坏、更晚候选 B3 完好含同单 → 仍整体失败、零改动
  （不猜测“最早来源”）。
- 幂等：撤销后再次 POST 回批次页且 `revoke_batch` 任务数=1；服务层二次调用 `already_revoked=True`
  且成功审计仍 1 条；同店同文件重传 302 回 `?reused=1` 已撤销页且含“已撤销”。
- 失败批次（孤儿样例）发起撤销被拒并渲染“只有已完成的成功批次可以撤销”，无撤销任务；未知批次 404。
- 撤销链：B1 撤销把 CH-1 转归 B2 后再撤销 B2（B1 已 revoked 被排除、无候选）→ CH-1 删除、
  两批均 revoked、查单 404、旧详情 404。
- 撤销任务在开单任务之后 FIFO drain：`queue_wait_ms/total_wait_ms` 字段齐全且
  `total>=queue`；`/jobs/<uuid>` 200 含“批次撤销任务”“实际等待时长”与批次链接。
- 旧库迁移：手工建基线版 `merge_batches` 旧 DDL → `init_db` 补列建表 → 合库 → 撤销全链路成功。

### 2. 撤销专项 E2E：`python scripts/selftest_revoke.py` → **30/30 checks PASSED，退出码 0**

真实 gunicorn（临时库 `/tmp/revoke-selftest-1q65cfig`，端口 44171）关键实测：

- 交错三源场景逐断言通过（批次 #1/#2/#3；撤销 #1 结果
  `replaced_orders=3, deleted_orders=1`；HTTP API 与订单详情页内容标记全部符合最早来源规则；
  重复撤销 Location=`/batches/1?revoked=1`；库内 B1 撤销任务仅 1 个；重传 rv1.db 回到
  `/batches/1?reused=1&revoked=1` 且页面含“已撤销”）。
- **排队实测**：先备好目标批 #4 与接替批 #5，再上传 8000 单/16000 明细压测分库（ST-RVB），
  轮询到 `processing` 后用两线程分别提交撤销 #4 与网页开单：
  - 撤销任务 `status=succeeded`，`total_wait_ms=478 / queue_wait_ms=474 / process_ms=4`
    （确实排在压测合库之后）；结果替换 Q-1（←批次 #5）、删除 Q-9；任务页含等待时长；
  - 并发开单 `succeeded`，`total_wait_ms=332 / queue_wait_ms=331`（晚 0.15s 入队、在撤销之后
    FIFO 执行，绝对开始时刻符合串行梯度）；
  - 撤销后 Q-1 详情为接替商品 `E2E-QS-NEW-正确商品`、旧商品消失，Q-9 查无。
- **原件异常**：损坏接替批 #8 的留存文件后撤销目标批 #7 → 任务 failed，错误为
  `RevokeVerificationError: 候选接替批次 #8 的留存分库「rva_s.db」无法读取或结构异常……
  整次撤销不生效。原因：……file is not a database`；批次 #7 仍 `succeeded`；A-1 仍归 #7、
  详情仍是旧商品；批次页有失败告警与 `/revoke` 表单；failed 审计 1 条、ST-RVA 无 revoked 批。
- 收尾：`integrity_check=ok`；孤儿明细/悬空对照/重复中心单号均 0；无对照挂在 revoked 批；
  `revoked 批次=2、成功撤销审计=2`（异常场景为 failed 审计，不计入）。

### 3. 演示冒烟（含 ST04 撤销路径）：`python scripts/smoke_demo.py` → **DEMO SMOKE PASSED**

以 `SEED_DEMO=1`、全新临时库启动与 Dockerfile 同参数 gunicorn：原基线断言（种子 SO-1001/1002、
store_01 21 单换号 1、ST01/SO-1001→`SO-1001-ST01`、store_02 16 单换号 1、孤儿批 #3 失败、
重传回 #1、页面 200、种子库开单 `C20261205000001`）全部保持；新增 ST04 段实测：

- `branch_st04_wrong.db`（ST04）批次 #4 成功 `orders=4 mappings=4`；
  `branch_st04_fixed.db` 批次 #5 成功 `inserted=1 skipped=2`；
- 撤销 #4 任务 `succeeded replaced=2 deleted=2`（无竞争时 wait=19ms）；
- 撤销后 `ST04-RV-001` 仍返回中心单号 `ST04-RV-001`、同一 `order_id=40`、`batch_id=#5`；
  `/orders/40` 页面含“农夫山泉”、不含“错误商品”；`RV-002` 转归 #5；`RV-003/004` 404；`RV-005` 仍 200；
- 批次 #4 页含“已撤销”“撤销处置明细”与 `/batches/5`；重复撤销 → `/batches/4?revoked=1`；
  重传 wrong 文件 → `/batches/4?reused=1` 且落地页含“已撤销”；
- 页面状态码检查扩充到撤销批次页与撤销任务页（均 200，`/jobs/nonexistent` 404）。

### 4. 基线回归：`python scripts/selftest.py` → **27/27 checks PASSED，退出码 0**

在加入全部撤销代码后重跑原有 E2E：健康检查、重号先后、12 并发开单（`total_wait_ms`
1760…1949 呈 FIFO 梯度、`queue_wait` 最大 1938ms）、3 万单压测合库（约 2s 级）与
`new_orders=30012` 精确计数、孤儿失败计数不变（`orders=30016/items=60019/mappings=30003`）、
重传幂等、完整性全部仍通过。

### 5. 静态检查与入口

- `ruff check app scripts tests run.py wsgi.py` → All checks passed（ruff 0.17.6）。
- 全部 Python 通过 compileall；所有模板经 pytest 测试客户端与三套真实 gunicorn 脚本 HTTP 渲染，
  新增/改动页面均 200 且关键文案断言通过；静态资源 `app.js/style.css` 随页面正常加载（E2E 轮询/渲染依赖）。

## 6.4 待做事项 / 已知限制

1. **仍未在真实 Docker 守护进程执行 `docker compose up --build`**：本沙箱无 docker/podman 运行时、
   无 root；已做 YAML/指令静态核对，并用与 Dockerfile 完全同参数的 gunicorn 跑通冒烟与两套 E2E
   （含本轮撤销）。在有 Docker 的机器上按 `samples/README.md` 第六节走一遍 ST04 网页演示即可做最终
   视觉确认；旧 `./data` 卷会经幂等迁移自动补列。
2. **“最早来源”以批次合库成功时间排序**（`finished_at` 毫秒文本 + 自增 id 兜底）；单进程 FIFO 下
   批次 id 顺序即任务执行顺序，语义确定。若未来改多 worker/多副本，需要把撤销候选快照与排序放到
   统一的时间/序号列并配合行锁（当前队列本就固定 `-w 1`）。
3. **fail-closed 策略偏保守**：只要同店任一其他成功批次的留存原件不可读，即使更晚的完好文件含该原单，
   撤销也整体不生效（无法排除损坏文件才是“最早副本”）。这是对“不足以确认接替关系/内容则整次不生效”
   的严格落地；运维修复/恢复该原件（或在确认无影响后）再重试。损坏候选的恢复目前依赖备份/重新放置
   `data/uploads` 中的文件；同店同文件重传受哈希幂等约束会回到原批次记录、不会覆盖其 `file_path`，
   因此暂不提供“补传原件修复候选”的独立入口（可作为后续运维功能）。
4. **撤销只替换内容、不重新计算中心单号/换号标记**：被替换单保留原中心身份（任务明确要求原中心单号与
   链接可用）；若接替副本本身在更早合库时产生过不同的换号结果，该历史号不回填——这是身份稳定性的
   有意取舍，审计计划与页面记录了来源批次。
5. 沿用基线限制：无认证/CSRF/审计登录（`batch_revocations` 是业务审计而非操作人审计）；
   单进程队列假设；超大分库仍为整文件校验读入；未做浏览器截图回归（功能与渲染经 HTTP 文案/状态断言覆盖）。
6. **Git 未提交**：工作树为交付状态（本环境 git 索引为空、HEAD 为基线归档提交），按约定未自行 commit；
   需要时可在 `main` 上整理一次提交并附 `Co-Authored-By: Claude Code <noreply@anthropic.com>`。

