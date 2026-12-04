# 门店订单合库台（Flask + SQLite）

门店停用独立 SQLite 订单库后，用本应用把各门店的分库（仅含**订单**、**明细**两张表）合入中心库，
客服仍可凭 **门店编码 + 原单号** 查到历史订单；合库与网页开单共用一条串行任务队列，
合库期间开单自动排队，任务页显示**实际等待时长**。

门店误交分库后，运维可在**成功批次页发起撤销**：同店其他未撤销成功批次也含同一原单时，
取**最早合库成功**的留存副本替换订单内容与明细、单号对照转归接替批次，原中心单号与详情链接继续可用；
无接替来源的订单连同明细、对照删除；留存原件不足以确认接替关系或内容时**整次撤销不生效**。
撤销同样走串行队列（核查原件期间开单/合库照常排队），客服查单在单事务原子提交下看不到半替换状态。

## 需求与实现对照

| 需求 | 实现 |
| --- | --- |
| Flask 合库页，上传只含订单/明细两张表的分库 | `app/routes.py` 上传页；`app/services.py::inspect_branch` 只读打开分库，严格校验表数量、必需列、重复单号 |
| 只给与中心订单重号的旧单换号，明细随原单迁入 | `services._apply_merge_transaction`：不重号保留原号；重号换为 `原单号-门店编码`（撞号追加 `-2`）；明细按 `order_no` 跟随 |
| 有明细找不到原单时，订单/明细/单号对照均不生效 | 孤儿明细校验 + 单个 `BEGIN IMMEDIATE` 事务；失败整体 `ROLLBACK`，批次标记 `failed`（`OrphanDetailError`） |
| 合库期间仍可网页开中心订单，开单可排队，页面显示实际等待时长 | `app/queue.py` 持久化任务队列 + 单 worker FIFO 串行；`jobs` 表记录 `enqueued/started/finished` 毫秒时间；`templates/job.html` + `static/app.js` 实时计时并展示最终等待 |
| 以入库先后判定重号 | 合库时以中心库已存在 `order_no` 集合为准；在先的中心单/更早批次保留单号，后来的旧单换号 |
| 同一门店重传同一文件返回首次单号对照 | `merge_batches` 上 `UNIQUE(store_code, file_sha256)`；上传先算 SHA-256 命中即 302 回首次批次（`?reused=1`），并处理并发竞态；批次已撤销时落地页显示「已撤销」状态 |
| 误交分库后从成功批次页撤销 | `POST /batches/<id>/revoke` → `revoke_batch` 队列任务；`services.revoke_batch` 逐单决策 + 单事务生效，批次置 `revoked` 并写 `batch_revocations` 审计 |
| 重叠原单取最早成功副本替换、对照转归、原单号/链接不变 | 候选 = 撤销生效时同店 `status='succeeded'` 且未撤销的批次，按 `finished_at,id` 排序；读各留存原件确认包含关系与内容；替换 `orders` 内容/明细并把 `number_mappings.batch_id`（及 `orders.batch_id`）转归接替批次，`order_id`/`central_order_no` 不动 |
| 无接替来源的订单连同明细、对照删除 | 决策为 `delete` 的单据在同一事务内删 `order_items` → `number_mappings` → `orders`（外键 + 显式删除双保险） |
| 原件异常/不足以确认 → 整次撤销不生效 | 撤销前只读核查全部候选留存分库（缺失/损坏/孤儿/结构异常均抛 `RevokeVerificationError`）；写入期再做状态守卫；失败回滚并留 failed 审计，原批次保持 `succeeded` |
| 撤销期间继续受理开单/合库、可排队、任务页显示实际等待 | 撤销是 `jobs.kind='revoke_batch'` 任务，与 merge/create_order 共用单 worker FIFO；`jobs` 毫秒时间戳与 `job.html` 计时对撤销任务同样生效 |
| 重复撤销/同店同文件重传返回已撤销状态 | 路由对 `status='revoked'` 批次直接回批次页（不新入队）；服务层幂等返回首次撤销结果；上传哈希命中已撤销批次仍 302 回该批页 |
| Docker Compose 可启动 + 演示样例 | `Dockerfile`、`docker-compose.yml`、`samples/branch_*.db`（含成功、重号、孤儿失败、ST04 撤销对五类样例） |
| 自测并发开单、合库失败、重传、撤销重叠/交错/原件异常 | `tests/`（25 个 pytest，含 `test_revoke.py` 10 项）、`scripts/selftest.py`（真实 gunicorn E2E 27 项断言）、`scripts/selftest_revoke.py`（撤销 E2E 30 项）、`scripts/smoke_demo.py`（提交样例 + ST04 撤销演示冒烟） |

## 目录结构

```
.
├── app/
│   ├── __init__.py        # 应用工厂、队列/种子装配
│   ├── config.py          # 环境变量配置
│   ├── db.py              # SQLite 连接（WAL / busy_timeout）与建表
│   ├── schema.sql         # 中心库表结构
│   ├── queue.py           # 持久化任务队列（单 worker、等待计时、重启恢复）
│   ├── services.py        # 分库校验、原子合库、换号、中心开单、查单
│   ├── samplegen.py       # 演示/压测分库生成器
│   ├── seed.py            # Compose 首次启动的中心演示单
│   ├── routes.py          # 页面与 JSON API
│   ├── templates/         # 中文页面（合库/批次/查单/开单/任务/订单）
│   └── static/            # 样式与轮询/明细编辑器脚本
├── samples/               # 随仓库分发的 5 个演示分库（含 ST04 撤销误交/正确一对）+ 说明
├── scripts/
│   ├── make_samples.py    # 重新生成样例 / 压测分库
│   ├── selftest.py        # 合库/并发/失败/重传端到端自测（自动拉起 gunicorn，27 项）
│   ├── selftest_revoke.py # 撤销专项 E2E（重叠/交错/排队/原件异常，30 项）
│   └── smoke_demo.py      # 提交样例 + SEED_DEMO 演示路径（含 ST04 撤销）冒烟
├── tests/                 # pytest 单元/集成测试（test_merge / test_queue_http / test_revoke）
├── Dockerfile
├── docker-compose.yml
├── requirements.txt       # 运行依赖（Flask、gunicorn）
├── requirements-dev.txt    # 自测额外依赖（pytest、requests、PyYAML）
├── run.py                 # 本地开发入口（Flask 服务器）
└── wsgi.py                # Gunicorn 入口（容器使用）
```

## 方式一：Docker Compose（推荐）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

- 中心库与上传原件持久化在宿主机 `./data`（卷挂载 `/app/data`）；
- 首次启动 `SEED_DEMO=1` 会写入两张中心演示单 `SO-1001`、`SO-1002`（入库在先）；
- 容器以 `gunicorn -w 1 -k gthread --threads 8` 运行，后台队列线程在同一进程内串行处理任务
  （**不要把 `WEB_CONCURRENCY` 调到 >1**，队列的 FIFO 串行与等待语义依赖单进程）。

演示步骤见 [`samples/README.md`](samples/README.md)，最短路径：

1. 首页门店编码填 `ST01`，上传 `samples/branch_store_01.db` → 批次页看到 21 单迁入、1 张换号；
2. 客服查单：门店 `ST01` + 原单号 `SO-1001` → 中心单号 `SO-1001-ST01`，明细 3 行；
3. 上传 `samples/branch_bad_orphan.db`（门店 `ST03`）→ 批次失败，提示孤儿明细，查单为空；
4. 再次上传 `branch_store_01.db` → 直接回到首次批次 `#1`，提示“首次记录·重复上传”；
5. 在“中心开单”提交订单，任务页实时跳动等待秒数，完成后显示实际等待（排队+处理）；
6. **撤销演示**：先传 `samples/branch_st04_wrong.db`（门店 `ST04`，误交批），再传
   `samples/branch_st04_fixed.db`（同店正确批）；在误交批次页底部勾选确认并“发起撤销”，
   任务完成后误交批标记「已撤销」：`ST04-RV-001/002` 内容替换为正确副本、对照转归正确批、
   原中心单号与详情链接不变；`ST04-RV-003/004` 被删除；重复撤销/重传误交文件均回到已撤销页。

停止：`docker compose down`（数据保留在 `./data`；如需重置删除 `./data` 后重新启动）。

## 方式二：本地运行

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
# 可选：生成样例（仓库已附带 samples/*.db，跳过亦可）
python scripts/make_samples.py
# 带演示种子启动（与 Compose 等价）
SEED_DEMO=1 python run.py
# 打开 http://127.0.0.1:5000
```

生产式本地启动（与容器同一入口）：

```bash
CENTRAL_DB=./data/central.db UPLOAD_DIR=./data/uploads SEED_DEMO=1 \
  gunicorn -w 1 -k gthread --threads 8 -b 0.0.0.0:8000 wsgi:app
```

### 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `CENTRAL_DB` | `data/central.db` | 中心 SQLite 库路径 |
| `UPLOAD_DIR` | `data/uploads` | 上传分库保存目录 |
| `MAX_UPLOAD_MB` | `64` | 上传大小上限 |
| `SEED_DEMO` | `0` | 启动时若中心库为空则写入 SO-1001/SO-1002 演示单 |
| `RUN_QUEUE_WORKER` | `1` | 是否启动后台队列线程（测试可关，手动 `queue.drain()`） |
| `ORDER_NO_PREFIX` | `C` | 自动中心单号前缀（`C + yyyymmdd + 6 位序列`） |
| `SECRET_KEY` | 内置开发值 | 生产请覆盖 |

## 分库文件约定

上传的分库必须是 SQLite，且**用户表恰好为两张**（`sqlite_` 内部表不计）：

- 订单表：默认识别 `orders`（兼容 `order`、`订单`）；必须有单号列 `order_no`
  （兼容 `order_number/order_sn/bill_no/单号` 等）；
- 明细表：默认识别 `order_items`（兼容 `order_item/items/order_details/明细`）；
  必须有关联原单号列 `order_no`；
- 可选列自动映射：门店、客户、电话、金额、状态、下单时间、备注，以及明细的行号/SKU/品名/数量/单价/金额。
  金额缺省时按 `数量×单价` 计算。

仓库样例使用标准列名，可作为制作分库的模板。

## 页面与 JSON API

| 方法/路径 | 说明 |
| --- | --- |
| `GET /` | 合库上传页 + 最近批次 + 队列计数 |
| `POST /merge/upload` | multipart 上传（`store_code`、`store_name`、`branch_file`），302 到批次页 |
| `GET /batches/<id>` | 批次状态、统计、单号对照分页/搜索；已撤销批次展示撤销处置明细 |
| `GET /batches/<id>/status` | 批次状态 JSON（前端轮询；`status` 含 `revoked`） |
| `POST /batches/<id>/revoke` | 从成功批次页发起撤销（表单 + 确认勾选）；入队 `revoke_batch` 后 302 到任务页；已撤销批次重复提交直接回批次页 |
| `GET /lookup?store_code=&original_no=` | 客服查单页（含明细） |
| `GET /api/lookup?store_code=&original_no=` | 查单 JSON，未命中 404 |
| `GET /orders` / `GET /orders/new` / `POST /orders` | 中心订单列表 / 开单表单 / 提交入队 |
| `GET /orders/<id>` | 订单详情（含对照信息与明细） |
| `GET /jobs/<uuid>` / `GET /jobs/<uuid>/status` | 排队任务页 / 状态与等待时长 JSON |
| `GET /api/queue` / `GET /api/health` | 队列计数 / 健康检查（含 worker 存活） |

## 批次撤销（误交分库回滚）规则

- **入口与任务化**：仅 `status='succeeded'` 的批次页显示“撤销此批次”危险操作区（需勾选确认 +
  浏览器 confirm）。提交后写入 `jobs(kind='revoke_batch')` 并跳任务页；撤销与合库、开单共用
  单 worker FIFO，核查原件期间新请求照常入队，任务页的 `queue_wait_ms/total_wait_ms` 对撤销任务同样生效。
- **处置对象**：当前 `number_mappings.batch_id` 指向被撤批次的全部对照（含此前由其他撤销转归
  过来的对照），以“门店 + 原单号”为单位逐单决策。
- **接替来源选择**：候选为同门店、`id≠本批`、`status='succeeded'`（天然排除 `revoked/failed/
  queued/processing`）的批次，按 `COALESCE(finished_at,''), id` 升序（合库成功先后）；逐份以只读
  `inspect_branch` 核查留存原件，**第一个订单表包含该原单的候选**即接替来源，取该文件订单字段与全部明细替换。
- **替换保持身份**：`orders.id` 与 `orders.order_no`（原中心单号，可能是 `原号-门店` 换号结果）
  不变，故 `/orders/<id>` 详情链接、客服“门店+原单号”查单都继续可用；仅更新内容字段、明细行、
  `orders.batch_id` 与 `number_mappings.batch_id`（对照转归接替批次），`renumbered` 与对照时间保留。
- **无来源即删除**：所有候选原件均可读且均不含该原单时，删除订单及其明细、对照。
- **失败封闭（fail-closed）**：任一候选留存文件缺失/损坏/非 SQLite/结构异常/含孤儿明细，
  或生效时刻候选状态变化导致所选接替批不再合法，抛 `RevokeVerificationError`：写入前失败不开事务，
  写入期失败则 `ROLLBACK`；原批次保持 `succeeded`，计数与内容不变，任务标记 failed、
  `batch_revocations` 留一条 `failed` 审计，批次页显示失败告警并可修正后重试。
- **原子可见性**：替换/删除/批次标记/审计在同一个 `BEGIN IMMEDIATE` 事务提交；WAL 下查单与
  订单详情的读连接只会看到撤销前或撤销后的完整快照，不会看到替换一半的订单。
- **幂等**：批次一旦 `revoked`，重复 POST 直接回批次页（不新增任务）；服务层二次调用返回首次
  撤销结果；同店同文件重传按 `(store_code, file_sha256)` 回到该已撤销批次页。
- **审计与旧库升级**：`batch_revocations` 记录计数与 `plan_json`（候选快照 + 逐单决策），
  已撤销批次页据此渲染处置明细；`init_db` 对既有库幂等 `ALTER TABLE` 补撤销列并建审计表，
  Compose 持久化卷从旧版本升级无需删数据。

## 并发与一致性设计要点

- 中心库启用 **WAL + `busy_timeout=60s`**；所有重写入都经单 worker 串行执行，
  合库是一个 `BEGIN IMMEDIATE` 大事务，开单是独立短事务，**撤销也是单个 `BEGIN IMMEDIATE`
  事务**（原件核查在事务外只读完成）。
- 上传请求线程只做保存、哈希、批次/任务行写入（短事务）；合库/撤销期间并发开单的任务行可正常提交，
  任务在 FIFO 队列中等待，`queue_wait_ms`（开始−提交）与 `total_wait_ms`（完成−提交）如实记录。
- 任务状态持久化在 `jobs` 表；进程重启时残留 `running` 重置为 `queued` 并恢复队列
  （合库/开单/撤销均事务化，重跑安全）；任务领取带 `status='queued'` 条件原子更新；
  撤销另有批次 `revoked` 状态守卫保证重复执行幂等。
- 重号判定集合在合库事务开始时快照中心全部 `order_no`，事务内把本批已分配号也加入集合，
  保证批内不撞号；换号生成器对 `原号-门店` 再撞号追加 `-2/-3`。

## 自测

```bash
pip install -r requirements-dev.txt

# 1) 单元/集成测试（25 项：换号规则、孤儿回滚、重传幂等、并发入队、表单流程、
#    撤销重叠/交错/最早来源/原件异常/幂等/撤销链/旧库迁移等）
python -m pytest tests/

# 2) 合库端到端自测：自动用 gunicorn 拉起真实服务，27 项断言
#    （并发 12 单 + 3 万单合库重叠、失败回滚计数、重传幂等、完整性）
python scripts/selftest.py

# 3) 撤销专项 E2E：真实 gunicorn + HTTP，30 项断言
#    （重叠来源、交错合库、最早副本选择、撤销排队真实等待、原件损坏 fail-closed、幂等）
python scripts/selftest_revoke.py

# 4) 随仓库样例 + SEED_DEMO 演示路径冒烟（含 ST04 误交→正确→撤销→重传已撤销）
python scripts/smoke_demo.py
```

实测结果与未完成项见 [`DELIVERY.md`](DELIVERY.md)。
