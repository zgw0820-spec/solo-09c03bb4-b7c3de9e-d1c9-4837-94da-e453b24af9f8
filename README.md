# 请求日志 × 上游尝试日志 — 低内存左联接 API

网关值班排障用：把**请求日志**和**上游尝试日志**两份带 `request_id` 的 UTF-8 CSV
做左联接，按**请求文件的行序**以 **NDJSON 流**返回。同一个 `request_id` 有 N 条尝试，
就输出 N 条 `请求行 × 尝试行` 记录，尝试按**尝试文件原行序**排列；没有匹配尝试的请求
也输出一行，`attempt` 为 `null`；尝试日志里的孤儿 `request_id` 不输出。

```json lines
{"request": {"request_id": "r1", "path": "/a"}, "attempt": {"request_id": "r1", "n": "9"}}
{"request": {"request_id": "r2", "path": "/b"}, "attempt": {"request_id": "r2", "n": "1"}}
{"request": {"request_id": "r2", "path": "/b"}, "attempt": {"request_id": "r2", "n": "2"}}
{"request": {"request_id": "r3", "path": "/c"}, "attempt": null}
```

> **导出号 + 回执（下载完整性核对）**：值班脚本把 NDJSON 存盘附故障单时，
> 下载中断会得到“每行都能解析、但只有一半”的文件。现在可以随 `/join` 请求带一个
> `export_id`（导出号）。服务端对每个号维护持久化回执：
>
> - `in_progress`（进行中）
> - `incomplete`（未完成：中途断线 / 处理失败 / 上次进程崩溃残留）
> - `completed`（已完成：联接跑完 **且** HTTP 响应正常发完；附本次 NDJSON
>   正文字节的 **SHA-256**、**记录数**、**字节数**）
>
> **同一个导出号只能接单一次**，重复提交返回 `409`。服务重启后已完成回执仍可查，
> 重启前仍在进行中的号会被自动改记为 `incomplete`。回执只存元数据和哈希，
> **不保存 NDJSON 结果本身**，输出依旧逐行流式发送。
> **不带 `export_id` 的调用与旧版完全一致。**

---

## 1. 用 Docker Compose 启动

```bash
docker compose up --build
# 健康检查： curl http://127.0.0.1:8000/healthz
```

服务监听容器内 `8000`，并映射到宿主机 <http://127.0.0.1:8000>。
镜像以非 root 用户运行，自带 HEALTHCHECK。

回执库默认放在容器内 `/data/receipts.sqlite3`，compose 用命名卷
`csvjoin-receipts` 挂载 `/data`：**容器重建 / `docker compose restart`
后已完成回执都还在**。想换位置可改环境变量 `CSVJOIN_RECEIPT_DB`。

本地直接用 Python 跑（Python 3.11+）：

```bash
pip install -r requirements.txt
# 回执库默认在 ./data/receipts.sqlite3（相对启动目录），可用环境变量覆盖
CSVJOIN_RECEIPT_DB=./data/receipts.sqlite3 \
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 2. 可直接调用的 API 示例

仓库自带 `examples/requests.csv`、`examples/attempts.csv`，在服务启动后：

```bash
# 方式一：封装好的脚本（不带导出号，原始用法，行为不变）
./examples/call-api.sh

# 方式二：原始 curl（-N 逐行输出，立即看到 NDJSON）
curl -N -sS \
  -F "requests=@examples/requests.csv;type=text/csv" \
  -F "attempts=@examples/attempts.csv;type=text/csv" \
  http://127.0.0.1:8000/join

# 期望结果（可直接 diff）
./examples/call-api.sh | diff - examples/expected-output.ndjson
```

Python（requests 流式逐行读取，见 `examples/call_api_python.py`）：

```python
import json, requests
with open("examples/requests.csv","rb") as f1, open("examples/attempts.csv","rb") as f2:
    r = requests.post("http://127.0.0.1:8000/join",
                      files={"requests": ("requests.csv", f1),
                             "attempts": ("attempts.csv", f2)},
                      stream=True)
    for line in r.iter_lines():          # 不等整份结果，逐行处理
        if line:
            print(json.loads(line))
```

浏览器打开 <http://127.0.0.1:8000/demo> 可选择两份 CSV 直接试；
页面上可以填写 / 自动生成导出号、实时轮询回执，“停止（断连）”按钮可验证
客户端断开后回执变为未完成、服务立即停工清理。

### 2.1 导出号 + 回执：演示“收齐”和“截短”

提供两个可直接运行的示例（都会自检并打印 PASS/FAIL）：

```bash
# Python 版（仅用标准库；造一个 12 万行的大热文件来稳定演示截短）
python3 examples/export_receipt_demo.py
BASE_URL=http://your-host:8000 python3 examples/export_receipt_demo.py

# bash + curl + sha256sum 版（更贴近值班脚本）
./examples/export-receipt-demo.sh
```

它们依次演示：

1. **收齐**：带 `export_id` 下载整份 NDJSON 到
   `examples/download-<export_id>.ndjson`，计算本地 SHA-256 与行数，
   轮询回执到 `completed`，逐项比对；
2. **截短**：对大作业只读 3 行（3 行都能 `json.loads`）就发 RST 断开，
   轮询回执，断言状态为 `incomplete`，并能看到断线前已发出的行数；
3. **复用**：同一 `export_id` 再 POST 一次，断言 `409`。

手工 curl 等价流程：

```bash
EXPORT_ID="export-$(date +%Y%m%d-%H%M%S)"

# 1) 带号下载（-N 流式；存到本地文件）
curl -sS -N \
  -F "requests=@examples/requests.csv;type=text/csv" \
  -F "attempts=@examples/attempts.csv;type=text/csv" \
  -F "export_id=${EXPORT_ID}" \
  -o "download-${EXPORT_ID}.ndjson" \
  http://127.0.0.1:8000/join

# 2) 查回执（主路径；另有 /exports/<id>、/receipts/<id>、/receipt/<id>、
#    /join/receipt/<id> 及 /api、/v1 前缀等别名，也支持 GET /receipt?export_id=）
curl -sS "http://127.0.0.1:8000/exports/${EXPORT_ID}/receipt" | python3 -m json.tool

# 3) 用回执核对本地文件
sha256sum "download-${EXPORT_ID}.ndjson"     # 应等于回执里的 sha256
wc -l "download-${EXPORT_ID}.ndjson"         # 应等于 record_count
```

完成回执示例：

```json
{
  "export_id": "export-20261126-101010",
  "status": "completed",
  "status_label": "已完成",
  "completed": true,
  "in_progress": false,
  "incomplete": false,
  "sha256": "ecb1d450849197c8e61c0606eb21f1962f398b9282fe0bcafdc1a6b029554dd1",
  "record_count": 6,
  "byte_count": 1582,
  "error": null,
  "completed_at": "2026-11-26T10:10:11Z"
}
```

如果下载被截断，本地文件的 SHA-256 几乎必然与回执不一致；
若服务端感知到了断线 / 处理失败，回执状态会是 `incomplete`，
并带 `error` 与 `transmitted_records` / `transmitted_bytes` 供排查。

### 接口约定

| 项 | 内容 |
| --- | --- |
| 联接路径 | `POST /join`（同义：`/api/join`、`/v1/join`、`/api/v1/join`） |
| 导出号（可选） | 四种带法任选：查询参数 `?export_id=`（兼容 `exportId`/`export_no`/`eid`/`id`）、表单字段 `export_id`、JSON 键 `export_id`、请求头 `X-Export-Id`。字符集 `[\w.@:\-]{1,128}`（`\w` 含中文），不含空白 / 斜杠，非法 → `400` |
| 占号规则 | 合法导出号在服务端**原子登记**为 `in_progress`；同号再次提交（无论上一单进行中 / 未完成 / 已完成，也无论换一种传号渠道）→ `409`，响应体含原回执与 `receipt_url`，并带 `Location` 头 |
| 回执查询 | `GET /exports/{export_id}/receipt`（另有大量路径 / 查询别名，见上）；未知号 → `404` |
| 回执状态 | `in_progress` 进行中 / `incomplete` 未完成 / `completed` 已完成；同时给 `status_label` 中文文案与 `completed`/`incomplete`/`in_progress` 布尔位 |
| 完成凭据 | 仅 `completed` 时 `sha256`（另给 `sha256_hex`/`ndjson_sha256`/`sha256_base64` 等别名）、`record_count`、`byte_count` 有值 |
| 入参 | `multipart/form-data` 两个文件字段：`requests`、`attempts` |
| 兼容 | 常见别名 `request(s)_log/file/csv`、`attempt(s)_log/file/csv`、`upstream_attempts`、`req`/`att` 等；两个字段名都不认识但恰好两个文件时按表单顺序识别；也接受同名字段直接给 CSV 文本、`application/json`（`{"requests":"<CSV>","attempts":"<CSV>"}`）、`x-www-form-urlencoded` |
| 表头 | 两份 CSV 都必须含 `request_id` 列（大小写不敏感兜底；兼容 UTF-8 BOM） |
| 成功响应 | `200`，`Content-Type: application/x-ndjson; charset=utf-8`，附加 `X-Accel-Buffering: no` |
| 记录结构 | `{"request": {列: 值}, "attempt": {列: 值} \| null}`，CSV 值一律按字符串保留 |
| 客户端错误 | 缺文件 / 缺 `request_id` 列 / 空 CSV / 非法导出号 → `400`；导出号冲突 → `409`；不支持的 Content-Type → `415`，均为 JSON 错误 |
| 健康检查 | `GET /healthz` → `{"status":"ok"}` |

## 3. 导出号回执是怎么实现的

代码：回执存储在 `app/receipts.py`（标准库 `sqlite3`，无新依赖），
HTTP 生命周期在 `app/main.py` 的 `TrackedNDJSONResponse`，
算子完成信号在 `app/join_core.py` 的 `JoinRunState`。

1. **原子占号。** 回执表主键就是 `export_id`：

   ```sql
   CREATE TABLE export_receipts (
       export_id TEXT PRIMARY KEY,
       status    TEXT NOT NULL,             -- in_progress/completed/incomplete
       sha256 TEXT, record_count INTEGER, byte_count INTEGER,
       transmitted_records INTEGER, transmitted_bytes INTEGER,
       error TEXT, created_at TEXT, updated_at TEXT, completed_at TEXT
   );
   ```

   占号是一次 `INSERT`，主键冲突即返回 `409`；两个相同号的并发请求也只有一个能赢。

2. **“已完成”的双条件。** 只有同时满足才写 `completed`：
   - `JoinRunState.join_completed=True`：联接算子把请求文件所有行真正处理完
     （断连探针命中时算子是提前 `return` 的，HTTP 层据此区分“正常结束”和“提前收尾”）；
   - ASGI 终帧 `http.response.body more_body=False` 已交给下层 `send` 且未抛异常，
     即 HTTP 响应正常发完。

3. **哈希就是实际正文字节。** `TrackedNDJSONResponse` 包装 ASGI `send`，
   对每个 `http.response.body` 帧**增量**喂给 `hashlib.sha256()`，
   不缓存响应体；记录数按帧内 `\n` 字节数累加
   （每条 NDJSON 记录恰好一个真实换行，JSON 字符串内的换行已被转义，不影响计数）。

4. **未完成路径。** 上传 / 解析 / 表头校验阶段失败（含 `400`/`415`）、
   流式阶段异常或被取消、断连探针提前返回、终帧未发出，都会把回执置为
   `incomplete` 并写简短 `error`；若已发出部分数据，还会记录
   `transmitted_records/bytes`。`completed` 的回执不会被后续事件覆盖。

5. **重启恢复。** 回执是已提交的 SQLite 文件，完成记录重启后仍可查。
   应用 lifespan 启动时执行一次
   `UPDATE ... SET status='incomplete' WHERE status='in_progress'`，
   把上次进程被 SIGKILL / 崩溃 / 宕机残留的在途导出统一改记为未完成，
   并在日志输出恢复条数。旧号在新进程里依然是主键冲突，不能复用。

6. **不另存结果。** 回执库只写状态 / 哈希 / 计数 / 错误原因；
   NDJSON 仍然逐行 yield、逐块发送，服务端不保存结果文件。

## 4. 内存、断连、清理是怎么保证的

核心代码在 `app/join_core.py`，HTTP/生命周期在 `app/main.py`。

1. **尝试日志只扫一次，不按请求重扫。**
   第一阶段把 attempts 顺序读一遍，按固定批次（默认 1000 行，
   `CSVJOIN_BATCH_SIZE` 可调）写入临时目录里的 SQLite：

   ```sql
   CREATE TABLE attempt_index (
     request_id TEXT NOT NULL,
     seq        INTEGER NOT NULL,   -- 尝试在原文件中的记录序号
     payload    TEXT NOT NULL,      -- 该行的 JSON 对象
     PRIMARY KEY (request_id, seq)
   ) WITHOUT ROWID;
   ```

   复合主键本身就是 `(request_id, seq)` 聚簇磁盘索引。实测查询计划：
   `SEARCH attempt_index USING PRIMARY KEY (request_id=?)`。
   每个 request 走一次索引查询，**不会为每条请求重扫尝试文件**。

2. **算子内存不随输入 / 匹配行数增长。**
   - Python 侧只有固定大小的插入批次，用完即 `clear()`；
   - SQLite 页缓存用 `PRAGMA cache_size=-8192` 封在约 8 MiB，
     `journal_mode=OFF`、`synchronous=OFF`（一次性可丢弃库）；
   - 取匹配尝试始终 `cursor.fetchone()` 逐行拉，**不用 `fetchall()`**，
     某个 `request_id` 命中几百万条也不会攒在内存；
   - NDJSON 一条 pair `yield` 一行，Starlette 逐块发送并带背压，
     算子内不保存整份结果；回执哈希也是增量计算。
   - 上传本身由 `python-multipart`/Starlette 按 1 MiB 阈值 spool 到磁盘。

3. **顺序。** 请求 CSV 逐行驱动；同一 `request_id` 的尝试
   `ORDER BY seq ASC`（主键天然有序），即尝试文件原行序。

4. **客户端断开就停。** 双保险：
   - 每个插入批次之间、每个请求行 / 每 256 条输出之间调用
     `await request.is_disconnected()` 探针并 `await asyncio.sleep(0)`
     让出事件循环，发现断开立即停止；
   - uvicorn(ASGI 2.3) + Starlette 会在连接断开时经 task group
     取消流式任务，取消异常在批次 / `yield` 边界落地。出数阶段每个
     `yield` 本身就是取消点和背压点。

5. **无论正常还是异常都清理本次临时文件。**
   每次请求用 `tempfile.mkdtemp(prefix="csvjoin-")` 建独立作业目录
   （可用 `CSVJOIN_TMPDIR` 指定根目录），SQLite 文件就在其中。
   流式生成器最外层 `finally: shutil.rmtree(job_dir, ignore_errors=True)`，
   正常结束、处理异常、客户端断连取消三条路径都执行；CSV 包装器关闭时
   连带关闭 `UploadFile.file`，其 spool 临时文件也会立即删除。
   每个作业一个目录，并发请求互不干扰。

## 5. 试跑验证结果（交付前对照改动执行）

### 5.1 自动化测试：58/58 通过

```bash
pip install -r requirements-dev.txt
PYTHONPATH=. python3 -m pytest
# 58 passed
```

其中原有 **27** 个测试全部保持通过；新增 `tests/test_receipts.py`
**31** 个用例，覆盖：

- 完成回执 SHA-256 / 记录数 / 字节数与 `resp.content` 逐字节一致（含 0 行空结果）；
- `export_id` 的 query / 表单 / JSON / 请求头渠道，以及十几个回执路径别名、
  `?export_id=` 查询接口；
- 同号重复 → 409 且原回执不变、跨传号渠道仍冲突；未知号 404、非法号 400；
- 不带号不产生任何回执；
- 表头校验失败 / 415 / JSON 缺字段等“流式之前的处理失败”也记 `incomplete`；
- 用 ASGI 门控夹具在流式过程中观察到 `in_progress`，放行后转 `completed`；
- 直接驱动 ASGI 响应：`http.disconnect` 断连、处理异常均落 `incomplete`
  并记录已传输计数；
- “重启”持久化：新 `ReceiptStore` 打开同一 SQLite，completed 原样保留，
  启动扫描把残留 in_progress 改 incomplete，两种旧号仍不可再占。

内存恒定性用 `tracemalloc` 做了 2 万 vs 20 万匹配行的对照
（`tests/test_join_core.py::test_memory_does_not_grow_with_match_count`）：

```text
tracemalloc peak: 20k=0.33 MiB   200k=0.26 MiB
```

10 倍匹配行数，峰值分配没有增长（断言增量 < 8 MiB、绝对值 < 30 MiB）。

### 5.2 真实 uvicorn + curl：回执专项 12/12 通过

```bash
PYTHONPATH=/tmp/pylibs python3 scripts/receipt_live_verify.py
```

该脚本拉起真实 uvicorn（独立临时回执库），用真实 curl 造流量，包含
**SIGKILL 杀进程 → 重启核对**，实测：

```text
[PASS] F 收齐：curl 成功且回执 completed
[PASS] F SHA-256 / record_count / byte_count 与文件一致
[PASS] G 同号再提交返回 409
[PASS] H 出数中断连：前 3 行可解析，回执 incomplete
[PASS] I 索引阶段到达 100k 进度
[PASS] I 索引阶段断连：回执 incomplete
[PASS] J 崩溃前观察到 stale 回执 in_progress
[PASS] J SIGKILL 后库里 stale 仍为 in_progress
[PASS] J 重启后已完成回执仍可查且哈希不变
[PASS] J 重启后原 in_progress 被改记 incomplete
[PASS] J 重启后旧导出号仍不可复用 (409)
[PASS] K 不带 export_id 调用不变（6 行）
12/12 passed
```

`examples/export_receipt_demo.py` 与 `examples/export-receipt-demo.sh`
对接真实 uvicorn 也分别得到 `6/6` 与三项 `[PASS]`（收齐哈希一致、
截短 → incomplete、复用 → 409）。

### 5.3 原有断连 / 清理 / RSS 现场：14/14 通过

```bash
PYTHONPATH=/tmp/pylibs python3 scripts/live_verify.py
```

该脚本生成 300 万全匹配尝试 + 500 万混合尝试，用真实 curl 制造中途断连并采样
`/proc/<pid>/status`。本次改动后已重新全量跑过，结果仍为 `14/14 passed`
（顺序/null、出数与索引阶段断连即停、日志、临时目录清理、300 万行条数正确、
RSS 峰值 / 增长达标、两并发作业正确且无残留）。实测关键指标：

```text
[PASS] D 大匹配量输出条数正确   (3,000,000 / 3,000,000)
       RSS before=57.3MiB max=59.7MiB growth=2.4MiB samples=1208
[PASS] D 服务器峰值 RSS < 150MiB
[PASS] D RSS 相对增长 < 60MiB
14/14 passed
```

## 6. 目录结构

```text
app/
  main.py          # FastAPI 路由、入参兼容、TrackedNDJSONResponse、回执路由、lifespan
  receipts.py      # 导出号回执 SQLite 存储：占号 / 状态流转 / 重启扫描 / 单例
  join_core.py     # 一次性 SQLite 磁盘索引 + 逐行左联接算子 + JoinRunState
examples/
  requests.csv / attempts.csv
  expected-output.ndjson
  call-api.sh / call_api_python.py            # 原有基础示例
  export_receipt_demo.py                      # 【新】收齐核对 + 截短 + 409 自检（纯标准库）
  export-receipt-demo.sh                      # 【新】curl + sha256sum 版同样演示
tests/
  conftest.py                                 # 【新】每用例独立临时回执库
  test_receipts.py                            # 【新】31 个回执 / 导出号用例
  test_join_core.py / test_http_api.py        # 原算子级 + HTTP 级用例（语义不变）
scripts/
  live_verify.py                              # 原有真实服务器断连 / 清理 / RSS 验证
  receipt_live_verify.py                      # 【新】回执 / 哈希 / 截短 / SIGKILL 重启验证
Dockerfile
docker-compose.yml                            # 【改】新增 csvjoin-receipts 命名卷挂 /data
requirements.txt / requirements-dev.txt
```

## 7. 还有哪些没做 / 已知边界（如实说明）

- **本沙箱没有 Docker / daemon**，因此 `docker compose up --build`
  没能在我这边实际执行；已用 PyYAML 校验 compose 结构，并用等价的
  本地真实 uvicorn（Python 3.11 + 锁定版本依赖）跑完上述全部关键场景。
  Dockerfile / compose 的镜像构建与命名卷挂载未在本机用 docker 实测。
- **“正常发完”是应用 / ASGI 层信号。** 终帧成功交给 uvicorn 的 `send`
  并不等价于客户端进程已经 `read()` 到最后一个字节（极端情况下末段数据
  停在内核 / 负载均衡缓冲区后客户端崩溃）。这正是要同时提供 SHA-256 的原因：
  脚本落盘后比对哈希，任何截断 / 不一致都会被发现；服务端状态用于快速区分
  “进行中 / 未完成 / 已完成”，哈希才是本地文件完整性的最终凭据。
  常见的“读到一半被杀 / 主动掐断”都会可靠落 `incomplete`（已实测）。
- **回执库是本地 SQLite 文件，定位单副本 / 单 worker。** compose 与
  Dockerfile 都是单 uvicorn worker + 命名卷。若要多副本水平扩展并共享导出号
  唯一性，需要把 `CSVJOIN_RECEIPT_DB` 放到多副本共享的数据库
  （可把 `app/receipts.py` 的 `ReceiptStore` 换成 Postgres/Redis 实现，
  接口很小），或让负载均衡对同一导出号做亲和路由。
- **内存保证针对“行数”维度**：固定批次、逐行取数、逐行输出、哈希增量。
  若单个 CSV 字段本身大到反常（例如一行里塞几百 MiB），这一行仍需进内存，
  即内存复杂度为 `O(batch_size + max_row_size)`，而不是严格 `O(1)`。
- CSV 按标准库 `csv` 解析，支持引号内换行；重名列以后值覆盖前值，
  空表头用 `_column_n` 兜底；尾部缺列补 `null`，超出表头的列忽略。
- 没有加鉴权 / TLS：服务定位为内网值班工具，如需公网暴露请放在网关或反向代理之后并加鉴权。
- 处理中途（200 响应头已发出后）若出现磁盘满、CSV 非法字节等错误，
  无法再改成 HTTP 4xx；现在会记录异常、清理临时文件、中止流并把回执记为
  `incomplete`，但不会额外发错误事件行，以免污染正常 NDJSON 记录 schema。
- 没有做按 `request_id` 过滤 / 时间范围裁剪、回执列表分页 / 清理过期回执等
  额外功能；严格按两份文件全量左联接实现。回执会随时间累积，
  目前需运维自行清理 SQLite 行 / 文件（可按 `created_at` 归档删除）。
