"""网关请求日志 × 上游尝试日志的低内存左联接 API。

启动：
    uvicorn app.main:app --host 0.0.0.0 --port 8000

接口：
    POST /join            （同义路径 /api/join、/v1/join）
        multipart/form-data 上传两份 UTF-8 CSV：
            requests  —— 请求日志（规范字段名，兼容 request/request_log/...）
            attempts  —— 上游尝试日志（兼容 attempt/attempt_log/...）
        也支持 application/json：
            {"requests": "<CSV 文本>", "attempts": "<CSV 文本>"}

        可带“导出号” export_id（查询参数 / 表单字段 / JSON 字段 /
        X-Export-Id 请求头均可）。带号调用会产生持久化回执，同一个号
        只能接单一次；不带号的调用行为与旧版完全一致。

    GET  /exports/{export_id}/receipt   按导出号查回执
         （同义：/exports/{id}、/receipts/{id}、/receipt/{id}、
           /join/receipt/{id} 及 /api、/v1 前缀；也支持 GET /receipt?export_id=）
         状态 status：in_progress（进行中）/ incomplete（未完成）/
         completed（已完成，附 NDJSON 正文 SHA-256 与记录数）

    GET  /healthz         健康检查
    GET  /                用法说明

输出：application/x-ndjson，每行一条记录：
    {"request": { ...请求行... }, "attempt": { ...尝试行... } | null}
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import logging
import os
import re
import shutil
import tempfile
from contextlib import asynccontextmanager
from pathlib import Path
from typing import BinaryIO

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from starlette.datastructures import UploadFile

from .join_core import (
    CsvFormatError,
    JoinRunState,
    find_join_column,
    left_join_ndjson,
    read_header,
)
from .receipts import ReceiptStore, get_store

logging.basicConfig(
    level=os.environ.get("CSVJOIN_LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
logger = logging.getLogger("csvjoin.api")

# 本次作业临时 SQLite 索引所在根目录；不设置则用系统临时目录。
TMP_ROOT = os.environ.get("CSVJOIN_TMPDIR") or None
if TMP_ROOT:
    Path(TMP_ROOT).mkdir(parents=True, exist_ok=True)

NDJSON_MEDIA_TYPE = "application/x-ndjson; charset=utf-8"
STREAM_HEADERS = {
    "Cache-Control": "no-store",
    "X-Accel-Buffering": "no",  # 禁 nginx 缓冲，保证逐行可达
}

# 导出号允许 Unicode 单词字符（含中文）以及 . @ : - _，长度 1..128。
# 不允许空白 / 斜杠 / ? # 等，保证能直接放进 URL 路径。
EXPORT_ID_PATTERN = re.compile(r"^[\w.@:\-]{1,128}$", re.UNICODE)
EXPORT_ID_FIELD_ALIASES = {
    "export_id",
    "exportid",
    "export",
    "export_no",
    "exportno",
    "export_key",
    "exportkey",
    "eid",
}


@asynccontextmanager
async def lifespan(app: FastAPI):
    # 重启恢复：上次进程没来得及收尾的 in_progress 全部改记未完成。
    # 已完成回执已落盘，不受影响、仍可查询。
    try:
        store = get_store()
        swept = store.sweep_in_progress_on_startup()
        if swept:
            logger.warning(
                "startup recovery: %d in-progress export receipt(s) from a "
                "previous run marked incomplete",
                swept,
            )
    except Exception:
        # 回执库打不开不应阻止联接主服务启动（不带导出号仍可用）
        logger.exception("receipt store startup recovery failed")
    yield


app = FastAPI(
    title="CSV Request/Attempt Left Join",
    version="1.1.0",
    lifespan=lifespan,
    description=(
        "低内存流式左联接：按请求文件行序返回 NDJSON，"
        "同 request_id 的每个 请求行×尝试行 pair 输出一行，"
        "无匹配尝试时 attempt=null。支持 export_id 导出号与回执："
        "按号查询 in_progress / incomplete / completed，"
        "完成回执给出本次 NDJSON 正文 SHA-256 与记录数。"
    ),
)

REQUEST_ALIASES = {
    "requests",
    "request",
    "request_log",
    "requestlog",
    "requests_csv",
    "request_file",
    "requests_file",
    "req",
}
ATTEMPT_ALIASES = {
    "attempts",
    "attempt",
    "attempt_log",
    "attemptlog",
    "attempts_csv",
    "attempt_file",
    "attempts_file",
    "upstream_attempts",
    "upstream_attempts_csv",
    "upstream_attempt",
    "upstream",
    "att",
}

# 方便浏览器内 /demo 或任意内网页面直接调用
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
    expose_headers=["Location"],
)


def _canonical_field(name: str) -> str:
    """把 requestLog / request-log_csv 之类的字段名归一化成下划线小写，
    并剥掉常见的 _csv/_file/_data/_log 后缀，扩大可直接对接的命名范围。"""
    raw = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", str(name))
    key = "".join("_" if ch in "- " else ch for ch in raw.lower())
    while True:
        for suffix in ("_logs", "_log", "_csv", "_file", "_data"):
            if key.endswith(suffix) and len(key) > len(suffix):
                key = key[: -len(suffix)]
                break
        else:
            return key


@app.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


_DEMO_HTML = """<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>请求 × 上游尝试 左联接演示</title>
<style>
 body{font:14px/1.5 system-ui,sans-serif;margin:24px;max-width:980px}
 .row{display:flex;gap:16px;flex-wrap:wrap;margin:12px 0}
 label{display:flex;flex-direction:column;gap:4px}
 pre{background:#0f172a;color:#d1fae5;padding:12px;border-radius:8px;
     height:420px;overflow:auto;white-space:pre-wrap;word-break:break-all}
 button{padding:8px 18px;border:0;border-radius:6px;background:#2563eb;color:#fff;cursor:pointer}
 button.secondary{background:#b91c1c}
 code{background:#eef2ff;padding:1px 4px;border-radius:4px}
</style>
</head>
<body>
<h2>网关请求日志 × 上游尝试日志 — 低内存左联接</h2>
<p>选择两份带 <code>request_id</code> 的 UTF-8 CSV，点击“开始联接”。
输出为逐行到达的 NDJSON；点“停止（模拟客户端断连）”后服务器会立即停止处理并清理临时索引。</p>
<div class="row">
 <label>请求日志 requests <input type="file" id="req" accept=".csv,text/csv"></label>
 <label>尝试日志 attempts <input type="file" id="att" accept=".csv,text/csv"></label>
</div>
<div class="row">
 <label>导出号 export_id（同号不可重复提交；留空自动生成）
   <input id="eid" size="38" autocomplete="off">
 </label>
 <span id="receipt"><span id="receiptMsg"></span> <a href="#" id="receiptLink" style="display:none" target="_blank">查看完整回执 JSON</a></span>
</div>
<div class="row">
 <button id="go">开始联接</button>
 <button id="stop" class="secondary" disabled>停止（断连）</button>
 <span id="stat"></span>
</div>
<pre id="out"></pre>
<script>
let receiptTimer = null;
let lastUsedExportId = null;
function newExportId() {
  return 'web-' + Date.now().toString(36) + '-' +
         Math.random().toString(16).slice(2, 10);
}
document.getElementById('eid').value = newExportId();

async function pollReceipt(id) {
  const msg = document.getElementById('receiptMsg');
  const link = document.getElementById('receiptLink');
  if (receiptTimer) { clearInterval(receiptTimer); receiptTimer = null; }
  const url = '/exports/' + encodeURIComponent(id) + '/receipt';
  link.href = url; link.style.display = 'inline';
  const tick = async () => {
    try {
      const r = await fetch(url);
      if (!r.ok) { msg.textContent = '回执等待中（HTTP ' + r.status + '）…'; return; }
      const d = await r.json();
      let text = '回执状态：' + d.status + '（' + (d.status_label || '') + '）';
      if (d.status === 'completed') {
        text += '；记录 ' + d.record_count + ' 条 / ' + d.byte_count +
               ' 字节；SHA-256=' + (d.sha256 || '').slice(0, 20) + '…';
      } else if (d.status === 'incomplete') {
        text += '；原因：' + (d.error || 'unknown') +
               '；断线前已发 ' + (d.transmitted_records ?? '?') + ' 行';
      }
      msg.textContent = text;
      if (d.status === 'completed' || d.status === 'incomplete') {
        clearInterval(receiptTimer); receiptTimer = null;
      }
    } catch (e) { /* 轮询忽略瞬时错误 */ }
  };
  await tick();
  if (receiptTimer === null) receiptTimer = setInterval(tick, 800);
}
</script>
<script>
let controller = null;
const out = document.getElementById('out');
const stat = document.getElementById('stat');
document.getElementById('go').onclick = async () => {
  const req = document.getElementById('req').files[0];
  const att = document.getElementById('att').files[0];
  if (!req || !att) { alert('请先选择两份 CSV'); return; }
  const fd = new FormData();
  fd.append('requests', req); fd.append('attempts', att);
  const eidInput = document.getElementById('eid');
  let exportId = eidInput.value.trim();
  // 同一个号只能用一次：再次点击时若还是上一单的号，自动换新号
  if (!exportId || exportId === lastUsedExportId) exportId = newExportId();
  eidInput.value = exportId;
  lastUsedExportId = exportId;
  document.getElementById('receiptMsg').textContent = '回执：in_progress（进行中）…';
  pollReceipt(exportId);
  controller = new AbortController();
  document.getElementById('stop').disabled = false;
  out.textContent = ''; let n = 0; const t0 = performance.now();
  try {
    const resp = await fetch('/join', {method:'POST', body:fd, signal:controller.signal});
    if (!resp.ok) { out.textContent = 'HTTP ' + resp.status + '\\n' + await resp.text(); return; }
    const reader = resp.body.getReader();
    const dec = new TextDecoder(); let buf = '';
    while (true) {
      const {value, done} = await reader.read();
      if (done) break;
      buf += dec.decode(value, {stream:true});
      let i;
      while ((i = buf.indexOf('\\n')) >= 0) {
        const line = buf.slice(0, i); buf = buf.slice(i+1);
        if (line) { n++; out.textContent += line + '\\n'; out.scrollTop = out.scrollHeight; }
      }
      stat.textContent = n + ' 行, ' + ((performance.now()-t0)/1000).toFixed(1) + 's';
    }
    stat.textContent = '完成：' + n + ' 行, ' + ((performance.now()-t0)/1000).toFixed(1) + 's';
  } catch (e) {
    stat.textContent = '已中断：' + e.name + '，服务器应已停止并清理临时文件';
  } finally {
    document.getElementById('stop').disabled = true; controller = null;
  }
};
document.getElementById('stop').onclick = () => controller && controller.abort();
</script>
</body></html>
"""


@app.get("/demo", response_class=HTMLResponse)
async def demo() -> str:
    return _DEMO_HTML


@app.get("/")
async def root() -> JSONResponse:
    return JSONResponse(
        {
            "service": "csv-request-attempt-left-join",
            "version": app.version,
            "endpoint": "POST /join",
            "export_id": {
                "how_to_pass": [
                    "?export_id=YOUR-ID",
                    "form field export_id",
                    "JSON key export_id",
                    "header X-Export-Id",
                ],
                "rule": "同一个 export_id 只能接单一次，重复使用返回 409",
                "receipt": "GET /exports/{export_id}/receipt",
                "statuses": ["in_progress", "incomplete", "completed"],
                "completed_fields": ["sha256", "record_count", "byte_count"],
            },
            "content_types": [
                "multipart/form-data (fields: requests, attempts, export_id?)",
                'application/json ({"requests": csv_text, "attempts": csv_text, "export_id": "..."?})',
            ],
            "output": "application/x-ndjson; charset=utf-8",
            "record": {"request": "object", "attempt": "object|null"},
            "example_curl": (
                'curl -N -F "requests=@requests.csv" '
                '-F "attempts=@attempts.csv" '
                '-F "export_id=export-20261126-0001" '
                "http://127.0.0.1:8000/join"
            ),
            "receipt_curl": (
                "curl http://127.0.0.1:8000/exports/"
                "export-20261126-0001/receipt"
            ),
        }
    )


def _pick_named(
    files: list[tuple[str, UploadFile]], aliases: set[str]
) -> UploadFile | None:
    for name, upload in files:
        if _canonical_field(name) in aliases:
            return upload
    return None


def resolve_multipart_streams(
    form_items: list[tuple[str, object]],
) -> tuple[BinaryIO, BinaryIO]:
    """从 multipart 表单解析 (requests 流, attempts 流)。

    支持：
    - 文件字段（UploadFile，规范名 requests/attempts 及常见别名）；
    - 同名字段直接给 CSV 文本；
    - 名字都不认识但恰好有两个文件时，按 multipart 顺序
      第一个当 requests、第二个当 attempts。
    """
    files: list[tuple[str, UploadFile]] = [
        (name, value)
        for name, value in form_items
        if isinstance(value, UploadFile)
    ]

    req_up = _pick_named(files, REQUEST_ALIASES)
    att_up = _pick_named(files, ATTEMPT_ALIASES)
    all_uploads = [value for _, value in files]

    if req_up is None and att_up is None and len(all_uploads) == 2:
        req_up, att_up = all_uploads[0], all_uploads[1]
    else:
        if req_up is None:
            others = [u for u in all_uploads if u is not att_up]
            if len(others) == 1:
                req_up = others[0]
        if att_up is None:
            others = [u for u in all_uploads if u is not req_up]
            if len(others) == 1:
                att_up = others[0]

    # 文件没匹配到时，允许同名字段是普通文本（CSV 字符串）
    req_stream: BinaryIO | None = req_up.file if req_up is not None else None
    att_stream: BinaryIO | None = att_up.file if att_up is not None else None
    if req_stream is None:
        for name, value in form_items:
            if _canonical_field(name) in REQUEST_ALIASES and isinstance(
                value, str
            ):
                req_stream = io.BytesIO(value.encode("utf-8"))
                break
    if att_stream is None:
        for name, value in form_items:
            if _canonical_field(name) in ATTEMPT_ALIASES and isinstance(
                value, str
            ):
                att_stream = io.BytesIO(value.encode("utf-8"))
                break

    if req_stream is None or att_stream is None:
        received = [
            f"{name}:{type(value).__name__}" for name, value in form_items
        ]
        raise HTTPException(
            status_code=400,
            detail=(
                "需要两份 CSV：requests（请求日志）和 attempts"
                f"（上游尝试日志）。收到的表单字段：{received}"
            ),
        )
    return req_stream, att_stream


def _validate_headers(
    requests_binary: BinaryIO, attempts_binary: BinaryIO
) -> None:
    """在响应头发出之前完成表头校验，以便能返回 4xx JSON。"""
    try:
        req_header = read_header(requests_binary)
        att_header = read_header(attempts_binary)
    except CsvFormatError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    missing: list[str] = []
    if find_join_column(req_header) < 0:
        missing.append("requests")
    if find_join_column(att_header) < 0:
        missing.append("attempts")
    if missing:
        raise HTTPException(
            status_code=400,
            detail=(
                f"{', '.join(missing)} CSV 中找不到 request_id 列；"
                f"requests 表头={req_header!r}, attempts 表头={att_header!r}"
            ),
        )


async def _parse_json_payload(request: Request) -> dict:
    try:
        payload = await request.json()
    except Exception as exc:
        raise HTTPException(
            status_code=400, detail="请求体不是合法 JSON"
        ) from exc
    if not isinstance(payload, dict):
        raise HTTPException(
            status_code=400,
            detail="JSON 体必须是对象，包含 requests 和 attempts 两个 CSV 字符串",
        )
    return payload


def _export_id_from_payload(payload: dict) -> str | None:
    for key, value in payload.items():
        if _canonical_field(key) not in EXPORT_ID_FIELD_ALIASES:
            continue
        if isinstance(value, str):
            return value
        # 兼容数字型导出号（bool 是 int 子类，要排除）
        if isinstance(value, int) and not isinstance(value, bool):
            return str(value)
    return None


def _json_streams_from_payload(
    payload: dict,
) -> tuple[BinaryIO, BinaryIO]:
    def find_text(aliases: set[str]) -> str | None:
        for key, value in payload.items():
            if _canonical_field(key) in aliases and isinstance(value, str):
                return value
        return None

    req_text = find_text(REQUEST_ALIASES)
    att_text = find_text(ATTEMPT_ALIASES)
    if req_text is None or att_text is None:
        raise HTTPException(
            status_code=400,
            detail="JSON 体必须包含 requests 和 attempts 两个 CSV 文本字段",
        )
    return (
        io.BytesIO(req_text.encode("utf-8")),
        io.BytesIO(att_text.encode("utf-8")),
    )


async def _resolve_json_body(
    request: Request,
) -> tuple[BinaryIO, BinaryIO]:
    """旧内部辅助：解析 JSON 体并返回 (requests 流, attempts 流)。

    导出号提取走 :func:`_parse_json_payload` +
    :func:`_export_id_from_payload`，以便先占号再做字段校验。
    """
    payload = await _parse_json_payload(request)
    return _json_streams_from_payload(payload)


def _clean_export_id(raw: object) -> str | None:
    """校验并规范化导出号；空值视为“不带号”，非法值报 400。"""
    if raw is None:
        return None
    eid = str(raw).strip()
    if not eid:
        return None
    if not EXPORT_ID_PATTERN.fullmatch(eid):
        raise HTTPException(
            status_code=400,
            detail=(
                "export_id 非法：只允许 1..128 个字符，可为 Unicode 文字、"
                "数字、下划线、点、冒号、@、连字符，且不能含空白或斜杠。"
                f"收到：{eid[:160]!r}"
            ),
        )
    return eid


def _export_id_from_form(
    form_items: list[tuple[str, object]],
) -> str | None:
    for name, value in form_items:
        if (
            _canonical_field(name) in EXPORT_ID_FIELD_ALIASES
            and isinstance(value, str)
        ):
            return value
    return None


def receipt_path(export_id: str) -> str:
    from urllib.parse import quote

    return f"/exports/{quote(export_id, safe='')}/receipt"


class TrackedNDJSONResponse(StreamingResponse):
    """逐行流式响应，同时增量计算实际下发字节的 SHA-256。

    完成判定（两者缺一不可）：

    1. ``run_state.join_completed`` 为 True —— 联接算子真正跑完，
       不是被断连探针提前 return / 被取消；
    2. ASGI 的终帧 ``http.response.body more_body=False`` 已交给
       下层 ``send`` 且未抛异常 —— HTTP 响应正常发完。

    任何异常 / 取消，或条件不满足，都把回执记为 incomplete。
    哈希只在发送路径上增量 update，不缓存响应体。
    """

    def __init__(
        self,
        content,
        *,
        export_id: str,
        store: ReceiptStore,
        run_state: JoinRunState,
    ) -> None:
        super().__init__(
            content,
            media_type=NDJSON_MEDIA_TYPE,
            headers=STREAM_HEADERS,
        )
        self.export_id = export_id
        self.store = store
        self.run_state = run_state
        self._hasher = hashlib.sha256()
        self._byte_count = 0
        self._record_count = 0
        self._terminal_frame_passed = False

    def _settle_incomplete(self, reason: str) -> None:
        self.store.mark_incomplete(
            self.export_id,
            reason,
            transmitted_records=self._record_count,
            transmitted_bytes=self._byte_count,
        )

    async def __call__(self, scope, receive, send) -> None:  # type: ignore[override]
        async def tracking_send(message) -> None:
            if message.get("type") == "http.response.body":
                body = message.get("body", b"") or b""
                if body:
                    # 必须在调用下层 send 之前哈希：这就是“本次发出的正文”。
                    self._hasher.update(body)
                    self._byte_count += len(body)
                    # 每条 NDJSON 记录恰好一个 \n；按字节数换行不受分块影响。
                    self._record_count += body.count(b"\n")
            await send(message)
            if (
                message.get("type") == "http.response.body"
                and not message.get("more_body", False)
            ):
                self._terminal_frame_passed = True

        try:
            await super().__call__(scope, receive, tracking_send)
        except asyncio.CancelledError:
            # uvicorn(ASGI 2.3) 在客户端断连时经 task group 取消流任务，
            # 某些 anyio 版本下取消也可能被吸收而正常返回，因此 else 里
            # 还要再用 run_state 判定一次。
            logger.info(
                "export %s cancelled before completion", self.export_id
            )
            self._settle_incomplete(
                "connection cancelled (client disconnected or server shutting down)"
            )
            raise
        except Exception as exc:
            logger.exception("export %s failed while streaming", self.export_id)
            self._settle_incomplete(f"{type(exc).__name__}: {exc}")
            raise
        else:
            if self.run_state.join_completed and self._terminal_frame_passed:
                self.store.mark_completed(
                    self.export_id,
                    sha256=self._hasher.hexdigest(),
                    record_count=self._record_count,
                    byte_count=self._byte_count,
                )
            elif not self.run_state.join_completed:
                self._settle_incomplete(
                    "client disconnected before the join finished"
                )
            else:
                self._settle_incomplete(
                    "response did not reach its terminal frame"
                )


def _conflict_response(store: ReceiptStore, export_id: str) -> JSONResponse:
    """导出号已被用过：409 + 原回执位置，原回执保持不变。"""
    existing = store.get(export_id)
    url = receipt_path(export_id)
    logger.info(
        "export_id %s already used (status=%s), rejecting repeat",
        export_id,
        existing.get("status") if existing else "?",
    )
    return JSONResponse(
        status_code=409,
        content={
            "error": "export_id_already_accepted",
            "message": (
                f"导出号 {export_id!r} 已被接单，不能重复使用；"
                "请换新的 export_id，或按 receipt_url 查询原回执。"
            ),
            # 兼容可能的 detail 取值习惯
            "detail": "export_id already accepted; choose a new one",
            "export_id": export_id,
            "status": existing.get("status") if existing else None,
            "receipt_url": url,
            "receipt": existing,
        },
        headers={"Location": url},
    )


@app.post("/join")
@app.post("/api/join")
@app.post("/v1/join")
@app.post("/api/v1/join")
async def join_logs(request: Request):
    content_type = request.headers.get("content-type", "").lower()

    # 导出号渠道 1/2：query / header，与 Content-Type 无关，可最早占号
    qp = request.query_params
    export_id = _clean_export_id(
        qp.get("export_id")
        or qp.get("exportId")
        or qp.get("export_no")
        or qp.get("eid")
        or qp.get("id")
    )
    if export_id is None:
        export_id = _clean_export_id(request.headers.get("x-export-id"))

    store: ReceiptStore | None = get_store() if export_id is not None else None
    if export_id is not None and store is not None:
        # 原子占号：同一个号并发提交也只有一个能赢
        if not store.claim(export_id):
            return _conflict_response(store, export_id)

    def mark_setup_failed(exc: BaseException) -> None:
        if store is None or export_id is None:
            return
        if isinstance(exc, HTTPException):
            reason = (
                f"request rejected before streaming: "
                f"HTTP {exc.status_code}: {str(exc.detail)[:200]}"
            )
        else:
            reason = f"{type(exc).__name__}: {exc}"
        store.mark_incomplete(export_id, reason)

    try:
        if (
            "multipart/form-data" in content_type
            or "application/x-www-form-urlencoded" in content_type
        ):
            # python-multipart 把大文件自动 spool 到磁盘（默认 >1MiB），不占内存
            form = await request.form()
            form_items = form.multi_items()

            # 导出号渠道 3：普通表单字段（先占号，再解析文件，
            # 这样缺文件之类的 400 也会留下 incomplete 回执）
            if export_id is None:
                export_id = _clean_export_id(_export_id_from_form(form_items))
                if export_id is not None:
                    store = get_store()
                    if not store.claim(export_id):
                        return _conflict_response(store, export_id)

            requests_binary, attempts_binary = resolve_multipart_streams(
                form_items
            )
        elif "application/json" in content_type:
            # 导出号渠道 4：JSON 字段。先解析对象并占号，
            # 再校验 requests/attempts，保证缺字段的 400 也有未完成回执。
            payload = await _parse_json_payload(request)
            if export_id is None:
                export_id = _clean_export_id(_export_id_from_payload(payload))
                if export_id is not None:
                    store = get_store()
                    if not store.claim(export_id):
                        return _conflict_response(store, export_id)
            requests_binary, attempts_binary = _json_streams_from_payload(
                payload
            )
        else:
            raise HTTPException(
                status_code=415,
                detail=(
                    "请使用 multipart/form-data 上传 requests、attempts 两份 CSV，"
                    "或用 application/json / x-www-form-urlencoded 提交 CSV 文本"
                ),
            )

        # 提前校验：此时尚未发送 200 响应头，错误可以正常返回 4xx。
        # 带导出号时，这类处理失败同样把回执记为 incomplete（号已占用）。
        _validate_headers(requests_binary, attempts_binary)

        job_dir = Path(tempfile.mkdtemp(prefix="csvjoin-", dir=TMP_ROOT))
    except asyncio.CancelledError as exc:
        # 上传 / 解析阶段客户端就断开
        mark_setup_failed(exc)
        raise
    except HTTPException as exc:
        mark_setup_failed(exc)
        raise
    except Exception as exc:
        mark_setup_failed(exc)
        raise

    logger.info(
        "job %s start (tmp=%s, export_id=%s)",
        job_dir.name,
        job_dir,
        export_id or "-",
    )

    run_state = JoinRunState()

    async def managed_body():
        try:
            async for line in left_join_ndjson(
                requests_binary,
                attempts_binary,
                job_dir,
                is_disconnected=request.is_disconnected,
                run_state=run_state,
            ):
                yield line
        except asyncio.CancelledError:
            # 真实客户端断连时 uvicorn/Starlette 会取消该任务
            logger.info(
                "job %s cancelled because client disconnected", job_dir.name
            )
            raise
        except Exception:
            logger.exception("job %s failed", job_dir.name)
            raise
        finally:
            # 无论正常结束、校验/处理异常还是客户端断连取消，都清理本次目录
            shutil.rmtree(job_dir, ignore_errors=True)
            logger.info(
                "job %s temp cleaned (exists=%s)",
                job_dir.name,
                job_dir.exists(),
            )

    if export_id is None or store is None:
        # 不带导出号：与旧版完全一致的普通流式响应，不做哈希 / 回执开销
        return StreamingResponse(
            managed_body(),
            media_type=NDJSON_MEDIA_TYPE,
            headers=STREAM_HEADERS,
        )

    return TrackedNDJSONResponse(
        managed_body(),
        export_id=export_id,
        store=store,
        run_state=run_state,
    )


# ----------------------------------------------------------------------
# 回执查询
# ----------------------------------------------------------------------
_RECEIPT_PATHS = [
    # 最规范的 REST 路径
    "/exports/{export_id}/receipt",
    "/api/exports/{export_id}/receipt",
    "/v1/exports/{export_id}/receipt",
    "/api/v1/exports/{export_id}/receipt",
    # /exports/{id} 直接返回执
    "/exports/{export_id}",
    "/api/exports/{export_id}",
    "/exports/{export_id}/status",
    # 单数 export
    "/export/{export_id}/receipt",
    "/export/{export_id}",
    "/export/{export_id}/status",
    # receipts / receipt 顶层别名
    "/receipts/{export_id}",
    "/receipt/{export_id}",
    "/api/receipts/{export_id}",
    "/v1/receipts/{export_id}",
    "/api/v1/receipts/{export_id}",
    # 挂在 /join 命名空间下
    "/join/receipts/{export_id}",
    "/join/receipt/{export_id}",
    "/join/exports/{export_id}/receipt",
    "/join/export/{export_id}/receipt",
    "/join/{export_id}/receipt",
    "/api/join/receipts/{export_id}",
    "/api/join/receipt/{export_id}",
]


async def _receipt_endpoint(export_id: str):
    receipt = get_store().get(export_id)
    if receipt is None:
        raise HTTPException(
            status_code=404,
            detail={
                "message": "查不到该导出号的回执（服务可能未配置持久化回执库）",
                "export_id": export_id,
            },
        )
    return receipt


for _path in _RECEIPT_PATHS:
    app.add_api_route(
        _path,
        _receipt_endpoint,
        methods=["GET"],
        include_in_schema=False,
    )


@app.get("/receipt", include_in_schema=False)
@app.get("/receipts", include_in_schema=False)
@app.get("/join/receipt", include_in_schema=False)
@app.get("/join/receipts", include_in_schema=False)
@app.get("/api/join/receipt", include_in_schema=False)
async def receipt_by_query(
    export_id: str | None = None,
    exportId: str | None = None,
    export_no: str | None = None,
    eid: str | None = None,
    id: str | None = None,
):
    eid_clean = _clean_export_id(
        export_id or exportId or export_no or eid or id
    )
    if eid_clean is None:
        raise HTTPException(
            status_code=400,
            detail="请用 ?export_id=... 指定要查询的导出号",
        )
    return await _receipt_endpoint(eid_clean)
