#!/usr/bin/env python3
"""导出号 + 回执的端到端示例：演示“收齐核对”和“下载截短”。

只依赖 Python 标准库；服务端默认 http://127.0.0.1:8000，
可用环境变量 BASE_URL 覆盖，例如：

    BASE_URL=http://your-host:8000 python3 examples/export_receipt_demo.py

三个场景：
  1. full      带 export_id 收齐整份 NDJSON 到本地文件，
               用回执里的 SHA-256 / record_count 核对本地文件；
  2. truncate  故意只读 3 行就断开（模拟值班脚本下载中断），
               轮询回执，应得到 incomplete（未完成）；
               这 3 行本身都是合法 JSON —— 正是“每行能解析、文件却不全”；
  3. reuse     同一个 export_id 再提交一次，应被 409 拒绝。

全部符合预期时进程退出码为 0，否则为 1。
"""

from __future__ import annotations

import hashlib
import http.client
import json
import os
import socket
import struct
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from urllib.parse import urlparse

BASE_URL = os.environ.get("BASE_URL", "http://127.0.0.1:8000").rstrip("/")
HERE = Path(__file__).resolve().parent
REPO = HERE.parent

results: list[tuple[str, bool, str]] = []


def report(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name} {detail}")


def _connection() -> tuple[str, int, str]:
    u = urlparse(BASE_URL)
    return u.scheme, u.hostname or "127.0.0.1", u.port or (443 if u.scheme == "https" else 80)


def post_multipart_stream(
    fields: dict[str, str],
    files: dict[str, tuple[str, bytes, str]],
    path: str = "/join",
):
    """发起 multipart POST，返回 (http.client 连接, 响应)，响应可逐行 readline。"""
    _scheme, host, port = _connection()
    boundary = "----csvjoindemo" + uuid.uuid4().hex
    chunks: list[bytes] = []
    for name, value in fields.items():
        chunks.append(
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="{name}"\r\n\r\n'
            f"{value}\r\n".encode("utf-8")
        )
    for name, (filename, data, ctype) in files.items():
        chunks.append(
            f"--{boundary}\r\n"
            f'Content-Disposition: form-data; name="{name}"; '
            f'filename="{filename}"\r\n'
            f"Content-Type: {ctype}\r\n\r\n".encode("utf-8")
        )
        chunks.append(data)
        chunks.append(b"\r\n")
    chunks.append(f"--{boundary}--\r\n".encode("utf-8"))
    body = b"".join(chunks)

    conn = http.client.HTTPConnection(host, port, timeout=60)
    conn.request(
        "POST",
        path,
        body=body,
        headers={
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "Content-Length": str(len(body)),
            "Accept": "application/x-ndjson",
        },
    )
    resp = conn.getresponse()
    return conn, resp


def get_receipt(export_id: str) -> dict:
    url = f"{BASE_URL}/exports/{export_id}/receipt"
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.loads(r.read().decode("utf-8"))


def wait_terminal(export_id: str, timeout: float = 30.0) -> dict:
    """轮询直到 status != in_progress（completed / incomplete）。"""
    deadline = time.time() + timeout
    last: dict = {}
    while time.time() < deadline:
        try:
            last = get_receipt(export_id)
        except urllib.error.URLError:
            last = {}
        if last.get("status") in ("completed", "incomplete"):
            return last
        time.sleep(0.3)
    raise TimeoutError(f"receipt {export_id} did not settle: {last}")


def scenario_full() -> str:
    export_id = "demo-full-" + uuid.uuid4().hex[:12]
    req_bytes = (REPO / "examples" / "requests.csv").read_bytes()
    att_bytes = (REPO / "examples" / "attempts.csv").read_bytes()
    out_file = HERE / f"download-{export_id}.ndjson"

    conn, resp = post_multipart_stream(
        {"export_id": export_id},
        {
            "requests": ("requests.csv", req_bytes, "text/csv"),
            "attempts": ("attempts.csv", att_bytes, "text/csv"),
        },
    )
    if resp.status != 200:
        report("full 请求返回 200", False, f"status={resp.status} {resp.read()[:200]!r}")
        conn.close()
        return export_id

    hasher = hashlib.sha256()
    lines = 0
    with out_file.open("wb") as out:
        while True:
            raw = resp.readline()
            if not raw:
                break
            out.write(raw)
            hasher.update(raw)
            lines += raw.count(b"\n")
    conn.close()

    local_sha = hasher.hexdigest()
    receipt = wait_terminal(export_id)

    ok_status = receipt.get("status") == "completed"
    ok_sha = receipt.get("sha256") == local_sha
    ok_count = receipt.get("record_count") == lines
    ok_bytes = receipt.get("byte_count") == out_file.stat().st_size
    report(
        "full 回执为 completed",
        ok_status,
        f"status={receipt.get('status')}",
    )
    report(
        "full SHA-256 与本地文件一致",
        ok_sha,
        f"local={local_sha[:16]}… receipt={str(receipt.get('sha256'))[:16]}…",
    )
    report(
        "full 记录数 / 字节数一致",
        ok_count and ok_bytes,
        f"local_lines={lines} receipt_records={receipt.get('record_count')} "
        f"file_bytes={out_file.stat().st_size} receipt_bytes={receipt.get('byte_count')}",
    )
    if ok_status and ok_sha and ok_count and ok_bytes:
        print(f"     已保存并核对：{out_file}")
    else:
        print(f"     核对失败，保留文件供排查：{out_file}")
    return export_id


def _write_big_fixture() -> tuple[bytes, bytes]:
    """造一个足够大的单 request_id 热数据，确保读 3 行断开时服务还在出数。"""
    n = int(os.environ.get("DEMO_TRUNCATE_ROWS", "120000"))
    requests_csv = b"request_id,path\nshot,/hot-path\n"
    buf = ["request_id,n,padding"]
    buf.extend(f"shot,{i},pad-{i % 997}" for i in range(n))
    attempts_csv = ("\n".join(buf) + "\n").encode("utf-8")
    return requests_csv, attempts_csv


def scenario_truncate() -> None:
    export_id = "demo-trunc-" + uuid.uuid4().hex[:12]
    req_bytes, att_bytes = _write_big_fixture()

    conn, resp = post_multipart_stream(
        {"export_id": export_id},
        {
            "requests": ("requests.csv", req_bytes, "text/csv"),
            "attempts": ("attempts.csv", att_bytes, "text/csv"),
        },
    )
    if resp.status != 200:
        report("truncate 请求返回 200", False, f"status={resp.status}")
        conn.close()
        return

    # 只读 3 行：每行都是合法 JSON，然后立刻粗暴关闭连接
    parsed_ok = 0
    for _ in range(3):
        line = resp.readline()
        if not line:
            break
        json.loads(line.decode("utf-8"))  # 每行都能解析
        parsed_ok += 1
    # close() 丢弃未读字节；设置 SO_LINGER 0 使关闭直接发 RST，
    # 确保服务端立刻感知断连（而不是优雅 FIN 后仍把缓冲数据发完）。
    sock = conn.sock
    if sock is not None:
        sock.setsockopt(
            socket.SOL_SOCKET,
            socket.SO_LINGER,
            struct.pack("ii", 1, 0),
        )
    conn.close()

    receipt = wait_terminal(export_id, timeout=40)
    report(
        "truncate 前 3 行均可解析",
        parsed_ok == 3,
        f"parsed_lines={parsed_ok}",
    )
    report(
        "truncate 回执为 incomplete（未完成）",
        receipt.get("status") == "incomplete",
        f"status={receipt.get('status')} "
        f"transmitted={receipt.get('transmitted_records')} "
        f"reason={receipt.get('error')}",
    )


def scenario_reuse(full_export_id: str) -> None:
    req_bytes = (REPO / "examples" / "requests.csv").read_bytes()
    att_bytes = (REPO / "examples" / "attempts.csv").read_bytes()
    try:
        conn, resp = post_multipart_stream(
            {"export_id": full_export_id},
            {
                "requests": ("requests.csv", req_bytes, "text/csv"),
                "attempts": ("attempts.csv", att_bytes, "text/csv"),
            },
        )
        status = resp.status
        body = resp.read(300)
        conn.close()
    except Exception as exc:  # noqa: BLE001
        report("reuse 同号再提交被 409 拒绝", False, f"client error: {exc}")
        return
    report(
        "reuse 同号再提交被 409 拒绝",
        status == 409,
        f"status={status} body={body[:120]!r}",
    )


def main() -> int:
    print(f"target: {BASE_URL}")
    try:
        with urllib.request.urlopen(f"{BASE_URL}/healthz", timeout=5) as r:
            assert r.status == 200
    except Exception as exc:  # noqa: BLE001
        print(f"连不上服务 {BASE_URL}：{exc}", file=sys.stderr)
        print("请先启动：docker compose up --build  或  "
              "CSVJOIN_RECEIPT_DB=data/receipts.sqlite3 "
              "uvicorn app.main:app --port 8000", file=sys.stderr)
        return 2

    full_id = scenario_full()
    scenario_truncate()
    scenario_reuse(full_id)

    failed = [name for name, ok, _ in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
