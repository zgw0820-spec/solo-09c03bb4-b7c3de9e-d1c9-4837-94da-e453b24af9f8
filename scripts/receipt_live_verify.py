#!/usr/bin/env python3
"""导出号 / 回执的真实服务器验证（仅标准库 + curl）。

与 tests/ 里的 ASGI/TestClient 单测互补，本脚本拉起**真实 uvicorn**，
用真实 curl / SIGKILL 验证：

  F. 带 export_id 收齐：回执 completed，SHA-256 / 记录数与下载文件一致
  G. 同号再提交：HTTP 409
  H. 出数阶段中途掐断 curl：回执很快变 incomplete
  I. 索引阶段中途掐断 curl：回执变 incomplete
  J. 服务被 SIGKILL（模拟崩溃）后重启：
       - 已完成回执仍可查，哈希不变
       - 残留 in_progress 被启动扫描改记 incomplete
       - 旧号仍然不能复用（409）
  K. 不带 export_id 的调用照旧返回 6 行 NDJSON

运行（依赖已安装到当前解释器，或像交付环境那样指定 PYTHONPATH）：

  PYTHONPATH=/tmp/pylibs python3 scripts/receipt_live_verify.py

可选环境：
  VERIFY_DIR=/tmp/csvjoin-receipt-verify
  PORT=8022
  TRUNC_ROWS=400000
  INDEX_ROWS=1500000
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
VERIFY_DIR = Path(os.environ.get("VERIFY_DIR", "/tmp/csvjoin-receipt-verify"))
DATA = VERIFY_DIR / "data"
TMPROOT = VERIFY_DIR / "tmp"
DB = VERIFY_DIR / "receipts.sqlite3"
PORT = int(os.environ.get("PORT", "8022"))
BASE = f"http://127.0.0.1:{PORT}"
TRUNC_ROWS = int(os.environ.get("TRUNC_ROWS", "400000"))
INDEX_ROWS = int(os.environ.get("INDEX_ROWS", "1500000"))

results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    results.append((name, ok, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name} {detail}")


def wait_health(timeout: float = 40.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(f"{BASE}/healthz", timeout=2) as r:
                if r.status == 200:
                    return True
        except Exception:  # noqa: BLE001
            time.sleep(0.3)
    return False


def start_server(log_name: str = "server.log") -> subprocess.Popen:
    DATA.mkdir(parents=True, exist_ok=True)
    TMPROOT.mkdir(parents=True, exist_ok=True)
    log = (VERIFY_DIR / log_name).open("wb")
    env = os.environ.copy()
    env["CSVJOIN_RECEIPT_DB"] = str(DB)
    env["CSVJOIN_TMPDIR"] = str(TMPROOT)
    env["CSVJOIN_PROGRESS_EVERY"] = "100000"
    env["PYTHONUNBUFFERED"] = "1"
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(PORT),
            "--no-access-log",
        ],
        cwd=str(REPO),
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    if not wait_health():
        raise RuntimeError("server did not become healthy; see "
                           f"{VERIFY_DIR / log_name}")
    return proc


def stop_server(proc: subprocess.Popen, kill9: bool = False) -> None:
    if proc.poll() is not None:
        return
    if kill9:
        proc.kill()
    else:
        proc.send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()


def receipt(export_id: str) -> dict | None:
    try:
        with urllib.request.urlopen(
            f"{BASE}/exports/{export_id}/receipt", timeout=5
        ) as r:
            return json.loads(r.read().decode("utf-8"))
    except Exception:  # noqa: BLE001
        return None


def wait_status(export_id: str, wanted: set[str], timeout: float = 40.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = receipt(export_id)
        if last and last.get("status") in wanted:
            return last
        time.sleep(0.25)
    return last


def curl_full(export_id: str, out_file: Path) -> int:
    cp = subprocess.run(
        [
            "curl", "-sS", "-N",
            "-F", f"requests=@{REPO / 'examples/requests.csv'}",
            "-F", f"attempts=@{REPO / 'examples/attempts.csv'}",
            "-F", f"export_id={export_id}",
            f"{BASE}/join",
            "-o", str(out_file),
        ],
        capture_output=True,
        text=True,
    )
    return cp.returncode


def duplicate_http_code(export_id: str) -> int:
    return int(
        subprocess.run(
            [
                "curl", "-sS", "-o", "/dev/null", "-w", "%{http_code}",
                "-F", f"requests=@{REPO / 'examples/requests.csv'}",
                "-F", f"attempts=@{REPO / 'examples/attempts.csv'}",
                "-F", f"export_id={export_id}",
                f"{BASE}/join",
            ],
            capture_output=True,
            text=True,
        ).stdout.strip()
    )


def write_hot_fixture(n: int) -> tuple[Path, Path]:
    req = DATA / "hot_requests.csv"
    att = DATA / "hot_attempts.csv"
    req.write_text("request_id,path\nshot,/hot\n", encoding="utf-8")
    with att.open("w", encoding="utf-8") as f:
        f.write("request_id,n,padding\n")
        for i in range(n):
            f.write(f"shot,{i},pad-{i % 997}\n")
    return req, att


def write_mix_fixture(n: int) -> tuple[Path, Path]:
    req = DATA / "mix_requests.csv"
    att = DATA / "mix_attempts.csv"
    req.write_text("request_id,path\nr0,/zero\nr7,/seven\n", encoding="utf-8")
    with att.open("w", encoding="utf-8") as f:
        f.write("request_id,n\n")
        for i in range(n):
            f.write(f"r{i % 5000},{i}\n")
    return req, att


def scenario_full_and_reuse() -> str:
    eid = f"live-full-{int(time.time())}"
    out = VERIFY_DIR / "full.ndjson"
    rc = curl_full(eid, out)
    body = out.read_bytes() if out.exists() else b""
    local_sha = hashlib.sha256(body).hexdigest()
    local_n = body.count(b"\n")

    rec = wait_status(eid, {"completed"})
    check(
        "F 收齐：curl 成功且回执 completed",
        rc == 0 and rec is not None and rec.get("status") == "completed",
        f"rc={rc} status={rec and rec.get('status')}",
    )
    check(
        "F SHA-256 / record_count / byte_count 与文件一致",
        bool(rec)
        and rec.get("sha256") == local_sha
        and rec.get("record_count") == local_n
        and rec.get("byte_count") == len(body)
        and local_n == 6,
        f"local_n={local_n} rec_n={rec and rec.get('record_count')} "
        f"sha_match={bool(rec) and rec.get('sha256') == local_sha}",
    )
    code = duplicate_http_code(eid)
    check("G 同号再提交返回 409", code == 409, f"http={code}")
    return eid


def scenario_output_disconnect() -> None:
    eid = f"live-trunc-{int(time.time())}"
    req, att = write_hot_fixture(TRUNC_ROWS)
    proc = subprocess.Popen(
        [
            "curl", "-sS", "-N",
            "-F", f"requests=@{req}",
            "-F", f"attempts=@{att}",
            "-F", f"export_id={eid}",
            f"{BASE}/join",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
        bufsize=1,
    )
    parsed = 0
    try:
        for _ in range(3):
            line = proc.stdout.readline()  # type: ignore[union-attr]
            if not line:
                break
            json.loads(line)
            parsed += 1
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()

    rec = wait_status(eid, {"incomplete", "completed"})
    check(
        "H 出数中断连：前 3 行可解析，回执 incomplete",
        parsed == 3 and rec is not None and rec.get("status") == "incomplete",
        f"parsed={parsed} status={rec and rec.get('status')} "
        f"transmitted={rec and rec.get('transmitted_records')}",
    )


def scenario_index_disconnect(server_log: Path) -> None:
    eid = f"live-index-{int(time.time())}"
    req, att = write_mix_fixture(INDEX_ROWS)
    size_before = server_log.stat().st_size if server_log.exists() else 0
    curl = subprocess.Popen(
        [
            "curl", "-sS",
            "-F", f"requests=@{req}",
            "-F", f"attempts=@{att}",
            "-F", f"export_id={eid}",
            f"{BASE}/join", "-o", "/dev/null",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    reached = False
    deadline = time.time() + 60
    while time.time() < deadline:
        if server_log.exists():
            tail = server_log.read_text(errors="replace")[size_before:]
            if "indexed 100000 attempt rows" in tail:
                reached = True
                break
        time.sleep(0.4)
    curl.terminate()
    try:
        curl.wait(timeout=5)
    except subprocess.TimeoutExpired:
        curl.kill()

    rec = wait_status(eid, {"incomplete", "completed"}, timeout=30)
    check(
        "I 索引阶段到达 100k 进度",
        reached,
    )
    check(
        "I 索引阶段断连：回执 incomplete",
        rec is not None and rec.get("status") == "incomplete",
        f"status={rec and rec.get('status')} error={rec and rec.get('error')}",
    )


def scenario_restart_persistence(full_eid: str) -> None:
    stale_eid = f"live-stale-{int(time.time())}"
    req, att = write_mix_fixture(INDEX_ROWS * 2)

    curl = subprocess.Popen(
        [
            "curl", "-sS", "-N",
            "-F", f"requests=@{req}",
            "-F", f"attempts=@{att}",
            "-F", f"export_id={stale_eid}",
            f"{BASE}/join", "-o", "/dev/null",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    # 等到回执出现且 in_progress
    seen_in_progress = False
    deadline = time.time() + 15
    while time.time() < deadline:
        rec = receipt(stale_eid)
        if rec and rec.get("status") == "in_progress":
            seen_in_progress = True
            break
        time.sleep(0.2)
    check("J 崩溃前观察到 stale 回执 in_progress", seen_in_progress)
    return stale_eid, curl


def assert_dead_row_and_restart(stale_eid: str, curl: subprocess.Popen,
                                server: subprocess.Popen, full_eid: str,
                                full_sha: str) -> None:
    # SIGKILL uvicorn：不会执行 lifespan / 优雅收尾
    stop_server(server, kill9=True)
    curl.terminate()
    try:
        curl.wait(timeout=5)
    except subprocess.TimeoutExpired:
        curl.kill()

    # 服务器已死时直接读 sqlite：stale 必须仍是 in_progress（证明扫描发生在重启时）
    row_status = None
    try:
        conn = sqlite3.connect(str(DB))
        row_status = conn.execute(
            "SELECT status FROM export_receipts WHERE export_id=?",
            (stale_eid,),
        ).fetchone()[0]
        conn.close()
    except Exception as exc:  # noqa: BLE001
        check("J 崩溃后直接读库", False, str(exc))
    check("J SIGKILL 后库里 stale 仍为 in_progress", row_status == "in_progress",
          f"status={row_status}")

    server2 = start_server("server2.log")
    try:
        old = receipt(full_eid)
        check(
            "J 重启后已完成回执仍可查且哈希不变",
            bool(old) and old.get("status") == "completed"
            and old.get("sha256") == full_sha,
            f"status={old and old.get('status')}",
        )
        stale = wait_status(stale_eid, {"incomplete", "completed"}, timeout=10)
        check(
            "J 重启后原 in_progress 被改记 incomplete",
            bool(stale) and stale.get("status") == "incomplete"
            and "restart" in (stale.get("error") or ""),
            f"status={stale and stale.get('status')}",
        )
        code = duplicate_http_code(full_eid)
        check("J 重启后旧导出号仍不可复用 (409)", code == 409, f"http={code}")

        # K. 不带导出号照旧工作
        plain = subprocess.run(
            [
                "curl", "-sS",
                "-F", f"requests=@{REPO / 'examples/requests.csv'}",
                "-F", f"attempts=@{REPO / 'examples/attempts.csv'}",
                f"{BASE}/join",
            ],
            capture_output=True,
            text=True,
        )
        n = len([ln for ln in plain.stdout.splitlines() if ln])
        check("K 不带 export_id 调用不变（6 行）", n == 6, f"lines={n}")
    finally:
        stop_server(server2)


def main() -> int:
    if VERIFY_DIR.exists():
        shutil.rmtree(VERIFY_DIR, ignore_errors=True)
    VERIFY_DIR.mkdir(parents=True)

    server = start_server()
    server_log = VERIFY_DIR / "server.log"
    try:
        full_eid = scenario_full_and_reuse()
        full_rec = receipt(full_eid) or {}
        full_sha = full_rec.get("sha256", "")
        scenario_output_disconnect()
        scenario_index_disconnect(server_log)
        stale_eid, curl = scenario_restart_persistence(full_eid)
        # 上面函数内只安排了崩溃前的部分；在这里杀进程并重启核对
        assert_dead_row_and_restart(stale_eid, curl, server, full_eid, full_sha)
        server = None  # type: ignore[assignment]
    finally:
        if server is not None:
            stop_server(server)
        shutil.rmtree(VERIFY_DIR, ignore_errors=True)

    failed = [name for name, ok, _ in results if not ok]
    print("\n================ SUMMARY ================")
    for name, ok, _ in results:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
    print(f"\n{len(results) - len(failed)}/{len(results)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
