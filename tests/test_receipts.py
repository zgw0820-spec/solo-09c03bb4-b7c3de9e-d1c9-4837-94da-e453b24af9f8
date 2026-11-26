"""导出号 + 回执功能的测试。

覆盖：
- 完成回执的 SHA-256 / 记录数 / 字节数与实际响应体逐字节一致；
- 导出号的各种传递渠道、回执查询的多个路径别名；
- 同号重复使用 → 409，原回执不变；
- 未知号 → 404；非法号 → 400；
- 不带导出号不产生任何回执；
- 校验 / 媒体类型失败也记 incomplete（号已占用）；
- 流式过程中可查到 in_progress；
- 断连 / 处理异常 → incomplete（直接驱动 ASGI 响应）；
- 重启持久化：completed 保留，in_progress 被启动扫描改成 incomplete。
"""

from __future__ import annotations

import asyncio
import hashlib
import uuid

import httpx
import pytest
from fastapi.testclient import TestClient

from app import main, receipts
from app.join_core import JoinRunState
from app.main import TrackedNDJSONResponse, app
from app.receipts import ReceiptStore

REQ_CSV = (
    "request_id,path\n"
    "r1,/a\n"
    "r2,/b\n"
    "r3,/c\n"
).encode()
ATT_CSV = (
    "request_id,n\n"
    "r2,1\n"
    "r1,9\n"
    "r2,2\n"
).encode()


@pytest.fixture()
def client(_isolated_receipt_db):
    with TestClient(app) as c:
        yield c


def _files():
    return {
        "requests": ("requests.csv", REQ_CSV, "text/csv"),
        "attempts": ("attempts.csv", ATT_CSV, "text/csv"),
    }


# ----------------------------------------------------------------------
# 完成回执 + 核对值
# ----------------------------------------------------------------------
def test_completed_receipt_hash_and_counts_match_body(client):
    eid = "exp-full-0001"
    resp = client.post("/join", files=_files(), data={"export_id": eid})
    assert resp.status_code == 200, resp.text

    receipt_resp = client.get(f"/exports/{eid}/receipt")
    assert receipt_resp.status_code == 200
    rec = receipt_resp.json()

    assert rec["export_id"] == eid
    assert rec["status"] == "completed"
    assert rec["status_label"] == "已完成"
    assert rec["completed"] is True
    assert rec["in_progress"] is False
    assert rec["incomplete"] is False

    # 关键：哈希对象就是本次 HTTP 响应的原始正文字节
    assert rec["sha256"] == hashlib.sha256(resp.content).hexdigest()
    assert rec["ndjson_sha256"] == rec["sha256"]
    assert rec["byte_count"] == len(resp.content)
    assert rec["bytes"] == len(resp.content)
    # 每条 NDJSON 记录恰好一个换行
    assert rec["record_count"] == resp.content.count(b"\n") == 4
    assert rec["records"] == 4
    assert rec["completed_at"]
    assert rec["error"] is None


def test_completed_receipt_zero_records_empty_sha256(client):
    eid = "exp-empty-1"
    resp = client.post(
        "/join",
        files={
            "requests": ("r.csv", b"request_id,path\n", "text/csv"),
            "attempts": ("a.csv", b"request_id,n\n", "text/csv"),
        },
        params={"export_id": eid},
    )
    assert resp.status_code == 200
    assert resp.content == b""
    rec = client.get(f"/exports/{eid}/receipt").json()
    assert rec["status"] == "completed"
    assert rec["record_count"] == 0
    assert rec["byte_count"] == 0
    assert rec["sha256"] == hashlib.sha256(b"").hexdigest()


def test_export_id_in_json_body(client):
    eid = "exp-json-1"
    resp = client.post(
        "/join",
        json={
            "requests": REQ_CSV.decode(),
            "attempts": ATT_CSV.decode(),
            "export_id": eid,
        },
    )
    assert resp.status_code == 200, resp.text
    rec = client.get(f"/exports/{eid}/receipt").json()
    assert rec["status"] == "completed"
    assert rec["sha256"] == hashlib.sha256(resp.content).hexdigest()


def test_export_id_via_header(client):
    eid = "exp-header-1"
    resp = client.post(
        "/join",
        files=_files(),
        headers={"X-Export-Id": eid},
    )
    assert resp.status_code == 200
    assert client.get(f"/exports/{eid}/receipt").json()["status"] == "completed"


def test_numeric_export_id_in_json_is_stringified(client):
    resp = client.post(
        "/join",
        json={
            "requests": REQ_CSV.decode(),
            "attempts": ATT_CSV.decode(),
            "export_id": 20261126001,
        },
    )
    assert resp.status_code == 200, resp.text
    rec = client.get("/exports/20261126001/receipt").json()
    assert rec["status"] == "completed"
    # 数字号也占号，再用同号（字符串形式）-> 409
    again = client.post(
        "/join", files=_files(), params={"export_id": "20261126001"}
    )
    assert again.status_code == 409


@pytest.mark.parametrize(
    "path_tmpl",
    [
        "/exports/{eid}/receipt",
        "/exports/{eid}",
        "/export/{eid}/receipt",
        "/receipts/{eid}",
        "/receipt/{eid}",
        "/join/receipt/{eid}",
        "/join/receipts/{eid}",
        "/join/{eid}/receipt",
        "/api/exports/{eid}/receipt",
        "/v1/receipts/{eid}",
    ],
)
def test_receipt_path_aliases(client, path_tmpl):
    eid = f"exp-alias-{uuid.uuid4().hex[:12]}"
    r = client.post("/join", files=_files(), data={"export_id": eid})
    assert r.status_code == 200
    got = client.get(path_tmpl.format(eid=eid))
    assert got.status_code == 200, path_tmpl
    assert got.json()["status"] == "completed"


def test_receipt_query_endpoint(client):
    eid = "exp-query-1"
    client.post("/join", files=_files(), data={"export_id": eid})
    got = client.get("/receipt", params={"export_id": eid})
    assert got.status_code == 200
    assert got.json()["export_id"] == eid
    assert client.get("/receipt").status_code == 400


# ----------------------------------------------------------------------
# 占号 / 冲突 / 404 / 400
# ----------------------------------------------------------------------
def test_duplicate_export_id_returns_409_and_keeps_receipt(client):
    eid = "exp-dup-1"
    first = client.post("/join", files=_files(), data={"export_id": eid})
    assert first.status_code == 200
    first_hash = hashlib.sha256(first.content).hexdigest()

    second = client.post("/join", files=_files(), data={"export_id": eid})
    assert second.status_code == 409
    body = second.json()
    assert body["export_id"] == eid
    assert body["status"] == "completed"
    assert body["receipt_url"] == f"/exports/{eid}/receipt"
    assert second.headers.get("location") == f"/exports/{eid}/receipt"

    # 原回执不变
    rec = client.get(f"/exports/{eid}/receipt").json()
    assert rec["status"] == "completed"
    assert rec["sha256"] == first_hash


def test_duplicate_via_different_channel_still_409(client):
    eid = "exp-cross-channel"
    assert client.post(
        "/join", files=_files(), params={"export_id": eid}
    ).status_code == 200
    # 第二次改走 JSON body 带同号
    dup = client.post(
        "/join",
        json={
            "requests": REQ_CSV.decode(),
            "attempts": ATT_CSV.decode(),
            "exportId": eid,
        },
    )
    assert dup.status_code == 409


def test_unknown_receipt_returns_404(client):
    resp = client.get("/exports/does-not-exist/receipt")
    assert resp.status_code == 404


@pytest.mark.parametrize("bad_id", ["a/b", "a b", "x" * 129, "bad?id=1"])
def test_invalid_export_id_returns_400(client, bad_id):
    resp = client.post("/join", files=_files(), params={"export_id": bad_id})
    assert resp.status_code == 400
    assert client.get("/exports/whatever/receipt").status_code == 404


def test_no_export_id_creates_no_receipt(client):
    resp = client.post("/join", files=_files())
    assert resp.status_code == 200
    assert len(resp.text.splitlines()) == 4
    assert receipts.get_store().count() == 0


# ----------------------------------------------------------------------
# 处理失败 -> incomplete（含流式之前的 4xx）
# ----------------------------------------------------------------------
def test_validation_failure_with_export_id_marks_incomplete(client):
    eid = "exp-bad-csv-1"
    bad_req = b"id,path\nr1,/a\n"  # 缺 request_id 列
    resp = client.post(
        "/join",
        files={
            "requests": ("r.csv", bad_req, "text/csv"),
            "attempts": ("a.csv", ATT_CSV, "text/csv"),
        },
        params={"export_id": eid},
    )
    assert resp.status_code == 400

    rec = client.get(f"/exports/{eid}/receipt").json()
    assert rec["status"] == "incomplete"
    assert rec["incomplete"] is True
    assert rec["error"]
    # 号已占用，不能重来
    again = client.post("/join", files=_files(), params={"export_id": eid})
    assert again.status_code == 409


def test_unsupported_media_type_with_query_export_id_marks_incomplete(client):
    eid = "exp-415-1"
    resp = client.post(
        "/join",
        content=b"hello",
        headers={"content-type": "text/plain"},
        params={"export_id": eid},
    )
    assert resp.status_code == 415
    rec = client.get(f"/exports/{eid}/receipt").json()
    assert rec["status"] == "incomplete"
    assert "415" in rec["error"]


def test_missing_json_fields_with_export_id_marks_incomplete(client):
    eid = "exp-json-bad-1"
    resp = client.post("/join", json={"export_id": eid, "requests": "x"})
    assert resp.status_code == 400
    assert client.get(f"/exports/{eid}/receipt").json()["status"] == "incomplete"


# ----------------------------------------------------------------------
# 进行中状态可观察
# ----------------------------------------------------------------------
def test_in_progress_receipt_visible_while_streaming(client, monkeypatch):
    entered = asyncio.Event()
    release = asyncio.Event()

    async def gated_join(requests_binary, attempts_binary, job_dir, **kwargs):
        entered.set()
        yield '{"request": {"request_id": "r1"}, "attempt": null}\n'
        await release.wait()
        yield '{"request": {"request_id": "r2"}, "attempt": null}\n'
        state: JoinRunState = kwargs["run_state"]
        state.join_completed = True
        state.record_count = 2

    monkeypatch.setattr(main, "left_join_ndjson", gated_join)
    eid = "exp-gate-1"

    async def scenario():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport, base_url="http://asgi-test"
        ) as ac:
            post_task = asyncio.create_task(
                ac.post(
                    "/join",
                    params={"export_id": eid},
                    json={
                        "requests": "request_id\nr1\nr2\n",
                        "attempts": "request_id\n",
                    },
                )
            )
            await asyncio.wait_for(entered.wait(), timeout=5)

            during = await ac.get(f"/exports/{eid}/receipt")
            assert during.status_code == 200
            assert during.json()["status"] == "in_progress"

            release.set()
            post_resp = await asyncio.wait_for(post_task, timeout=10)
            assert post_resp.status_code == 200

            after = await ac.get(f"/exports/{eid}/receipt")
            rec = after.json()
            assert rec["status"] == "completed"
            assert rec["record_count"] == 2
            assert rec["sha256"] == hashlib.sha256(post_resp.content).hexdigest()

    asyncio.run(scenario())


# ----------------------------------------------------------------------
# ASGI 层：断连 / 处理异常 -> incomplete
# ----------------------------------------------------------------------
_SCOPE = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"}}


def test_asgi_disconnect_marks_incomplete():
    store = receipts.get_store()
    eid = "asgi-disconnect-1"

    async def scenario():
        assert store.claim(eid)
        state = JoinRunState()
        disconnect_now = asyncio.Event()

        async def body():
            i = 0
            while True:
                yield '{"i":%d}\n' % i
                i += 1
                await asyncio.sleep(0)

        async def receive():
            await disconnect_now.wait()
            return {"type": "http.disconnect"}

        sent_bodies = 0

        async def send(message):
            nonlocal sent_bodies
            if message.get("type") == "http.response.body" and message.get("body"):
                sent_bodies += 1
                if sent_bodies >= 5:
                    disconnect_now.set()

        resp = TrackedNDJSONResponse(
            body(), export_id=eid, store=store, run_state=state
        )
        try:
            await asyncio.wait_for(resp(_SCOPE, receive, send), timeout=5)
        except BaseException:  # 取消是否向上抛取决于 anyio 版本
            pass

    asyncio.run(scenario())
    rec = store.get(eid)
    assert rec is not None
    assert rec["status"] == "incomplete"
    assert (rec["transmitted_records"] or 0) >= 1
    assert rec["transmitted_bytes"] and rec["transmitted_bytes"] > 0


def test_asgi_processing_exception_marks_incomplete_and_reraises():
    store = receipts.get_store()
    eid = "asgi-error-1"

    async def scenario():
        assert store.claim(eid)
        state = JoinRunState()

        async def body():
            yield '{"a":1}\n'
            raise RuntimeError("simulated disk failure")

        async def receive():
            await asyncio.sleep(3600)

        async def send(_message):
            pass

        resp = TrackedNDJSONResponse(
            body(), export_id=eid, store=store, run_state=state
        )
        with pytest.raises(RuntimeError, match="simulated disk failure"):
            await resp(_SCOPE, receive, send)

    asyncio.run(scenario())
    rec = store.get(eid)
    assert rec["status"] == "incomplete"
    assert "simulated disk failure" in (rec["error"] or "")
    assert rec["transmitted_records"] == 1


# ----------------------------------------------------------------------
# 重启持久化 / 启动扫描
# ----------------------------------------------------------------------
def test_restart_persistence_and_in_progress_sweep(tmp_path):
    db = tmp_path / "restart" / "receipts.sqlite3"

    first = ReceiptStore(db)
    assert first.claim("done-1")
    first.mark_completed(
        "done-1", sha256="a" * 64, record_count=6, byte_count=1234
    )
    assert first.claim("stale-1")  # 崩溃时留在 in_progress

    # “重启”：新建存储实例（等价新进程打开同一个 SQLite 文件）
    restarted = ReceiptStore(db)
    swept = restarted.sweep_in_progress_on_startup()
    assert swept == 1

    done = restarted.get("done-1")
    assert done["status"] == "completed"
    assert done["sha256"] == "a" * 64
    assert done["record_count"] == 6
    assert done["byte_count"] == 1234

    stale = restarted.get("stale-1")
    assert stale["status"] == "incomplete"
    assert "restart" in (stale["error"] or "")

    # 两种旧号重启后都不能再用
    assert restarted.claim("done-1") is False
    assert restarted.claim("stale-1") is False
