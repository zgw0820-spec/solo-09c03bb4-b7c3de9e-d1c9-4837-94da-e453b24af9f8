"""pytest 公共夹具。

每个测试用独立的临时回执 SQLite，避免：
1. 跑测试时在仓库目录生成 data/receipts.sqlite3；
2. 用例之间的 export_id 互相污染。
"""

from __future__ import annotations

import pytest

from app import receipts


@pytest.fixture(autouse=True)
def _isolated_receipt_db(tmp_path, monkeypatch):
    db_path = tmp_path / "receipts" / "receipts.sqlite3"
    monkeypatch.setenv("CSVJOIN_RECEIPT_DB", str(db_path))
    receipts.reset_store()
    yield
    receipts.reset_store()
