"""测试公共夹具：每个用例使用独立临时 SQLite。"""

from __future__ import annotations

import os
import sys
import tempfile

import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.config import Settings  # noqa: E402
from app.database import Database  # noqa: E402
from app.scheduler import Scheduler  # noqa: E402


@pytest.fixture()
def tmp_db_path():
    with tempfile.TemporaryDirectory() as tmp:
        yield os.path.join(tmp, "test_mig.db")


@pytest.fixture()
def settings(tmp_db_path):
    return Settings(
        cards=2,
        partitions_per_card=3,
        db_path=tmp_db_path,
        event_history=200,
    )


@pytest.fixture()
async def started_scheduler(settings):
    db = Database(settings.db_path)
    s = Scheduler(
        db,
        cards=settings.cards,
        partitions_per_card=settings.partitions_per_card,
        event_history=settings.event_history,
    )
    await s.start()
    try:
        yield s
    finally:
        await s.shutdown()


@pytest.fixture()
async def api_client(tmp_db_path):
    """通过 ASGI 传输层打真实路由的 HTTP 客户端（独立临时 SQLite）。"""
    from httpx import ASGITransport, AsyncClient

    from app.main import build_app

    api_settings = Settings(
        cards=2,
        partitions_per_card=3,
        db_path=tmp_db_path,
        event_history=200,
    )
    app = build_app(api_settings)
    transport = ASGITransport(app=app)
    lifespan_ctx = app.router.lifespan_context(app)
    await lifespan_ctx.__aenter__()
    try:
        async with AsyncClient(transport=transport, base_url="http://test") as ac:
            yield ac
    finally:
        await lifespan_ctx.__aexit__(None, None, None)
