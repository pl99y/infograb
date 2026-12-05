from __future__ import annotations

from typing import Any

from storage import get_dashboard_snapshot
from services.hotsearch.pipeline import sanitize_snapshot_errors


def get_hotsearch_latest(*, db_path: str = "app.db") -> dict[str, Any] | None:
    snapshot = get_dashboard_snapshot("news_hotsearch_latest.json", db_path=db_path)
    if snapshot:
        sanitize_snapshot_errors(snapshot)
    return snapshot
