from datetime import datetime, timezone

import requests


def fetch_tibo():
    response = requests.get(
        "https://codex-reset.com/api/forecast",
        headers={"User-Agent": "InfoGrab/1.0 (+https://github.com/pl99y/infograb)"},
        timeout=(3, 6),
    )
    response.raise_for_status()
    data = response.json()
    reset, updated = [
        datetime.fromisoformat(data[key].replace("Z", "+00:00"))
        for key in ("last_reset_at", "updated_at")
    ]
    if not reset <= updated <= datetime.now(timezone.utc):
        raise ValueError("Invalid reset chronology")
    result = {"last_reset_at": reset.isoformat(), "updated_at": updated.isoformat(),
              "source": "https://codex-reset.com/"}
    for key in ("rounded_24h", "rounded_48h"):
        value = (data.get("probabilities") or {}).get(key)
        if type(value) in (int, float) and 0 <= value <= 100:
            result[key] = value
    return result
