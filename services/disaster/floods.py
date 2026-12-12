"""Reconcile official flood alerts and independent humanitarian case records."""
from datetime import datetime, timedelta
import json

from collectors.flood_feeds import GLIDE


def _latest(rows):
    latest = {}
    for feature in rows:
        if not isinstance(feature, dict):
            continue
        row = feature.get("properties") or feature
        if not isinstance(row, dict):
            continue
        key = str(row.get("eventid") or "")
        if not key or str(row.get("eventtype")).upper() != "FL":
            continue
        episode = str(row.get("episodeid") or "")
        rank = (int(episode) if episode.isdigit() else 0, str(row.get("datemodified") or ""))
        if key not in latest or rank > latest[key][0]:
            latest[key] = rank, feature
    return {key: data for key, (_, data) in latest.items()}


def parse_floods(raw, stamp, parse_gdacs):
    api = raw.get("gdacs_events_api") or {}
    xml = raw.get("gdacs_xml") or {}
    rw = raw.get("reliefweb") or {}
    errors = []
    features = (api.get("data") or {}).get("features") if isinstance(api.get("data"), dict) else None
    complete = api.get("ok") and isinstance(features, list)
    if complete and any(not isinstance(f, dict) or not isinstance(f.get("properties", f), dict)
                        or not f.get("properties", f).get("eventtype") for f in features):
        complete = False
    if complete:
        source = "API"
        latest = _latest(features)
    else:
        source = "XML"
        latest = _latest(xml.get("data") or [])
        errors.append("gdacs_events_api: " + (api.get("error") or "invalid response")
                      + (" (7-day XML)" if xml.get("ok") else " (XML unavailable)"))
    if not rw.get("ok"):
        errors.append("ReliefWeb: " + rw.get("error", "unavailable"))
    # The seven-day RSS window cannot establish closure for an older event.
    raw["flood_coverage"] = {"GDACS": bool(complete), "ReliefWeb": bool(rw.get("ok")),
                             "observed": set(latest)}
    block = {"ok": True, "data": list(latest.values())}
    events = parse_gdacs({"gdacs_events_api": block}, stamp)
    for event in events:
        event["payload"].update(checked_at=stamp, feed=source)
    for code, case in (rw.get("data") or {}).items():
        events.append(dict(event_type="flood", event_family="ongoing", source_primary="ReliefWeb",
                           external_id=code, dedupe_key="RW|" + code, status="monitoring",
                           title=case["title"], location_text=case["country"], summary=case["country"],
                           occurred_at=case["start"], updated_at=stamp, map_url=case["url"],
                           severity_level="info", severity_color="info",
                           payload=dict(glide=code, checked_at=stamp, feed="ReliefWeb")))
    return events, errors


def retain(con, events, coverage, stamp):
    if not coverage:
        return
    present = {e["dedupe_key"] for e in events}
    for row in con.execute("SELECT * FROM disaster_events WHERE event_type='flood'"):
        old = dict(row)
        source = old["source_primary"]
        if coverage.get(source, True) or old["dedupe_key"] in present:
            continue
        if source == "GDACS" and str(old["external_id"]) in coverage["observed"]:
            continue
        payload = json.loads(old["payload_json"] or "{}")
        checked = payload.get("checked_at") or old["fetched_at"]
        if not checked:
            continue
        try:
            age = datetime.fromisoformat(stamp) - datetime.fromisoformat(checked)
        except (ValueError, TypeError):
            continue
        if timedelta() <= age <= timedelta(hours=72):
            payload.update(checked_at=checked, stale=True)
            old.update(payload=payload, status="stale")
            events.append(old)


def merge_cases(items):
    # Keep separate evidence in storage so a failure cannot renew the other source.
    alerts = {}
    for item in items:
        if item.get("event_type") == "flood" and item["source_primary"] == "GDACS":
            code = item["payload"].get("glide") or ""
            if GLIDE.fullmatch(code):
                alerts.setdefault(code, []).append(item)
    result = []
    for item in items:
        if item.get("event_type") == "flood" and item["source_primary"] == "ReliefWeb":
            matches = alerts.get(item["payload"].get("glide"), [])
            if len(matches) == 1:
                alert = matches[0]
                alert["source_secondary"] = "ReliefWeb"
                alert["payload"]["reliefweb"] = dict(url=item["map_url"], status=item["status"],
                                                       checked_at=item["payload"]["checked_at"])
                continue
        result.append(item)
    return result
