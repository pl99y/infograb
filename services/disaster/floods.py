"""Use live RSS observations between six-hour GDACS reconciliations."""
from datetime import datetime, timedelta, timezone
import json

from collectors.flood_feeds import read_feed, search_floods
from storage import get_dashboard_snapshot, save_dashboard_snapshot

KEY = "gdacs_search_v1"


def reconcile(raw, db_path):
    now = datetime.fromisoformat(raw["fetched_at"]).astimezone(timezone.utc)
    slot = int(now.timestamp()) // 21600
    memo = get_dashboard_snapshot(KEY, db_path=db_path) or {}
    if memo.get("slot") != slot:
        response = read_feed(lambda: search_floods(now.date()))
        memo = dict(slot=slot, checked_at=raw["fetched_at"], **response)
        save_dashboard_snapshot(KEY, memo, db_path=db_path)
        print("[ok] GDACS SEARCH completed" if response["ok"] else
              "[warn] GDACS SEARCH failed: " + response["error"])
    raw["gdacs_search"] = memo


def _rank(row):
    episode = str(row.get("episodeid") or "")
    modified = str(row.get("datemodified") or "")[:19]
    closed = str(row.get("iscurrent")).lower() in {"false", "0"}
    return (int(episode) if episode.isdigit() else 0, modified, closed)


def parse_floods(raw, stamp, parse_gdacs):
    xml = raw.get("gdacs_xml") or {}
    search = raw.get("gdacs_search") or {}
    fresh_search = search.get("ok") and search.get("checked_at") == stamp
    errors = []
    latest = {}
    for name, feed in (("SEARCH", search), ("XML", xml)):
        if not feed.get("ok"):
            errors.append("GDACS " + name + ": " + feed.get("error", "unavailable"))
            continue
        for feature in feed["data"]:
            row = feature.get("properties", feature)
            key = str(row["eventid"])
            rank = _rank(row)
            if key not in latest or rank >= latest[key][0]:
                latest[key] = rank, name, feature
    # Cached SEARCH can veto a superseded XML episode, but cannot renew or
    # resurrect an alert that disappeared or closed after the last search.
    observations = {k: v for k, v in latest.items() if v[1] == "XML" or fresh_search}
    raw["flood_coverage"] = dict(complete=bool(fresh_search), observed=set(observations),
                                 degraded=bool(errors))
    block = {"ok": True, "data": [v[2] for v in observations.values()]}
    events = parse_gdacs({"gdacs_events_api": block}, stamp)
    for event in events:
        event["payload"].update(checked_at=stamp, feed=latest[str(event["external_id"])][1])
    return events, errors


def retain(con, events, coverage, stamp):
    if not coverage or coverage["complete"]:
        return
    for row in con.execute("SELECT * FROM disaster_events WHERE event_type='flood' AND source_primary='GDACS'"):
        old = dict(row)
        if str(old["external_id"]) in coverage["observed"]:
            continue
        payload = json.loads(old["payload_json"] or "{}")
        if payload.get("is_current") is not True or old["severity_level"] not in {"red", "orange"}:
            continue
        try:
            age = datetime.fromisoformat(stamp) - datetime.fromisoformat(payload["checked_at"])
        except (KeyError, ValueError, TypeError):
            continue
        if timedelta() <= age <= timedelta(hours=72):
            stale = coverage["degraded"] or age >= timedelta(hours=6) or payload.get("stale", False)
            payload.update(stale=stale, pending_review=True)
            old.update(payload=payload, status="stale" if stale else "active")
            events.append(old)
