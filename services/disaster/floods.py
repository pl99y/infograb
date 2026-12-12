"""Merge GDACS feeds once per long dashboard run."""
from datetime import datetime, timedelta, timezone
import json

from collectors.flood_feeds import KINDS, read_feed, search_hazards, xml_feed
from parsers.disaster_parser import parse_gdacs_events


def _rank(row):
    episode = str(row.get("episodeid") or "")
    modified = str(row.get("datemodified") or "")[:19]
    closed = str(row.get("iscurrent")).lower() in {"false", "0"}
    return (int(episode) if episode.isdigit() else 0, modified, closed)


def fetch_long_events():
    now = datetime.now(timezone.utc)
    xml = xml_feed()
    search = read_feed(lambda: search_hazards(now.date()))
    return combine(xml, search, now.isoformat())


def combine(xml, search, stamp):
    errors = []
    latest = {}
    for name, feed in (("SEARCH", search), ("XML", xml)):
        if not feed.get("ok"):
            errors.append("GDACS " + name + ": " + feed.get("error", "unavailable"))
            continue
        for feature in feed["data"]:
            row = feature.get("properties", feature)
            key = (KINDS[row["eventtype"]], str(row["eventid"]))
            rank = _rank(row)
            if key not in latest or rank > latest[key][0]:
                latest[key] = rank, name, feature
    coverage = dict(complete=bool(search.get("ok")), observed=set(latest))
    events = parse_gdacs_events([v[2] for v in latest.values()], stamp)
    for event in events:
        key = (event["event_type"], str(event["external_id"]))
        event["payload"].update(checked_at=stamp, feed=latest[key][1])
    return stamp, events, coverage, errors


def retain(con, events, coverage, stamp):
    if coverage["complete"]:
        return
    # Absence in a short RSS window cannot close a long-running event.
    for row in con.execute("SELECT * FROM disaster_events WHERE source_primary='GDACS'"):
        old = dict(row)
        if (old["event_type"], str(old["external_id"])) in coverage["observed"]:
            continue
        payload = json.loads(old["payload_json"] or "{}")
        if payload.get("is_current") is not True or old["severity_level"] not in {"red", "orange"}:
            continue
        try:
            age = datetime.fromisoformat(stamp) - datetime.fromisoformat(payload["checked_at"])
        except (KeyError, ValueError, TypeError):
            continue
        if timedelta() <= age <= timedelta(hours=72):
            payload["stale"] = True
            old.update(payload=payload, status="stale")
            events.append(old)
