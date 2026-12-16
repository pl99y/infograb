"""Long-cycle GDACS feeds for floods, wildfires and droughts."""
from datetime import timedelta, timezone
from email.utils import parsedate_to_datetime
import xml.etree.ElementTree as ET

import requests

KINDS = {"FL": "flood", "WF": "wildfire", "DR": "drought"}
XML = "https://www.gdacs.org/contentdata/xml/rss_7d.xml"
SEARCH = "https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH"


def _get(url):
    response = requests.get(url, timeout=(4, 12))
    response.raise_for_status()
    return response.content


def _items(content):
    if b"<!ENTITY" in content.upper():
        raise ValueError("Unexpected XML entity")
    channel = ET.fromstring(content).find("channel")
    if channel is None:
        raise ValueError("Missing RSS channel")
    return channel.findall("item")


def _date(value):
    try:
        return parsedate_to_datetime(value).astimezone(timezone.utc).isoformat()
    except (TypeError, ValueError, OverflowError, AttributeError):
        return None


def gdacs_xml(content):
    items = _items(content)
    rows = []
    if not any(i.find("{*}eventtype") is not None for i in items):
        raise ValueError("Missing GDACS metadata")
    for item in items:
        fields = {n.tag.split("}")[-1]: (n.text or "").strip() for n in item}
        if fields.get("eventtype") not in KINDS or not fields.get("eventid"):
            continue
        row = {k: fields.get(k) for k in ("eventid", "eventtype", "episodeid", "iscurrent",
                                          "country", "glide", "alertlevel", "title", "severity")}
        for key in ("fromdate", "todate", "datemodified"):
            row[key] = _date(fields.get(key))
        point = fields.get("point", "").split()
        if len(point) == 2:
            row["lat"], row["lon"] = point
        rows.append(row)
    return rows


def read_feed(fn):
    try:
        return {"ok": True, "data": fn()}
    except (requests.RequestException, ValueError, ET.ParseError) as exc:
        return {"ok": False, "error": type(exc).__name__}


def xml_feed():
    return read_feed(lambda: gdacs_xml(_get(XML)))

def search_hazards(today):
    """Split saturated date windows so a capped response never implies closure."""
    retry_available = True

    def window(start, end, depth=0):
        nonlocal retry_available
        url = (f"{SEARCH}?eventlist=FL;WF;DR&fromdate={start}&todate={end}"
               "&alertlevel=red;orange")
        try:
            response = requests.get(url, timeout=(4, 25))
        except requests.exceptions.ReadTimeout:
            if not retry_available:
                raise
            retry_available = False
            response = requests.get(url, timeout=(4, 25))
        response.raise_for_status()
        data = response.json()
        rows = data.get("features") if isinstance(data, dict) else None
        if not isinstance(rows, list):
            raise ValueError("Invalid GDACS collection")
        if len(rows) >= 100:
            if start >= end or depth >= 2:
                raise ValueError("Truncated GDACS search")
            mid = start + (end - start) // 2
            return window(start, mid, depth + 1) + window(mid + timedelta(days=1), end, depth + 1)
        result = []
        for feature in rows:
            row = feature.get("properties") if isinstance(feature, dict) else None
            if not isinstance(row, dict) or row.get("eventtype") not in KINDS or not row.get("eventid"):
                raise ValueError("Invalid GDACS event")
            result.append(feature)
        return result

    return window(today - timedelta(days=180), today)
