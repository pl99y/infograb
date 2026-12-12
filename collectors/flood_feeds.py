"""Public disaster feeds. Track humanitarian cases separately from hazard alerts."""
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import re
import xml.etree.ElementTree as ET
from urllib.parse import urljoin

from bs4 import BeautifulSoup
import requests

XML = "https://www.gdacs.org/contentdata/xml/rss_7d.xml"
RW = "https://reliefweb.int/disasters"
FILTER = "?view=ongoing&advanced-search=%28TY4611.TY4624%29"
GLIDE = re.compile(r"(?:FL|FF)-\d{4}-\d{6}-[A-Z]{3}")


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
        if fields.get("eventtype") != "FL" or not fields.get("eventid"):
            continue
        row = {k: fields.get(k) for k in ("eventid", "eventtype", "episodeid", "iscurrent",
                                          "country", "glide", "alertlevel", "title")}
        for key in ("fromdate", "todate", "datemodified"):
            row[key] = _date(fields.get(key))
        point = fields.get("point", "").split()
        if len(point) == 2:
            row["lat"], row["lon"] = point
        rows.append(row)
    return rows


def relief_page(content, dates):
    page = BeautifulSoup(content, "lxml", from_encoding="utf-8")
    articles = page.select("article")
    if not articles:
        raise ValueError("Missing ReliefWeb disaster list")
    cases = {}
    for article in articles:
        link = article.select_one("h3 a[href]")
        status = article.select_one("dd.rw-entity-meta__tag-value--status")
        if not link or not status:
            raise ValueError("Unknown ReliefWeb article structure")
        url = urljoin(RW, link["href"])
        code = url.rstrip("/").split("/")[-1].upper()
        if not GLIDE.fullmatch(code) or url != "https://reliefweb.int/disaster/" + code.lower():
            continue
        if status.get_text(strip=True) != "Ongoing":
            continue
        title = link.get_text(" ", strip=True)
        cases[code] = dict(title=title, url=url, start=dates.get(url), country=title.split(":")[0])
    return cases, bool(page.select_one('a[rel="next"]'))


def reliefweb():
    # Status comes from the list. RSS supplies dates only, never evidence of activity.
    dates = {}
    try:
        items = _items(_get(RW + "/rss.xml" + FILTER))
        dates = {i.findtext("link"): _date(i.findtext("pubDate")) for i in items}
    except (requests.RequestException, ValueError, ET.ParseError):
        pass
    cases = {}
    for page in range(4):
        url = RW + FILTER + (f"&page={page}" if page else "")
        rows, more = relief_page(_get(url), dates)
        if page and rows and rows.keys() <= cases.keys():
            raise ValueError("Duplicate ReliefWeb page")
        cases.update(rows)
        if not more:
            return cases
    raise ValueError("Incomplete ReliefWeb pagination")


def read_feed(fn):
    try:
        return {"ok": True, "data": fn()}
    except (requests.RequestException, ValueError, ET.ParseError) as exc:
        return {"ok": False, "error": type(exc).__name__}


def xml_feed():
    return read_feed(lambda: gdacs_xml(_get(XML)))
