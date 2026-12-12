import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from collectors.flood_feeds import gdacs_xml, relief_page
from parsers.disaster_parser import _parse_gdacs_flood
from services.disaster.floods import parse_floods, retain
from services.disaster.ongoing import rebuild_disaster_ongoing_from_events
from services.disaster.pipeline import _replace_disaster_events
from services.disaster.queries import get_disaster_ongoing_groups
from storage import initialize_database, get_connection

CODE = "FL-2026-000123-ARG"
ALERT = dict(eventid="42", episodeid="1", eventtype="FL", alertlevel="Red",
             glide=CODE, country="Argentina", fromdate="2020-01-01T00:00:00Z", iscurrent=True)
CASE = dict(title="Argentina floods", start=None, country="Argentina",
            url="https://reliefweb.int/disaster/" + CODE.lower())


class FloodTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime.now(timezone.utc)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.db = str(Path(temp.name) / "test.db")
        initialize_database(self.db)

    def cycle(self, api=None, xml=None, rw=None, age=0):
        raw = {}
        for key, value in (("gdacs_events_api", {"features": api} if api is not None else None),
                           ("gdacs_xml", xml), ("reliefweb", rw)):
            if value is not None:
                raw[key] = {"ok": True, "data": value}
        stamp = (self.now - timedelta(hours=age)).isoformat()
        events, _ = parse_floods(raw, stamp, _parse_gdacs_flood)
        con = get_connection(self.db)
        try:
            retain(con, events, raw["flood_coverage"], stamp)
            _replace_disaster_events(con, events, stamp)
            con.commit()
        finally:
            con.close()
        rebuild_disaster_ongoing_from_events(db_path=self.db)
        return get_disaster_ongoing_groups(db_path=self.db)

    def test_episode_and_glide(self):
        rows = self.cycle([ALERT, dict(ALERT, episodeid="2")], rw={CODE: CASE})
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["source_secondary"], "ReliefWeb")
        self.assertEqual(rows[0]["payload"]["episodeid"], "2")
        rows = self.cycle([dict(ALERT, glide="")], rw={CODE: CASE})
        self.assertEqual(len(rows), 2)

    def test_stale_and_recovery(self):
        self.cycle([ALERT], age=71)
        row = self.cycle(xml=[])[0]
        self.assertEqual(row["status"], "stale")
        self.assertEqual(self.cycle([ALERT])[0]["status"], "active")
        self.assertFalse(self.cycle(xml=[dict(ALERT, iscurrent=False)]))

    def test_no_renewal_or_replay(self):
        self.cycle([ALERT], rw={CODE: CASE}, age=73)
        self.assertFalse(self.cycle())
        self.cycle([ALERT])
        self.assertFalse(self.cycle([], rw={}))

    def test_independent_cases(self):
        self.cycle([ALERT], rw={CODE: CASE})
        row = self.cycle([], rw={CODE: CASE})[0]
        self.assertEqual((row["source_primary"], row["status"]), ("ReliefWeb", "monitoring"))

    def test_rss_and_public_list(self):
        xml = b'<rss xmlns:g="urn:gdacs"><channel><item><g:eventtype>FL</g:eventtype><g:eventid>42</g:eventid><g:alertlevel>Orange</g:alertlevel><g:iscurrent>true</g:iscurrent></item></channel></rss>'
        self.assertEqual(self.cycle(xml=gdacs_xml(xml))[0]["severity_level"], "orange")
        page = f'<article><h3><a href="{CASE["url"]}">Flood</a></h3><dd class="rw-entity-meta__tag-value--status">Ongoing</dd></article>'
        self.assertIn(CODE, relief_page(page.encode(), {})[0])
        self.assertFalse(relief_page(page.replace("Ongoing", "Past Disaster").encode(), {})[0])
        with self.assertRaises(ValueError):
            relief_page(b"", {})
