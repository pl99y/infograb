import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from unittest.mock import patch
from collectors.flood_feeds import gdacs_xml, search_hazards
from services.disaster.floods import combine
from services.disaster.pipeline import _replace_disaster_events, refresh_gdacs_once
from services.disaster.queries import get_disaster_ongoing_groups
from storage import initialize_database, get_connection

CODE = "FL-2026-000123-ARG"
ALERT = dict(eventid="42", episodeid="1", eventtype="FL", alertlevel="Red",
             glide=CODE, country="Argentina", fromdate="2020-01-01T00:00:00Z", iscurrent=True)
class FloodTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime.now(timezone.utc)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.db = str(Path(temp.name) / "test.db")
        initialize_database(self.db)

    def cycle(self, api=None, xml=None, age=0):
        stamp = (self.now - timedelta(hours=age)).isoformat()
        def feed(items):
            return {"ok": items is not None, "data": items}
        result = combine(feed(xml), feed(api), stamp)
        with patch("services.disaster.pipeline.fetch_long_events", return_value=result):
            refresh_gdacs_once(db_path=self.db)
        return get_disaster_ongoing_groups(db_path=self.db)

    def test_active_only_and_latest(self):
        active = dict(ALERT, episodeid="2")
        self.assertEqual(len(self.cycle([{"properties": ALERT}], [active])), 1)
        self.assertFalse(self.cycle([ALERT], [dict(active, iscurrent="false")]))
        self.assertFalse(self.cycle([], [dict(active, alertlevel="Green")]))
        self.assertFalse(self.cycle([], [dict(active, iscurrent=None)]))

    def test_separate_types_and_links(self):
        rows = self.cycle([dict(ALERT, eventtype=k) for k in ("FL", "WF", "DR")], [])
        self.assertEqual({r["event_type"] for r in rows}, {"flood", "wildfire", "drought"})
        for r in rows:
            self.assertIn("eventtype=" + r["payload"]["eventtype"], r["official_link"])
        self.assertFalse(self.cycle([], []))

    def test_independent_writes(self):
        stamp = self.now.isoformat()
        con = get_connection(self.db)
        quake = dict(event_type="earthquake", source_primary="USGS", title="Test",
                     occurred_at=stamp, dedupe_key="EQ1", payload={"mag": 6})
        with con:
            _replace_disaster_events(con, [quake], stamp)
        try:
            self.cycle([dict(ALERT, eventtype="DR")], [])
            with con:
                _replace_disaster_events(con, [quake], stamp)
            self.assertEqual(con.execute("SELECT COUNT(*) FROM disaster_events").fetchone()[0], 2)
            self.assertEqual(len(self.cycle([], [])), 1)
        finally:
            con.close()

    def test_outage_expiry(self):
        self.cycle([ALERT], age=71)
        self.assertEqual(self.cycle()[0]["status"], "stale")
        self.assertEqual(self.cycle(xml=[ALERT])[0]["status"], "active")
        self.cycle([ALERT], age=73)
        self.assertFalse(self.cycle())

    def test_closed_not_replayed(self):
        self.cycle([ALERT])
        self.assertFalse(self.cycle(xml=[dict(ALERT, iscurrent=False)]))
        self.assertFalse(self.cycle(xml=[]))

    def test_xml(self):
        xml = b'<rss xmlns:g="urn:gdacs"><channel><item><g:eventtype>FL</g:eventtype><g:eventid>42</g:eventid><g:alertlevel>Orange</g:alertlevel><g:iscurrent>true</g:iscurrent></item></channel></rss>'
        self.assertEqual(self.cycle(xml=gdacs_xml(xml))[0]["severity_level"], "orange")
        with self.assertRaises(ValueError):
            gdacs_xml(b"<rss/>")

    @patch("collectors.flood_feeds.requests.get")
    def test_search_cap(self, fetch):
        fetch.return_value.json.side_effect = [{"features": [ALERT]*100},
            {"features": [{"properties": ALERT}]}, {"features": []}]
        self.assertEqual(len(search_hazards(self.now.date())), 1)
        self.assertEqual(fetch.call_count, 3)
        self.assertIn("eventlist=FL;WF;DR", fetch.call_args.args[0])
        self.assertIn("alertlevel=red;orange", fetch.call_args.args[0])
