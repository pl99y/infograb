import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from unittest.mock import patch
from collectors.flood_feeds import gdacs_xml, search_floods
from parsers.disaster_parser import _parse_gdacs_flood
from services.disaster.floods import parse_floods, retain, reconcile
from services.disaster.ongoing import rebuild_disaster_ongoing_from_events
from services.disaster.pipeline import _replace_disaster_events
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

    def cycle(self, api=None, xml=None, age=0, cached=False):
        stamp = (self.now - timedelta(hours=age)).isoformat()
        raw = {}
        if api is not None:
            raw["gdacs_search"] = dict(ok=True, data=api, checked_at="earlier" if cached else stamp)
        if xml is not None:
            raw["gdacs_xml"] = dict(ok=True, data=xml)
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

    def test_active_only_and_latest(self):
        active = dict(ALERT, episodeid="2")
        self.assertEqual(len(self.cycle([{"properties": ALERT}], [active])), 1)
        self.assertFalse(self.cycle([ALERT], [dict(active, iscurrent="false")]))
        self.assertFalse(self.cycle([], [dict(active, alertlevel="Green")]))
        self.assertFalse(self.cycle([], [dict(active, iscurrent=None)]))

    def test_xml_gap_until_review(self):
        row = self.cycle([ALERT], [], age=1)[0]
        held = self.cycle([ALERT], [], cached=True)[0]
        self.assertEqual(row["payload"]["checked_at"], held["payload"]["checked_at"])
        self.assertTrue(held["payload"]["pending_review"])
        self.assertFalse(self.cycle([], []))

    def test_outage_expiry(self):
        self.cycle([ALERT], age=71)
        self.assertEqual(self.cycle()[0]["status"], "stale")
        self.assertEqual(self.cycle(xml=[ALERT])[0]["status"], "active")
        self.cycle([ALERT], age=73)
        self.assertFalse(self.cycle())

    def test_closed_not_replayed(self):
        self.cycle([ALERT])
        self.assertFalse(self.cycle(xml=[dict(ALERT, iscurrent=False)]))
        self.assertFalse(self.cycle([ALERT], [], cached=True))

    def test_xml(self):
        xml = b'<rss xmlns:g="urn:gdacs"><channel><item><g:eventtype>FL</g:eventtype><g:eventid>42</g:eventid><g:alertlevel>Orange</g:alertlevel><g:iscurrent>true</g:iscurrent></item></channel></rss>'
        self.assertEqual(self.cycle(xml=gdacs_xml(xml))[0]["severity_level"], "orange")
        with self.assertRaises(ValueError):
            gdacs_xml(b"<rss/>")

    @patch("services.disaster.floods.search_floods", return_value=[])
    def test_four_slots(self, fetch):
        for hour in range(24):
            reconcile({"fetched_at": self.now.replace(hour=hour).isoformat()}, self.db)
        self.assertEqual(fetch.call_count, 4)

    @patch("collectors.flood_feeds.requests.get")
    def test_search_cap(self, fetch):
        fetch.return_value.json.side_effect = [{"features": [ALERT]*100},
            {"features": [{"properties": ALERT}]}, {"features": []}]
        self.assertEqual(len(search_floods(self.now.date())), 1)
        self.assertEqual(fetch.call_count, 3)
        self.assertIn("alertlevel=red;orange", fetch.call_args.args[0])
