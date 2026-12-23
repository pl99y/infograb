"""Scheduled build with exchange-calendars 4.x, independent of the VPS runtime."""
import json
from datetime import timedelta
from datetime import datetime, timezone
from pathlib import Path

import exchange_calendars as xcals
import pandas as pd


def provisional_shanghai(data):
    # https://www.gov.cn/zhengce/content/202611/content_7085101.htm
    # Weekend make-up workdays are not trading days.
    holidays = [(101, 103), (205, 213), (403, 405), (501, 505),
                (609, 609), (915, 915), (1001, 1007)]
    for day in pd.bdate_range("2027-01-01", "2027-12-31"):
        if any(lo <= day.month * 100 + day.day <= hi for lo, hi in holidays):
            continue
        date = day.date().isoformat()
        data["sessions"].append({"date": date, "open": date + "T01:30:00+00:00",
            "break_start": date + "T03:30:00+00:00", "break_end": date + "T05:00:00+00:00",
            "close": date + "T07:00:00+00:00"})
    data.update(valid_until="2027-12-31", provisional_from="2027-01-01")


def build():
    year = 2026  # Preserve historical fixtures when the end of the window rolls.
    now = datetime.now(timezone.utc)
    result = {"built_at": datetime.now(timezone.utc).isoformat(),
              "generator": f"exchange_calendars {xcals.__version__}", "calendars": {}}
    for name in ("XNYS", "XSHG", "XTKS", "XHKG"):
        end_year = now.year + 1
        while end_year >= year:
            try:
                calendar = xcals.get_calendar(name, start=f"{year}-01-01", end=f"{end_year}-12-31")
                break
            except ValueError:
                end_year -= 1
        if end_year < year:
            raise ValueError(f"No current-year calendar: {name}")
        if calendar.first_session.year != year or calendar.last_session.year != end_year:
            raise ValueError(f"Incomplete calendar: {name}")
        sessions = []
        for date, row in calendar.schedule.iterrows():
            session = {"date": date.date().isoformat(), **{
                key: None if pd.isna(row[key]) else row[key].isoformat()
                for key in ("open", "break_start", "break_end", "close")}}
            if name == "XHKG":
                session["auction_start"] = session["close"]
                session["close"] = (row["close"] + timedelta(minutes=10)).isoformat()
            sessions.append(session)
        result["calendars"][name] = {"timezone": str(calendar.tz),
            "valid_from": f"{year}-01-01", "valid_until": f"{end_year}-12-31", "sessions": sessions}
    china = result["calendars"]["XSHG"]
    if china["valid_until"] == "2026-12-31":
        provisional_shanghai(china)
    target = Path(__file__).resolve().parents[1] / "sources" / "market_sessions.json"
    previous = json.loads(target.read_text(encoding="utf-8"))["calendars"]
    for name, data in result["calendars"].items():
        old = previous[name]
        if data["valid_until"] < old["valid_until"] or (
                "provisional_from" in data and "provisional_from" not in old
                and old["valid_until"] >= data["provisional_from"]):
            raise ValueError(f"Calendar coverage regression: {name}")
        if data["valid_until"] < (now + timedelta(days=14)).date().isoformat():
            raise ValueError(f"Calendar expires within two weeks: {name}")
    if previous == result["calendars"]:
        print("Calendar unchanged")
        return
    target.write_text(json.dumps(result, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print({name: (cal["valid_until"], len(cal["sessions"])) for name, cal in result["calendars"].items()})


if __name__ == "__main__":
    build()
