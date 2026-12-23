import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { marketSession } from "../docs/static/app/modules/market/session.js";

const payload = JSON.parse(readFileSync(new URL("../sources/market_sessions.json", import.meta.url)));
payload.mapping = {nasdaq: "XNYS", sp500: "XNYS", dowjones: "XNYS", a_share_sse: "XSHG"};
payload.expires_at = "2028-01-01T00:00:00Z";
for (const [time, expected] of [
  ["2026-12-07T01:59", "closed"], ["2026-12-07T02:00", "overnight"],
  ["2026-12-07T09:00", "pre"], ["2026-12-07T14:30", "open"],
  ["2026-12-07T21:00", "post"], ["2026-12-08T01:00", "closed"],
  ["2026-12-24T18:00", "post"], ["2026-12-24T22:00", "closed"],
  ["2026-12-25T02:00", "closed"], ["2026-12-26T16:00", "closed"],
  ["2026-12-28T02:00", "overnight"], ["2027-01-01T03:00", "closed"],
  ["2027-03-15T01:00", "overnight"], ["2027-03-15T08:00", "pre"],
  ["2027-03-15T13:30", "open"], ["2027-03-15T20:00", "post"],
  ["2027-03-16T00:00", "closed"],
]) {
  for (const key of ["nasdaq", "sp500", "dowjones"]) {
    assert.equal(marketSession(key, payload, Date.parse(time + "Z")).state, expected, time);
  }
}
for (const [date, state] of [["01-01T02", "closed"], ["01-04T02", "open"],
  ["01-04T04", "break"], ["02-14T02", "closed"]]) {
  const result = marketSession("a_share_sse", payload, Date.parse("2027-" + date + ":00Z"));
  assert.equal(result.state, state);
  assert.equal(result.label.includes("暂定"), Boolean(payload.calendars.XSHG.provisional_from));
}
assert.equal(marketSession("nasdaq", payload, Date.parse(payload.expires_at)).state, "unknown");
console.log("US and Shanghai session boundaries passed");
