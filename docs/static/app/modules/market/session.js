// Nasdaq 23/5 starts Sunday Dec 6, 2026 at 21:00 ET. Anchor to the
// following trading day's 09:30 ET open, after any weekend DST change.
function usSession(rows, now) {
  const hour = 3600000;
  const note = "美股股票交易时段，现货指数可能仍为收盘值。";
  for (const row of rows) {
    const open = Date.parse(row.open), close = Date.parse(row.close);
    const overnight = open - 12.5 * hour;
    const pre = open - 5.5 * hour;
    // Nasdaq closes extended trading at 17:00 ET on 13:00 early closes.
    if (now >= close + 4 * hour) continue;
    if (now < overnight) {
      return {state: "closed", label: "休市", detail: "下次夜盘 " + new Date(overnight).toLocaleString()};
    }
    if (now < pre) return {state: "overnight", label: "夜盘", detail: note};
    if (now < open) return {state: "pre", label: "盘前", detail: note};
    if (now < close) return {state: "open", label: "交易中", detail: "美股常规交易时段，指数报价可能延迟。"};
    return {state: "post", label: "盘后", detail: note};
  }
  return null;
}

export function marketSession(key, payload, now = Date.now()) {
  const unknown = {state: "unknown", label: "状态待确认", detail: "交易日历不可用或已超出有效范围"};
  const calendar = payload?.calendars?.[payload?.mapping?.[key]];
  if (!calendar || !Array.isArray(calendar.sessions) || !Number.isFinite(Date.parse(payload.expires_at)) || Date.parse(payload.expires_at) <= now) return unknown;
  const fields = Object.fromEntries(new Intl.DateTimeFormat("en-CA", {
    timeZone: calendar.timezone, year: "numeric", month: "2-digit", day: "2-digit",
  }).formatToParts(new Date(now)).map(part => [part.type, part.value]));
  const date = `${fields.year}-${fields.month}-${fields.day}`;
  if (date < calendar.valid_from || date > calendar.valid_until) return unknown;
  if (payload.mapping[key] === "XNYS" && now >= Date.parse("2026-12-07T02:00:00Z")) {
    return usSession(calendar.sessions, now) ?? unknown;
  }
  const session = regularSession(calendar, date, now);
  if (calendar.provisional_from && date >= calendar.provisional_from) {
    session.label += "·暂定";
    session.detail = "按国务院假期推算，以交易所公告为准。" + session.detail;
  }
  return session;
}

function regularSession(calendar, date, now) {
  const row = calendar.sessions.find(item => item.date === date);
  const next = calendar.sessions.find(item => Date.parse(item.open) > now);
  const nextText = next ? `；下次开市 ${new Date(next.open).toLocaleString()}` : "";
  if (!row) return {state: "closed", label: "休市", detail: `周末或交易所假日${nextText}`};
  if (now < Date.parse(row.open) || now >= Date.parse(row.close)) {
    return {state: "closed", label: "休市", detail: `常规交易时段外${nextText}`};
  }
  if (row.break_start && now >= Date.parse(row.break_start) && now < Date.parse(row.break_end)) {
    return {state: "break", label: "午间休市", detail: `午休；恢复交易 ${new Date(row.break_end).toLocaleTimeString()}`};
  }
  if (row.auction_start && now >= Date.parse(row.auction_start)) {
    return {state: "auction", label: "收市竞价", detail: "按交易所计划时段，实际竞价可能提前结束"};
  }
  return {state: "open", label: "交易中", detail: "按交易日历的常规时段；报价可能延迟，临时停市需以交易所公告为准"};
}
