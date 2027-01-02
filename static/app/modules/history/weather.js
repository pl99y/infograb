export function selectWeather(payload, now = Date.now()) {
  const entries = Array.isArray(payload?.periods) ? payload.periods : [payload];
  return entries.filter(entry => entry?.text && (!entry.valid_from || Date.parse(entry.valid_from) <= now)
    && Date.parse(entry.valid_until) > now).sort((a, b) => Date.parse(b.valid_from || b.generated_at) - Date.parse(a.valid_from || a.generated_at))[0] || null;
}
