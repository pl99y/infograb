"""Validate and select a bounded set of conditional AI jokes; no network calls."""
import re
from services.local_weather.wording import RULE_LINES, weather_kind

MAX_ALTERNATIVES = 6
CUES = {
    "rain": re.compile(r"雨|降水|淋湿"),
    "hot": re.compile(r"炎热|酷热|高温|热浪|加热|天气偏热|空气偏热|气温偏热"),
    "cold": re.compile(r"严寒|寒冷|冻|天气偏冷|空气偏冷|天气偏凉|低温|保暖"),
    "cooling": re.compile(r"降温|气温.*往下|气温.*下楼|会更凉|变凉"),
    "wind": re.compile(r"风|刮"),
    "humid": re.compile(r"潮湿|湿度|偏潮|空气.*潮"),
    "sunny": re.compile(r"阳光|日照|太阳|暴晒|紫外线|晒|树荫|遮阳"),
}
PERMITTED = {
    "rain": {"rain", "rain_disagreement", "heavy_rain"},
    "hot": {"hot"}, "cold": {"cold"}, "cooling": {"cooling"},
    "wind": {"strong_wind"}, "humid": {"humid"}, "sunny": {"sunny"},
}


def _checked(text, when, validate, avoid=()):
    if when not in RULE_LINES or not isinstance(text, str):
        raise ValueError("Unknown alternative condition")
    # Backups describe only a named hypothetical condition, not measurements
    # or an invented future forecast. Fictional indices can use Chinese words.
    if re.search(r"[0-9]|℃|摄氏|百分之|毫米|米每秒|[零一二两三四五六七八九十百]+(?:点[零一二三四五六七八九]+)?度", text):
        raise ValueError("Alternative includes an unsupported measurement")
    for feature, pattern in CUES.items():
        if pattern.search(text) and when not in PERMITTED[feature]:
            raise ValueError("Alternative contradicts its condition")
    context = {"tags": [when], "rain_models": int(when in PERMITTED["rain"]), "recent_lines": list(avoid)}
    return validate(text, context)


def parse_alternatives(values, summary, main_text, validate):
    if not isinstance(values, list): return []
    result, counts = [], {}
    avoid = [main_text, *summary.get("recent_lines", [])]
    for row in values[:30]:
        if not isinstance(row, dict): continue
        when = row.get("when")
        if not isinstance(when, str) or counts.get(when, 0) >= 2: continue
        try:
            text = _checked(row.get("text"), when, validate, avoid)
        except (ValueError, TypeError):
            continue
        result.append({"when": when, "text": text})
        avoid.append(text); counts[when] = counts.get(when, 0) + 1
        if len(result) == MAX_ALTERNATIVES: break
    return result


def pick_alternative(entry, summary, validate, avoid=()):
    kind = weather_kind(summary)
    used = [i for i in entry.get("used_alternatives", []) if isinstance(i, int) and 0 <= i < MAX_ALTERNATIVES][:MAX_ALTERNATIVES]
    for index, row in enumerate(entry.get("alternatives", [])[:MAX_ALTERNATIVES]):
        if index in used or not isinstance(row, dict) or row.get("when") != kind: continue
        try:
            text = _checked(row.get("text"), kind, validate, (*avoid, entry.get("text")))
            text = validate(text, {**summary, "recent_lines": [*avoid, entry.get("text")]})
        except (ValueError, TypeError):
            continue
        entry["used_alternatives"] = [*used, index][:MAX_ALTERNATIVES]
        return text
    return None
