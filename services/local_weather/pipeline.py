"""One cached weather line per long-update slot, under the existing shared lock."""
import json
import os
import re
from datetime import datetime, timezone
from time import sleep

import requests

from collectors.local_weather_fetcher import fetch_local_weather
from parsers.local_weather_parser import summarize_weather
from services.history.pipeline import failure_reason
from services.local_weather.prompt import PROMPT_VERSION, SYSTEM_PROMPT
from services.local_weather.wording import choose_line, LEGACY_RULE_LINES, weather_kind
from services.local_weather.alternatives import parse_alternatives, pick_alternative
from storage import get_dashboard_snapshot, save_dashboard_snapshot

MODEL = "gemini-3.5-flash-lite"
CACHE = "local_weather_line_v1"


def validate_line(text, summary):
    if not isinstance(text, str):
        raise ValueError("Missing weather line")
    text = re.sub(r"\s+", " ", text).strip()
    if not 8 <= len(text) <= 72 or not re.search(r"[\u3400-\u9fff]", text):
        raise ValueError("Invalid weather line length")
    forbidden = ["珠海", "台风", "雷电", "雷暴", "积水", "冰雹", "暴雪", "结冰", "半熔", "融化", "口水", "痰", "低云", "云层很低", "云层压得", "空气开始挂水珠", "降雨概率", "降水概率"]
    for tag, words in {"hot": ("酷热", "炎热", "酷暑"), "cold": ("严寒", "冻伤"),
                       "heavy_rain": ("暴雨", "倾盆"), "strong_wind": ("狂风",),
                       "sunny": ("暴晒", "紫外线", "晒伤")}.items():
        if tag not in summary["tags"]: forbidden.extend(words)
    if any(word in text for word in forbidden):
        raise ValueError("Unsupported weather claim")
    repeated = {re.sub(r"\W+", "", line) for line in summary.get("recent_lines", []) if isinstance(line, str)}
    if re.sub(r"\W+", "", text) in repeated or "薛定谔的伞" in text:
        raise ValueError("Repeated weather joke")
    return text


def generate_line(summary, api_key, *, include_alternatives=False):
    for attempt in range(2):
        response = requests.post(
            f"https://generativelanguage.googleapis.com/v1beta/models/{MODEL}:generateContent",
            headers={"x-goog-api-key": api_key},
            json={"systemInstruction": {"parts": [{"text": SYSTEM_PROMPT}]},
                  "contents": [{"parts": [{"text": json.dumps(summary, ensure_ascii=False)}]}],
                  "generationConfig": {"responseMimeType": "application/json", "maxOutputTokens": 4096,
                                       "thinkingConfig": {"thinkingLevel": "MEDIUM"}}}, timeout=(5, 75))
        try:
            response.raise_for_status()
        except requests.HTTPError as exc:
            if attempt or exc.response is None or exc.response.status_code != 503:
                raise
            sleep(2)
        else:
            break
    payload = response.json()
    if payload.get("modelVersion", MODEL) != MODEL:
        raise ValueError("Weather model version mismatch")
    candidate = payload["candidates"][0]
    if candidate.get("finishReason") != "STOP":
        raise ValueError("Incomplete weather response")
    result = json.loads("".join(p.get("text", "") for p in candidate["content"]["parts"] if not p.get("thought")))
    text = validate_line(result.get("text"), summary)
    pack = {"text": text, "alternatives": parse_alternatives(result.get("alternatives"), summary, text, validate_line)}
    return pack if include_alternatives else text


def fallback_line(summary, *, slot=None, avoid=()):
    slot = int(datetime.now(timezone.utc).timestamp()) // 21600 if slot is None else slot
    return choose_line(summary, slot, avoid)


PERIOD_SECONDS = 21600
REVIEW_SECONDS = 1800
PREFETCH_SECONDS = 900
ERRORS = (requests.RequestException, ValueError, TypeError, KeyError, IndexError, AttributeError)


def _stamp(value):
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed.timestamp() if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc).timestamp()
    except (ValueError, TypeError):
        return 0


def _iso(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat()


def _load_state(db_path, now):
    state = get_dashboard_snapshot(CACHE, db_path=db_path) or {}
    current = int(now.timestamp()) // PERIOD_SECONDS
    if state.get("version") != 2:
        legacy = state
        # Legacy attempted_slot is already a six-hour UTC period number.
        slot = legacy.get("attempted_slot", current)
        state = {"version": 2, "periods": {}}
        if legacy.get("text") and _stamp(legacy.get("valid_until")) > now.timestamp():
            state["periods"][str(slot)] = {
                **legacy, "valid_from": _iso(slot * PERIOD_SECONDS),
                "valid_until": _iso(min(_stamp(legacy["valid_until"]), (slot + 1) * PERIOD_SECONDS)),
                "ai_attempted": True, "line_summary": legacy.get("summary", {}),
                "checked_at": legacy.get("generated_at", ""),
            }
    state["periods"] = {key: value for key, value in state.get("periods", {}).items()
                        if key in {str(current), str(current + 1)}}
    for key, entry in sorted(state["periods"].items()):
        if entry.get("status") in {"reviewed", "fallback"} and entry.get("text") in LEGACY_RULE_LINES:
            summary = entry.get("line_summary") or entry.get("summary")
            if summary:
                entry["text"] = fallback_line(summary, slot=int(key), avoid=(state.get("last_rule_text"),))
                state["last_rule_text"] = entry["text"]
    return state


def _active(state, now):
    return next((entry for entry in state.get("periods", {}).values()
                 if entry.get("text") and _stamp(entry.get("valid_from")) <= now.timestamp()
                 < _stamp(entry.get("valid_until"))), None)


def weather_change(baseline, latest):
    """Return a stable change signature and whether deterioration bypasses debounce."""
    if not baseline:
        return "initial", True
    old_tags, tags = set(baseline.get("tags", [])), set(latest.get("tags", []))
    urgent = "heavy_rain" in tags - old_tags or ("strong_wind" in tags - old_tags and latest.get("gust_model_count", 0) >= 3)
    def wet(summary):
        return summary.get("rain_models", 0) / max(summary.get("model_count", 0), 1) >= .5
    old_wet, new_wet = wet(baseline), wet(latest)
    urgent = urgent or (new_wet and not old_wet and latest.get("rain_median_mm", 0) >= 5)
    changes = []
    if tags != old_tags: changes.append("tags:" + ",".join(sorted(tags)))
    if old_wet != new_wet: changes.append("wet:" + str(new_wet))
    rain_delta = latest.get("rain_median_mm", 0) - baseline.get("rain_median_mm", 0)
    if abs(rain_delta) >= 3: changes.append("rain:" + str(rain_delta > 0))
    old_t = dict(zip(baseline.get("hours", []), baseline.get("temperature_medians_c", [])))
    deltas = [t - old_t[h] for h, t in zip(latest.get("hours", []), latest.get("temperature_medians_c", [])) if h in old_t]
    if deltas and max(abs(d) for d in deltas) >= 3:
        changes.append("temperature:" + str(max(deltas, key=abs) > 0))
    a, b = baseline.get("gust_median_ms"), latest.get("gust_median_ms")
    if a is not None and b is not None and abs(b - a) >= 5:
        changes.append("wind:" + str(b > a))
    return "|".join(changes), urgent


def _review_line(entry, summary, now, *, avoid=()):
    signature, urgent = weather_change(entry.get("line_summary"), summary)
    if not signature:
        entry.pop("pending_change", None)
        entry.pop("pending_count", None)
        entry.pop("pending_since", None)
    elif urgent or (signature == entry.get("pending_change") and entry.get("pending_count", 0) >= 1
                    and now.timestamp() - _stamp(entry.get("pending_since")) >= REVIEW_SECONDS):
        backup = pick_alternative(entry, summary, validate_line, avoid)
        entry.update(text=backup or fallback_line(summary, slot=int(now.timestamp()) // PERIOD_SECONDS, avoid=(*avoid, entry.get("text"))),
                     generated_at=now.isoformat(), status="ai_backup" if backup else "reviewed",
                     model=MODEL if backup else None, line_summary=summary)
        entry.pop("pending_change", None)
        entry.pop("pending_count", None)
        entry.pop("pending_since", None)
        print("[ok] Local weather changed; selected cached AI backup" if backup else "[ok] Local weather changed; refreshed rule-based line without AI")
    elif signature != entry.get("pending_change"):
        entry.update(pending_change=signature, pending_count=1, pending_since=now.isoformat())
    entry.update(summary=summary, checked_at=now.isoformat())


def refresh_local_weather_once(*, db_path, now=None, review_only=False):
    now = now or datetime.now(timezone.utc)
    epoch = now.timestamp()
    slot, bucket = int(epoch) // PERIOD_SECONDS, int(epoch) // REVIEW_SECONDS
    state = _load_state(db_path, now)
    periods = state["periods"]
    current = periods.get(str(slot), {})
    prefetch = review_only and (slot + 1) * PERIOD_SECONDS - epoch <= PREFETCH_SECONDS
    next_entry = periods.get(str(slot + 1), {})
    need_ai = (prefetch and not next_entry.get("ai_attempted")) or (not review_only and not current.get("ai_attempted"))
    if not review_only and current.get("ai_attempted"):
        return {"status": current.get("last_attempt_status", "partial")}
    same_bucket = state.get("review_bucket") == bucket
    retry = (state.get("fetch_failed") and state.get("fetch_attempts", 0) < 2
             and epoch - _stamp(state.get("fetch_attempted_at")) >= 600)
    if same_bucket and not retry and (not need_ai or state.get("fetch_failed")):
        return {"status": "success" if _active(state, now) else "failed"}
    state.update(review_bucket=bucket, fetch_attempted_at=now.isoformat(),
                 fetch_attempts=state.get("fetch_attempts", 0) + 1 if same_bucket else 1,
                 fetch_failed=True)
    save_dashboard_snapshot(CACHE, state, db_path=db_path)
    try:
        latitude = float(os.environ["INFOGRAB_WEATHER_LATITUDE"])
        longitude = float(os.environ["INFOGRAB_WEATHER_LONGITUDE"])
        if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
            raise ValueError("Invalid weather point")
        raw, metadata = fetch_local_weather(latitude, longitude)
        summary = summarize_weather(raw, metadata, now)
        future = summarize_weather(raw, metadata, now, window_start=datetime.fromtimestamp((slot + 1) * PERIOD_SECONDS, timezone.utc)) if prefetch else None
    except ERRORS as error:
        for entry in periods.values():
            entry.pop("pending_change", None)
            entry.pop("pending_count", None)
            entry.pop("pending_since", None)
        save_dashboard_snapshot(CACHE, state, db_path=db_path)
        reason = {
            "Incomplete six-hour weather window": "incomplete_window",
            "Too few fresh complete weather models": "insufficient_fresh_models",
            "Invalid weather point": "invalid_point",
        }.get(str(error), failure_reason(error))
        print(f"[warn] Local weather data unavailable ({reason})")
        return {"status": "partial" if _active(state, now) else "failed"}
    state["fetch_failed"] = False
    if current.get("text"):
        old_text = current["text"]
        _review_line(current, summary, now, avoid=(state.get("last_rule_text"),))
        if current["text"] != old_text:
            state["last_ai_text" if current.get("status") == "ai_backup" else "last_rule_text"] = current["text"]
    else:
        current = {**current, "text": fallback_line(summary, slot=slot, avoid=(state.get("last_rule_text"),)), "status": "reviewed", "generated_at": now.isoformat(),
                   "summary": summary, "line_summary": summary, "checked_at": now.isoformat(), "ai_attempted": current.get("ai_attempted", False)}
    if current.get("status") == "reviewed":
        state["last_rule_text"] = current["text"]
    current.update(valid_from=_iso(slot * PERIOD_SECONDS), valid_until=_iso(min((slot + 1) * PERIOD_SECONDS, _stamp(summary["valid_until"]))))
    periods[str(slot)] = current
    target = slot + 1 if prefetch else slot
    if need_ai:
        entry = periods.setdefault(str(target), {})
        target_summary = future if prefetch else summary
        entry.update(ai_attempted=True, last_attempt_status="partial", text=fallback_line(target_summary, slot=target, avoid=(state.get("last_rule_text"), current.get("text"))),
                     status="fallback", model=None, generated_at=now.isoformat(), checked_at=now.isoformat(),
                     summary=target_summary, line_summary=target_summary,
                     valid_from=_iso(target * PERIOD_SECONDS),
                     valid_until=_iso(min((target + 1) * PERIOD_SECONDS, _stamp(target_summary["valid_until"]))))
        entry.update(alternatives=[], used_alternatives=[])
        # Persist the attempt before requesting a model response, including if interrupted.
        save_dashboard_snapshot(CACHE, state, db_path=db_path)
        try:
            key = os.environ.get("GEMINI_API_KEY", "").strip()
            if not key: raise ValueError("Weather API key unavailable")
            recent = list(dict.fromkeys(line for line in [state.get("last_ai_text"), current.get("text"), state.get("last_rule_text")]
                                        if isinstance(line, str) and line))[-3:]
            pack = generate_line({**target_summary, "recent_lines": recent, "current_kind": weather_kind(target_summary)}, key, include_alternatives=True)
            # Keep compatibility with older integrations returning a single line.
            text = pack["text"] if isinstance(pack, dict) else pack
            entry["alternatives"] = pack.get("alternatives", [])[:6] if isinstance(pack, dict) else []
            status = "generated"
        except ERRORS as error:
            print(f"[warn] Local weather editor unavailable ({failure_reason(error)}); using rule-based line")
            text, status = entry["text"], "fallback"
        entry.update(text=text, status=status, model=MODEL if status == "generated" else None,
                     generated_at=now.isoformat(), checked_at=now.isoformat(), summary=target_summary, line_summary=target_summary,
                     prompt_version=PROMPT_VERSION, valid_from=_iso(target * PERIOD_SECONDS),
                     valid_until=_iso(min((target + 1) * PERIOD_SECONDS, _stamp(target_summary["valid_until"]))),
                     last_attempt_status="success" if status == "generated" else "partial")
        state["last_ai_text" if status == "generated" else "last_rule_text"] = text
        print(f"[ok] Local weather line: {target_summary['model_count']} fresh models; {status}")
    save_dashboard_snapshot(CACHE, state, db_path=db_path)
    return {"status": periods[str(target)].get("last_attempt_status", "success") if need_ai else "success"}


def get_local_weather(*, db_path, now=None):
    now = now or datetime.now(timezone.utc)
    state = _load_state(db_path, now)
    def public(entry):
        return {key: entry.get(key, "") for key in ("text", "generated_at", "valid_from", "valid_until", "checked_at")}
    entries = [public(entry) for entry in state["periods"].values() if entry.get("text")
               and _stamp(entry.get("valid_until")) > now.timestamp()]
    if not entries: return {}
    active = _active(state, now)
    return {**(public(active) if active else {}), "periods": sorted(entries, key=lambda entry: entry["valid_from"])}
