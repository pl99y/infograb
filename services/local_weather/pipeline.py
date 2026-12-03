"""One cached weather line per long-update slot, under the existing shared lock."""
import json
import os
import re
from datetime import datetime, timezone

import requests

from collectors.local_weather_fetcher import fetch_local_weather
from parsers.local_weather_parser import summarize_weather
from services.history.pipeline import failure_reason
from services.local_weather.prompt import PROMPT_VERSION, SYSTEM_PROMPT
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
    return text


def generate_line(summary, api_key):
    response = requests.post(
        f"https://generativelanguage.googleapis.com/v1beta/models/{MODEL}:generateContent",
        headers={"x-goog-api-key": api_key},
        json={"systemInstruction": {"parts": [{"text": SYSTEM_PROMPT}]},
              "contents": [{"parts": [{"text": json.dumps(summary, ensure_ascii=False)}]}],
              "generationConfig": {"responseMimeType": "application/json", "maxOutputTokens": 4096,
                                   "thinkingConfig": {"thinkingLevel": "MEDIUM"}}}, timeout=(5, 75))
    response.raise_for_status()
    payload = response.json()
    if payload.get("modelVersion", MODEL) != MODEL:
        raise ValueError("Weather model version mismatch")
    candidate = payload["candidates"][0]
    if candidate.get("finishReason") != "STOP":
        raise ValueError("Incomplete weather response")
    result = json.loads("".join(p.get("text", "") for p in candidate["content"]["parts"] if not p.get("thought")))
    return validate_line(result.get("text"), summary)


def fallback_line(summary):
    tags = summary["tags"]
    if "strong_wind" in tags: return "风有点忙，发型今天建议采用随缘管理。"
    if "heavy_rain" in tags: return "天空正在集中办理泼水业务，出门这事可以再议。"
    if "hot" in tags: return "室外正在认真加热，出门可以先跟空调道个别。"
    if "cold" in tags: return "空气开始认真降温，被窝的挽留暂时有理有据。"
    if "rain_disagreement" in tags: return "几家说下，几家说不下。伞已申请成为薛定谔的伞。"
    if summary["rain_models"]: return "天空正在安排降水，带伞这事暂时不需要哲学讨论。"
    if "humid" in tags: return "空气湿度正在冲业绩，晾衣服需要一点耐心。"
    return "天气暂时挑不出毛病，可以趁它还没反悔出去走走。"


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


def _review_line(entry, summary, now):
    signature, urgent = weather_change(entry.get("line_summary"), summary)
    if not signature:
        entry.pop("pending_change", None)
        entry.pop("pending_count", None)
        entry.pop("pending_since", None)
    elif urgent or (signature == entry.get("pending_change") and entry.get("pending_count", 0) >= 1
                    and now.timestamp() - _stamp(entry.get("pending_since")) >= REVIEW_SECONDS):
        entry.update(text=fallback_line(summary), generated_at=now.isoformat(), status="reviewed",
                     model=None, line_summary=summary)
        entry.pop("pending_change", None)
        entry.pop("pending_count", None)
        entry.pop("pending_since", None)
        print("[ok] Local weather changed; refreshed rule-based line without AI")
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
        print(f"[warn] Local weather data unavailable ({failure_reason(error)})")
        return {"status": "partial" if _active(state, now) else "failed"}
    state["fetch_failed"] = False
    if current.get("text"):
        _review_line(current, summary, now)
    else:
        current = {**current, "text": fallback_line(summary), "status": "reviewed", "generated_at": now.isoformat(),
                   "summary": summary, "line_summary": summary, "checked_at": now.isoformat(), "ai_attempted": current.get("ai_attempted", False)}
    current.update(valid_from=_iso(slot * PERIOD_SECONDS), valid_until=_iso(min((slot + 1) * PERIOD_SECONDS, _stamp(summary["valid_until"]))))
    periods[str(slot)] = current
    target = slot + 1 if prefetch else slot
    if need_ai:
        entry = periods.setdefault(str(target), {})
        target_summary = future if prefetch else summary
        entry.update(ai_attempted=True, last_attempt_status="partial", text=fallback_line(target_summary),
                     status="fallback", model=None, generated_at=now.isoformat(), checked_at=now.isoformat(),
                     summary=target_summary, line_summary=target_summary,
                     valid_from=_iso(target * PERIOD_SECONDS),
                     valid_until=_iso(min((target + 1) * PERIOD_SECONDS, _stamp(target_summary["valid_until"]))))
        # Persist the attempt before the single model call, including if interrupted.
        save_dashboard_snapshot(CACHE, state, db_path=db_path)
        try:
            key = os.environ.get("GEMINI_API_KEY", "").strip()
            if not key: raise ValueError("Weather API key unavailable")
            text, status = generate_line(target_summary, key), "generated"
        except ERRORS as error:
            print(f"[warn] Local weather editor unavailable ({failure_reason(error)}); using rule-based line")
            text, status = fallback_line(target_summary), "fallback"
        entry.update(text=text, status=status, model=MODEL if status == "generated" else None,
                     generated_at=now.isoformat(), checked_at=now.isoformat(), summary=target_summary, line_summary=target_summary,
                     prompt_version=PROMPT_VERSION, valid_from=_iso(target * PERIOD_SECONDS),
                     valid_until=_iso(min((target + 1) * PERIOD_SECONDS, _stamp(target_summary["valid_until"]))),
                     last_attempt_status="success" if status == "generated" else "partial")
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
