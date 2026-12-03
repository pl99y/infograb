import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch
import requests
from collectors.local_weather_fetcher import MODELS
from services.local_weather.pipeline import CACHE, refresh_local_weather_once, get_local_weather
from storage import initialize_database, get_dashboard_snapshot, save_dashboard_snapshot


def fixture(now, rain=0, gust=8, temperature=22):
    start=now.astimezone(timezone(timedelta(hours=8))).replace(minute=0,second=0,microsecond=0,tzinfo=None)
    hourly={"time":[(start+timedelta(hours=i)).isoformat() for i in range(9)]};units={};meta={}
    for model in MODELS:
        meta[model]={"last_run_initialisation_time":now.timestamp()-21600,"last_run_availability_time":now.timestamp()-3600,"update_interval_seconds":21600}
        for variable,value,unit in [("temperature_2m",temperature,"°C"),("precipitation",rain,"mm"),("wind_speed_10m",4,"m/s"),("wind_gusts_10m",gust,"m/s")]:
            hourly[f"{variable}_{model}"]=[value]*9;units[f"{variable}_{model}"]=unit
    return {"hourly":hourly,"hourly_units":units},meta


class WeatherReviewTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory(dir=Path.cwd());self.addCleanup(self.temp.cleanup)
        self.db=str(Path(self.temp.name)/"data.db");initialize_database(self.db)
        self.env=patch.dict("os.environ",{"INFOGRAB_WEATHER_LATITUDE":"22.29","INFOGRAB_WEATHER_LONGITUDE":"113.57","GEMINI_API_KEY":"test"})
        self.env.start();self.addCleanup(self.env.stop)
        self.now=datetime(2026,12,3,0,2,tzinfo=timezone.utc)

    @patch("services.local_weather.pipeline.generate_line",return_value="几家模型暂时一致，天气正在认真保持安静。")
    @patch("services.local_weather.pipeline.fetch_local_weather")
    def test_four_prefetches_per_day_no_extra_long_generation_and_two_entries(self,fetch,generate):
        start=datetime(2026,12,2,17,47,tzinfo=timezone.utc) # China 01:47
        for n in range(4):
            now=start+timedelta(hours=6*n);fetch.return_value=fixture(now)
            refresh_local_weather_once(db_path=self.db,now=now,review_only=True)
            public=get_local_weather(db_path=self.db,now=now)
            self.assertEqual(len(public["periods"]),2)
            future=public["periods"][1]
            boundary=now.replace(minute=0,second=0)+timedelta(hours=1)
            self.assertEqual(datetime.fromisoformat(future["valid_from"]),boundary)
            after=get_local_weather(db_path=self.db,now=boundary)
            self.assertEqual(after["generated_at"],now.isoformat())
            refresh_local_weather_once(db_path=self.db,now=boundary+timedelta(minutes=7))
            self.assertLessEqual(len(get_dashboard_snapshot(CACHE,db_path=self.db)["periods"]),2)
        self.assertEqual(generate.call_count,4)
        self.assertEqual(fetch.call_count,4)
        self.assertNotIn("22.29",json.dumps(public))
        self.assertNotIn("113.57",json.dumps(public))

    @patch("services.local_weather.pipeline.generate_line",return_value="几家模型暂时一致，天气正在认真保持安静。")
    @patch("services.local_weather.pipeline.fetch_local_weather")
    def test_ordinary_change_two_checks_while_unchanged_preserves_line(self,fetch,generate):
        fetch.return_value=fixture(self.now)
        refresh_local_weather_once(db_path=self.db,now=self.now)
        old=get_local_weather(db_path=self.db,now=self.now)["text"]
        for minute in [15,30,60]:
            now=self.now+timedelta(minutes=minute);fetch.return_value=fixture(now,rain=.2)
            refresh_local_weather_once(db_path=self.db,now=now,review_only=True)
            if minute<60:self.assertEqual(get_local_weather(db_path=self.db,now=now)["text"],old)
        self.assertNotEqual(get_local_weather(db_path=self.db,now=now)["text"],old)
        self.assertEqual(generate.call_count,1)
        self.assertEqual(fetch.call_count,3) # 15-minute call was gated.

    @patch("services.local_weather.pipeline.generate_line",return_value="几家模型暂时一致，天气正在认真保持安静。")
    @patch("services.local_weather.pipeline.fetch_local_weather")
    def test_worsening_weather_updates_on_first_check_without_ai(self,fetch,generate):
        fetch.return_value=fixture(self.now);refresh_local_weather_once(db_path=self.db,now=self.now)
        now=self.now+timedelta(minutes=30);fetch.return_value=fixture(now,gust=18)
        refresh_local_weather_once(db_path=self.db,now=now,review_only=True)
        self.assertIn("风",get_local_weather(db_path=self.db,now=now)["text"])
        self.assertEqual(generate.call_count,1)

    @patch("services.local_weather.pipeline.generate_line")
    @patch("services.local_weather.pipeline.fetch_local_weather")
    def test_source_failure_has_one_delayed_retry_no_ai_and_no_old_expiry_extension(self,fetch,generate):
        fetch.side_effect=[requests.Timeout(),fixture(self.now+timedelta(minutes=15))]
        self.assertEqual(refresh_local_weather_once(db_path=self.db,now=self.now,review_only=True)["status"],"failed")
        refresh_local_weather_once(db_path=self.db,now=self.now+timedelta(minutes=1),review_only=True)
        self.assertEqual(fetch.call_count,1)
        refresh_local_weather_once(db_path=self.db,now=self.now+timedelta(minutes=15),review_only=True)
        self.assertTrue(get_local_weather(db_path=self.db,now=self.now+timedelta(minutes=15))["text"])
        self.assertEqual(fetch.call_count,2);generate.assert_not_called()
        self.assertEqual(get_local_weather(db_path=self.db,now=self.now+timedelta(hours=6)),{})

    @patch("services.local_weather.pipeline.generate_line")
    @patch("services.local_weather.pipeline.fetch_local_weather")
    def test_legacy_cache_migrates_without_regeneration(self,fetch,generate):
        slot=int(self.now.timestamp())//21600
        save_dashboard_snapshot(CACHE,{"attempted_slot":slot,"text":"旧版天气仍在有效期内，可以继续正常展示。","generated_at":self.now.isoformat(),"valid_until":(self.now+timedelta(hours=5)).isoformat(),"summary":{},"last_attempt_status":"success"},db_path=self.db)
        refresh_local_weather_once(db_path=self.db,now=self.now)
        self.assertIn("旧版天气",get_local_weather(db_path=self.db,now=self.now)["text"])
        generate.assert_not_called();fetch.assert_not_called()

    @patch("services.local_weather.pipeline.generate_line")
    @patch("services.local_weather.pipeline.fetch_local_weather")
    def test_interrupted_model_attempt_cannot_be_repeated(self,fetch,generate):
        slot=int(self.now.timestamp())//21600
        save_dashboard_snapshot(CACHE,{"version":2,"periods":{str(slot):{"ai_attempted":True,"last_attempt_status":"partial"}}},db_path=self.db)
        fetch.return_value=fixture(self.now)
        refresh_local_weather_once(db_path=self.db,now=self.now,review_only=True)
        refresh_local_weather_once(db_path=self.db,now=self.now+timedelta(minutes=7))
        self.assertTrue(get_local_weather(db_path=self.db,now=self.now)["text"])
        generate.assert_not_called()

    @patch("services.local_weather.pipeline.generate_line",return_value="几家模型暂时一致，天气正在认真保持安静。")
    @patch("services.local_weather.pipeline.fetch_local_weather")
    def test_failed_check_breaks_confirmation_and_preserves_expiry(self,fetch,generate):
        fetch.return_value=fixture(self.now)
        refresh_local_weather_once(db_path=self.db,now=self.now)
        original=get_local_weather(db_path=self.db,now=self.now)
        now=self.now+timedelta(minutes=30);fetch.return_value=fixture(now,rain=.2)
        refresh_local_weather_once(db_path=self.db,now=now,review_only=True)
        fetch.side_effect=requests.Timeout()
        refresh_local_weather_once(db_path=self.db,now=self.now+timedelta(minutes=60),review_only=True)
        current=get_local_weather(db_path=self.db,now=self.now+timedelta(minutes=60))
        self.assertEqual(current["valid_until"],original["valid_until"])
        fetch.side_effect=None
        for minute in [75,90,120]:
            now=self.now+timedelta(minutes=minute);fetch.return_value=fixture(now,rain=.2)
            refresh_local_weather_once(db_path=self.db,now=now,review_only=True)
            if minute<120:self.assertEqual(get_local_weather(db_path=self.db,now=now)["text"],original["text"])
        self.assertNotEqual(get_local_weather(db_path=self.db,now=now)["text"],original["text"])
        generate.assert_called_once()
