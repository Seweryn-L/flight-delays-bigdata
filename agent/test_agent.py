"""testy agenta B bez kafki i bez modelu jezykowego: python -m unittest agent.test_agent"""
import json
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import importlib  # noqa: E402
ask_mod = importlib.import_module("agent.ask")  # modul, nie funkcja ask z agent/__init__
from agent import tools  # noqa: E402

NOW = 1_800_000_000


def write(folder, topic, rows):
    with open(Path(folder) / f"{topic}.jsonl", "w", encoding="utf-8") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")


class Base(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        write(self.dir.name, "alerts", [
            {"ts": NOW - 3600, "airport": "ATL", "risk": 0.2, "level": "low", "reason": "spokojnie", "aircraft": 50},
            {"ts": NOW - 60, "airport": "ATL", "risk": 0.71, "level": "high", "reason": "porywy wiatru",
             "aircraft": 40, "delay_prob": 0.41},
            {"ts": NOW - 7200, "airport": "JFK", "risk": 0.4, "level": "medium", "reason": "opady", "aircraft": 30}])
        write(self.dir.name, "anomalies", [
            {"ts": NOW - 600, "airport": "ATL", "type": "holding", "icao24": "a1", "detail": "1.2 okrazen w 10 min"},
            {"ts": NOW - 90000, "airport": "ATL", "type": "go_around", "icao24": "a2", "detail": "wczoraj"}])
        write(self.dir.name, "weather.current", [
            {"ts": NOW - 300, "airport": "ATL", "temperature_2m": 20.0, "wind_speed_10m": 30.0,
             "wind_gusts_10m": 65.0, "precipitation": 1.2, "cloud_cover": 90}])
        self.patches = [mock.patch.object(tools, "FIXTURES", Path(self.dir.name)),
                        mock.patch.object(tools, "CLOCK", lambda: NOW),
                        mock.patch.dict(os.environ, {"KAFKA_BOOTSTRAP_SERVERS": "", "LLM_API_KEY": ""}),
                        mock.patch.object(ask_mod, "_load_dotenv", lambda: None)]
        for p in self.patches:
            p.start()
        tools._cache.clear()

    def tearDown(self):
        for p in self.patches:
            p.stop()
        tools._cache.clear()
        self.dir.cleanup()


class Tools(Base):
    def test_latest_alert_and_weather(self):
        self.assertEqual(tools.get_risk("ATL")["risk"], 0.71)
        self.assertEqual(tools.get_weather("ATL")["wind_gusts_10m"], 65.0)
        self.assertIsNone(tools.get_risk("LAX"))

    def test_anomaly_window_counts_from_now(self):
        # wczorajszy drugi krag nie moze wejsc do "ostatnich 60 min"
        self.assertEqual([a["icao24"] for a in tools.get_anomalies("ATL", 60)], ["a1"])
        self.assertEqual(len(tools.get_anomalies("ATL", 2000)), 2)

    def test_files_mode_now_is_newest_message(self):
        with mock.patch.object(tools, "CLOCK", None):
            self.assertEqual(tools.now([{"ts": 5}, {"ts": 9}]), 9)

    def test_topic_is_read_once_per_cache_window(self):
        with mock.patch.object(tools, "_rows_from_jsonl", wraps=tools._rows_from_jsonl) as spy:
            for _ in range(5):
                tools.get_risk("ATL")
        self.assertEqual(spy.call_count, 1)


class Ask(Base):
    def test_answer_uses_only_topics(self):
        text = ask_mod.ask("Dlaczego ATL ma dzis opoznienia?")
        self.assertIn("ATL: ryzyko 0.71 (poziom high)", text)
        self.assertIn("41%", text)                                     # delay_prob z modelu B
        self.assertIn("porywy 65.0 km/h", text)
        self.assertIn("holding", text)
        self.assertNotIn("JFK", text)                                  # pytanie tylko o ATL
        self.assertIn("Decyzję podejmuje dyżurny", text)

    def test_question_parsing(self):
        self.assertEqual(ask_mod._minutes("co bylo w ostatnich 30 min"), 30)
        self.assertEqual(ask_mod._minutes("co slychac"), 60)
        self.assertEqual(ask_mod._airports("JFK i lax"), ["JFK", "LAX"])
        self.assertEqual(ask_mod._airports("jak jest"), list(tools.AIRPORTS))

    def test_stale_alert_is_flagged(self):
        self.assertIn("sprzed 120 min", ask_mod.ask("JFK?"))

    def test_llm_failure_falls_back_to_topics(self):
        with mock.patch.dict(os.environ, {"LLM_API_KEY": "zly"}), \
                mock.patch.object(ask_mod.urllib.request, "urlopen", side_effect=OSError("brak sieci")):
            text = ask_mod.ask("ATL?")
        self.assertIn("ATL: ryzyko 0.71", text)
        self.assertIn("Model językowy niedostępny", text)

    def test_llm_answer_is_returned(self):
        class Resp:
            def __enter__(self):
                return self

            def __exit__(self, *a):
                return False

            def read(self):
                return json.dumps({"choices": [{"message": {"content": "ATL: silny wiatr. Decyzja: dyzurny."}}]}).encode()

        with mock.patch.dict(os.environ, {"LLM_API_KEY": "klucz"}), \
                mock.patch.object(ask_mod.urllib.request, "urlopen", return_value=Resp()) as call:
            self.assertEqual(ask_mod.ask("ATL?"), "ATL: silny wiatr. Decyzja: dyzurny.")
        body = json.loads(call.call_args[0][0].data)
        self.assertIn("get_risk", body["messages"][0]["content"])      # model dostaje tylko dane z narzedzi

    def test_morning_report(self):
        text = ask_mod.report()
        lines = [l for l in text.splitlines() if l.startswith("- ")]
        self.assertEqual(len(lines), 5)
        self.assertTrue(lines[0].startswith("- ATL: ryzyko high"))     # najwyzsze ryzyko pierwsze
        self.assertIn("holding x1", lines[0])
        self.assertTrue(any(l.startswith("- LAX: brak alertów") for l in lines))


class Kafka(Base):
    def test_confluent_reader_with_prefix(self):
        seen = {}

        class TP:
            def __init__(self, topic, partition, offset=-1):
                self.topic, self.partition, self.offset = topic, partition, offset

        class Msg:
            def __init__(self, off, val):
                self.off, self.val = off, val

            def error(self):
                return None

            def partition(self):
                return 0

            def offset(self):
                return self.off

            def value(self):
                return self.val

        class Consumer:
            def __init__(self, conf):
                seen["conf"] = conf
                self.q = []

            def list_topics(self, name, timeout):
                seen["topic"] = name
                return types.SimpleNamespace(topics={name: types.SimpleNamespace(partitions={0: None}, error=None)})

            def get_watermark_offsets(self, tp, timeout):
                return 0, 3

            def assign(self, tps):
                self.q = [Msg(i, json.dumps({"ts": i, "airport": "ATL"}).encode()) for i in range(tps[0].offset, 3)]

            def consume(self, n, timeout):
                out, self.q = self.q, []
                return out

            def close(self):
                seen["closed"] = True

        mod = types.ModuleType("confluent_kafka")
        mod.Consumer, mod.TopicPartition = Consumer, TP
        with mock.patch.dict(sys.modules, {"confluent_kafka": mod}), \
                mock.patch.dict(os.environ, {"KAFKA_BOOTSTRAP_SERVERS": "n1:9092", "TOPIC_PREFIX": "dev-c-"}):
            rows = tools._rows("alerts")
        self.assertEqual(seen["topic"], "dev-c-alerts")
        self.assertEqual([r["ts"] for r in rows], [0, 1, 2])
        self.assertFalse(seen["conf"]["enable.auto.commit"])
        self.assertTrue(seen["closed"])


if __name__ == "__main__":
    unittest.main()
