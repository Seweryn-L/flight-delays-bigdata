"""Testy dashboardu bez klastra: python -m unittest dashboard.test_dashboard"""
import json
import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))
import data  # noqa: E402
import demo  # noqa: E402

SCHEMAS = json.loads((HERE.parent / "contracts" / "schemas.json").read_text())


class Frames(unittest.TestCase):
    def test_schema_example_is_read(self):
        df = data.frame([SCHEMAS["alerts"]], "alerts")
        self.assertEqual(len(df), 1)
        self.assertTrue(df["delay_prob"].isna().all())          # pole opcjonalne

    def test_unknown_airport_bad_level_and_missing_ts_are_dropped(self):
        rows = [{"ts": 10, "airport": "WAW", "risk": .1, "level": "low"},
                {"ts": None, "airport": "ATL", "risk": .1, "level": "low"},
                {"ts": "20", "airport": "ATL", "risk": "0.5", "level": "bardzo"}]
        df = data.frame(rows, "alerts")
        self.assertEqual(df["ts"].tolist(), [20])
        self.assertIsNone(df["level"].iloc[0])
        self.assertAlmostEqual(df["risk"].iloc[0], 0.5)

    def test_empty(self):
        self.assertTrue(data.frame([], "anomalies").empty)

    def test_dedupe_keeps_last_alert_of_each_window(self):
        rows = [{"ts": 900 * 10 + s, "airport": "ATL", "risk": s / 1000, "level": "low"} for s in (30, 60, 890)]
        rows.append({"ts": 900 * 11 + 30, "airport": "ATL", "risk": .9, "level": "high"})
        rows.append({"ts": 900 * 10 + 30, "airport": "JFK", "risk": .2, "level": "low"})
        d = data.dedupe_alerts(data.frame(rows, "alerts"))
        self.assertEqual(len(d), 3)
        self.assertEqual(d[d.airport == "ATL"]["ts"].tolist(), [900 * 10 + 890, 900 * 11 + 30])

    def test_latest_and_since(self):
        df = data.frame([{"ts": t, "airport": "ORD", "risk": t / 100, "level": "low"} for t in (10, 50, 30)], "alerts")
        self.assertEqual(data.latest(df)["ORD"]["ts"], 50)
        self.assertEqual(data.since(df, 50, 20 / 3600)["ts"].tolist(), [30, 50])

    def test_positions_keep_last_fresh_state_per_aircraft(self):
        rows = [{"ts": 100, "airport": "ATL", "icao24": "a", "lat": 33.0, "lon": -84.0, "on_ground": False},
                {"ts": 340, "airport": "ATL", "icao24": "a", "lat": 33.1, "lon": -84.1, "on_ground": None},
                {"ts": 10, "airport": "ATL", "icao24": "b", "lat": 33.2, "lon": -84.2, "on_ground": True},
                {"ts": 340, "airport": "ATL", "icao24": "c", "lat": None, "lon": -84.2}]
        pos = data.positions(data.frame(rows, "opensky.states"), now=400)
        self.assertEqual(pos["icao24"].tolist(), ["a"])            # b za stary, c bez pozycji
        self.assertEqual((pos["lat"].iloc[0], bool(pos["on_ground"].iloc[0])), (33.1, False))

    def test_age_and_stale(self):
        self.assertEqual(data.age_text(None, 100), "brak danych")
        self.assertEqual(data.age_text(70, 100), "30 s temu")
        self.assertEqual(data.age_text(0, 600), "10 min temu")
        self.assertTrue(data.is_stale(0, data.STALE_AFTER + 1))
        self.assertFalse(data.is_stale(0, 60))


class Files(unittest.TestCase):
    def test_broken_lines_are_skipped_and_now_is_last_message(self):
        with tempfile.TemporaryDirectory() as d:
            Path(d, "alerts.jsonl").write_text('{"ts": 5, "airport": "ATL", "risk": 0.1, "level": "low"}\nzepsute\n[1]\n')
            t = data.load(data.FileSource(d), None, 1)
        self.assertEqual(len(t["alerts"]), 1)
        self.assertEqual(t["now"], 5)
        self.assertTrue(t["anomalies"].empty)

    def test_demo_matches_contract(self):
        with tempfile.TemporaryDirectory() as d:
            demo.generate(Path(d), now=1_800_000_000)
            src = data.FileSource(d)
            for topic in data.TOPICS:
                rows = src.rows(topic)
                self.assertTrue(rows, topic)
                need = set(SCHEMAS[topic])
                for r in rows:
                    self.assertTrue(need <= set(r), (topic, r))
                    self.assertTrue(set(r) - need <= {"delay_prob"}, (topic, r))
            alerts = src.rows("alerts")
        self.assertTrue(any(a["level"] == "high" for a in alerts if a["airport"] == "ORD"))
        self.assertTrue(all(a["level"] == "low" for a in alerts if a["airport"] == "LAX"))

    def test_demo_risk_uses_stream_formula(self):
        self.assertEqual(demo.risk_of(60, 5, 100), (1.0, "high", "porywy wiatru"))
        self.assertEqual(demo.risk_of(0, 0, 10)[1:], ("low", "spokojnie"))


class FakeMsg:
    def __init__(self, part, off, val):
        self._p, self._o, self._v = part, off, val

    def error(self):
        return None

    def partition(self):
        return self._p

    def offset(self):
        return self._o

    def value(self):
        return self._v


class FakeConsumer:
    data = {}       # partycja -> lista wartosci (bytes)
    conf = None

    def __init__(self, conf):
        FakeConsumer.conf = conf
        self.queue = []

    def list_topics(self, name, timeout):
        parts = {p: None for p in self.data}
        topic = types.SimpleNamespace(partitions=parts, error=None)
        return types.SimpleNamespace(topics={name: topic} if name == "dev-d-alerts" else {})

    def get_watermark_offsets(self, tp, timeout):
        return 0, len(self.data[tp.partition])

    def assign(self, tps):
        self.assigned = tps
        for tp in tps:
            for off in range(tp.offset, len(self.data[tp.partition])):
                self.queue.append(FakeMsg(tp.partition, off, self.data[tp.partition][off]))

    def consume(self, n, timeout):
        out, self.queue = self.queue[:n], self.queue[n:]
        return out

    def close(self):
        pass


class TopicPartition:
    def __init__(self, topic, partition, offset=-1):
        self.topic, self.partition, self.offset = topic, partition, offset


class Kafka(unittest.TestCase):
    def setUp(self):
        mod = types.ModuleType("confluent_kafka")
        mod.Consumer, mod.TopicPartition = FakeConsumer, TopicPartition
        self.patch = mock.patch.dict(sys.modules, {"confluent_kafka": mod})
        self.patch.start()

    def tearDown(self):
        self.patch.stop()

    def test_reads_tail_of_every_partition_with_prefix(self):
        msg = lambda i: json.dumps({"ts": i, "airport": "ATL", "risk": 0.1, "level": "low"}).encode()
        FakeConsumer.data = {0: [msg(i) for i in range(10)], 1: [msg(100 + i) for i in range(3)] + [b"zle"]}
        rows = data.KafkaSource("n1:9092", "dev-d-", limit=4).rows("alerts")
        self.assertEqual(sorted(r["ts"] for r in rows), [6, 7, 8, 9, 100, 101, 102])
        self.assertFalse(FakeConsumer.conf["enable.auto.commit"])

    def test_missing_topic_gives_empty(self):
        FakeConsumer.data = {0: []}
        self.assertEqual(data.KafkaSource("n1:9092", "").rows("alerts"), [])


class App(unittest.TestCase):
    """uruchamia caly dashboard w trybie plikow (Streamlit AppTest), bez przegladarki"""

    def test_app_renders_demo_without_errors(self):
        try:
            from streamlit.testing.v1 import AppTest
        except ImportError:
            self.skipTest("brak streamlit")
        with tempfile.TemporaryDirectory() as d:
            demo.generate(Path(d))
            with mock.patch.dict(os.environ, {"DASHBOARD_DATA": d, "KAFKA_BOOTSTRAP": ""}):
                at = AppTest.from_file(str(HERE / "app.py"), default_timeout=60).run()
                self.assertFalse(at.exception, at.exception)
                html = " ".join(m.value for m in at.markdown)
                for ap in data.AIRPORTS:
                    self.assertIn(f"<h3>{ap}", html)
                self.assertIn("wysokie", html)                      # ORD w burzy
                at.text_input(key="agent_q").input("Dlaczego ORD ma dzis opoznienia?")
                at.button(key="agent_go").click().run()
                self.assertFalse(at.exception, at.exception)
                self.assertIn("ORD: ryzyko", " ".join(m.value for m in at.markdown))
                at.button(key="agent_report").click().run()
                self.assertFalse(at.exception, at.exception)
                text = " ".join(m.value for m in at.markdown)
                self.assertIn("Raport sytuacyjny", text)
                self.assertLess(text.index("- ORD"), text.index("- LAX"))   # najwyzsze ryzyko pierwsze


if __name__ == "__main__":
    unittest.main()
