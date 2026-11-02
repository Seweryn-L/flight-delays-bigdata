"""Testy producenta bez sieci (odpowiedzi API sa symulowane): python -m unittest producers.test_producer"""
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).parent))
import producer  # noqa: E402

SAMPLE = Path(__file__).parent / "tests_data" / "opensky_sample.json"
SCHEMAS = json.loads((Path(__file__).parent.parent / "contracts" / "schemas.json").read_text())


class FakeResp:
    def __init__(self, status=200, payload=None):
        self.status_code = status
        self._p = payload or {}

    def json(self):
        return self._p

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class Parsing(unittest.TestCase):
    def test_states_match_contract_and_handle_nulls(self):
        rows = producer.parse_states("ATL", json.loads(SAMPLE.read_text()))
        self.assertEqual(len(rows), 2)
        for r in rows:
            self.assertEqual(set(r), set(SCHEMAS["opensky.states"]))
        self.assertEqual(rows[0]["callsign"], "DAL123")        # spacje obciete
        self.assertIsNone(rows[1]["callsign"])                  # pusty znak -> null
        self.assertIsNone(rows[1]["baro_altitude"])

    def test_empty_states(self):
        self.assertEqual(producer.parse_states("ATL", {"time": 1, "states": None}), [])

    def test_weather_matches_contract(self):
        payload = {"current": {"temperature_2m": 12.3, "wind_speed_10m": 18.0, "wind_gusts_10m": 34.0,
                               "precipitation": 0.0, "cloud_cover": 40}}
        with mock.patch.object(producer.requests, "get", return_value=FakeResp(200, payload)):
            m = producer.fetch_weather("ATL", 33.6, -84.4)
        self.assertEqual(set(m), set(SCHEMAS["weather.current"]))


class ErrorHandling(unittest.TestCase):
    def _run_once(self, fetch, weather=None):
        with tempfile.TemporaryDirectory() as d, \
                mock.patch.object(producer, "OUT", Path(d)), \
                mock.patch.object(producer.OpenSky, "fetch", fetch), \
                mock.patch.object(producer.OpenSky, "headers", return_value={}), \
                mock.patch.object(producer, "fetch_weather", weather or mock.Mock(side_effect=OSError("siec"))), \
                mock.patch.object(sys, "argv", ["producer.py", "--once"]):
            producer.main()
            return {p.name: p.read_text() for p in Path(d).glob("*.jsonl")}

    def test_429_does_not_crash_and_writes_nothing(self):
        out = self._run_once(mock.Mock(return_value=FakeResp(429)))
        self.assertEqual(out.get("opensky.jsonl", ""), "")

    def test_network_error_skips_cycle_and_survives(self):
        out = self._run_once(mock.Mock(side_effect=OSError("brak sieci")))
        self.assertEqual(out.get("opensky.jsonl", ""), "")

    def test_one_failing_airport_does_not_block_others(self):
        good = FakeResp(200, json.loads(SAMPLE.read_text()))
        calls = {"n": 0}

        def fetch(self_, lat, lon):
            calls["n"] += 1
            if calls["n"] == 2:
                raise OSError("timeout")
            return good

        out = self._run_once(fetch)
        airports = {json.loads(l)["airport"] for l in out["opensky.jsonl"].splitlines()}
        self.assertEqual(len(airports), 4)                      # 5 lotnisk minus to z bledem

    def test_weather_failure_does_not_stop_opensky(self):
        good = FakeResp(200, json.loads(SAMPLE.read_text()))
        out = self._run_once(mock.Mock(return_value=good))
        self.assertGreater(len(out["opensky.jsonl"].splitlines()), 0)


if __name__ == "__main__":
    unittest.main()
