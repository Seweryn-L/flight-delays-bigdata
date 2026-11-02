"""Testy detektora na danych syntetycznych: python -m unittest anomalies/test_detector.py"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from detector import BIN, Detector, angle_diff  # noqa: E402


def msg(ts, icao="aaa111", airport="ATL", alt=1500.0, track=0.0, vr=0.0, ground=False, v=80.0):
    return {"ts": ts, "airport": airport, "icao24": icao, "callsign": "DAL123", "lat": 0, "lon": 0,
            "baro_altitude": alt, "velocity": v, "true_track": track, "vertical_rate": vr,
            "on_ground": ground}


def feed(det, rows):
    out = []
    for r in rows:
        out += det.process(r)
    return out


class Filters(unittest.TestCase):
    def test_general_aviation_is_ignored(self):
        rows = [dict(msg(1000 + 120 * i, track=(90 * i) % 360), callsign="N123AB") for i in range(6)]
        self.assertEqual(feed(Detector(), rows), [])

    def test_missing_callsign_is_ignored(self):
        rows = [dict(msg(1000 + 120 * i, track=(90 * i) % 360), callsign=None) for i in range(6)]
        self.assertEqual(feed(Detector(), rows), [])

    def test_altitude_is_relative_to_airport_elevation(self):
        # ATL lezy na 313 m: 500 m barometrycznie to tylko ~190 m nad lotniskiem (niskie podejscie)
        rows = [msg(1000, airport="ATL", alt=500, vr=-4), msg(1120, airport="ATL", alt=420, vr=-3),
                msg(1240, airport="ATL", alt=600, vr=5)]
        self.assertEqual([a["type"] for a in feed(Detector(), rows)], ["go_around"])
        # ten sam profil nad JFK (4 m) to 400-500 m nad ziemia: nie jest to drugi krag
        rows = [msg(1000, airport="JFK", alt=500, vr=-4), msg(1120, airport="JFK", alt=420, vr=-3),
                msg(1240, airport="JFK", alt=600, vr=5)]
        self.assertEqual(feed(Detector(), rows), [])


class Speed(unittest.TestCase):
    def test_slow_aircraft_do_not_trigger(self):
        rows = [msg(1000 + 120 * i, track=(90 * i) % 360, v=40.0) for i in range(6)]
        self.assertEqual(feed(Detector(), rows), [])
        rows = [msg(1000, alt=600, vr=-4, v=40.0), msg(1120, alt=200, vr=-3, v=40.0), msg(1240, alt=350, vr=5, v=40.0)]
        self.assertEqual(feed(Detector(), rows), [])


class Holding(unittest.TestCase):
    def test_angle_diff_wraps(self):
        self.assertEqual(angle_diff(350, 10), 20)
        self.assertEqual(angle_diff(10, 350), -20)

    def test_circling_is_detected(self):
        rows = [msg(1000 + 120 * i, track=(90 * i) % 360) for i in range(6)]
        out = feed(Detector(), rows)
        self.assertEqual([a["type"] for a in out], ["holding"])
        self.assertEqual(out[0]["icao24"], "aaa111")

    def test_straight_flight_is_not(self):
        rows = [msg(1000 + 120 * i, track=270.0) for i in range(8)]
        self.assertEqual(feed(Detector(), rows), [])

    def test_high_altitude_turns_are_ignored(self):
        rows = [msg(1000 + 120 * i, alt=10000.0, track=(90 * i) % 360) for i in range(6)]
        self.assertEqual(feed(Detector(), rows), [])

    def test_cooldown_gives_one_alarm(self):
        rows = [msg(1000 + 120 * i, track=(90 * i) % 360) for i in range(12)]
        self.assertEqual(len(feed(Detector(), rows)), 1)


class GoAround(unittest.TestCase):
    def test_descent_then_climb_without_landing(self):
        rows = [msg(1000, alt=600, vr=-4), msg(1120, alt=200, vr=-3), msg(1240, alt=350, vr=5, track=0)]
        out = feed(Detector(), rows)
        self.assertEqual([a["type"] for a in out], ["go_around"])

    def test_takeoff_is_not_go_around(self):
        rows = [msg(1000, alt=0, vr=0, ground=True), msg(1120, alt=250, vr=8), msg(1240, alt=900, vr=9)]
        self.assertEqual(feed(Detector(), rows), [])

    def test_landing_then_takeoff_is_not(self):
        rows = [msg(1000, alt=200, vr=-3), msg(1120, alt=0, vr=0, ground=True),
                msg(1240, alt=300, vr=6)]
        self.assertEqual(feed(Detector(), rows), [])


class DepartureDrop(unittest.TestCase):
    def _cycle(self, det, t, departures, airport="ATL", pool=12):
        """Jedna probka co 120 s: `departures` samolotow zmienia on_ground True -> False."""
        out = []
        for i in range(pool):
            ground = i >= departures
            out += det.process(msg(t, icao=f"p{i:02d}", airport=airport, ground=ground, alt=0 if ground else 400))
        return out

    def _window(self, det, start, departures):
        out = []
        for k in range(BIN // 120):
            t = start + 120 * k
            # aby powstalo przejscie True->False, w poprzedniej probce stoja wszystkie samoloty
            for i in range(12):
                det.process(msg(t - 1, icao=f"p{i:02d}", ground=True, alt=0))
            out += self._cycle(det, t, departures if k == 0 else 0)
        return out

    def test_drop_is_detected_after_enough_history(self):
        det = Detector()
        start = 10 * BIN
        found = []
        for w in range(12):
            found += self._window(det, start + w * BIN, 4)       # norma: 4 odloty na okno
        self.assertEqual(found, [])
        found += self._window(det, start + 12 * BIN, 0)          # spadek do 0
        found += self._window(det, start + 13 * BIN, 4)          # zamkniecie okna ze spadkiem
        self.assertTrue(any(a["type"] == "departure_drop" for a in found), found)

    def test_no_alarm_without_history(self):
        det = Detector()
        start = 10 * BIN
        found = []
        for w in range(4):
            found += self._window(det, start + w * BIN, 0)
        self.assertEqual(found, [])

    def test_gap_in_data_discards_window(self):
        det = Detector()
        start = 10 * BIN
        found = []
        for w in range(12):
            found += self._window(det, start + w * BIN, 4)
        # producent stal 3 godziny i wrocil w srodku okna: to okno jest niepelne, wiec bez alarmu
        found += self._window(det, start + 24 * BIN + 400, 0)
        self.assertEqual([a for a in found if a["type"] == "departure_drop"], [])


if __name__ == "__main__":
    unittest.main()
