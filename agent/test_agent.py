"""Testy agenta (tryb bez LLM, dane demo z common/demo_data): python -m unittest agent.test_agent"""
import os
import unittest
from unittest import mock

from agent import ask, fallback, report
from agent.tools import AIRPORTS
from common import demo_data


class FallbackAgent(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        demo_data.main()
        cls._env = mock.patch.dict(os.environ, {"LLM_API_KEY": "", "PG_DSN": "", "KAFKA_BOOTSTRAP": ""})
        cls._env.start()

    @classmethod
    def tearDownClass(cls):
        cls._env.stop()

    def test_airport_names_are_recognised_with_inflection(self):
        self.assertEqual(fallback.airports_in("Porównaj Atlantę i Chicago"), ["ATL", "ORD"])
        self.assertEqual(fallback.airports_in("Co z Nowym Jorkiem?"), ["JFK"])
        self.assertEqual(fallback.airports_in("jak jest w DFW"), ["DFW"])

    def test_window_from_question_overrides_sidebar(self):
        self.assertEqual(fallback.minutes_in("z ostatnich 30 min", 360), 30)
        self.assertEqual(fallback.minutes_in("z 3 godzin", 60), 180)
        self.assertEqual(fallback.minutes_in("co słychać", 360), 360)

    def test_window_changes_the_answer(self):
        short = ask("Czy szansa opóźnień rośnie?", minutes=30)
        long_ = ask("Czy szansa opóźnień rośnie?", minutes=1440)
        self.assertIn("okno: 30 min", short)
        self.assertIn("okno: 24 h", long_)
        self.assertNotEqual(short, long_)

    def test_airport_selection_limits_the_answer(self):
        text = ask("Które lotnisko jest najbardziej zagrożone?", airports=("ATL", "LAX"))
        self.assertIn("Atlanta", text)
        self.assertNotIn("Chicago", text)

    def test_intents(self):
        cases = {
            "Które loty po 18:00 są zagrożone?": "flights",
            "Porównaj Atlantę i Chicago": "compare",
            "Na co zwrócić uwagę?": "advice",
            "Raport sytuacyjny": "report",
            "Jakie anomalie wykryto?": "anomalies",
            "Jaka jest pogoda?": "weather",
            "Czy szansa rośnie?": "trend",
            "Dlaczego Chicago ma opóźnienia?": "why",
            "Które lotnisko jest najbardziej zagrożone?": "ranking",
            "cześć": "help",
        }
        for question, expected in cases.items():
            self.assertEqual(fallback.intent(question, fallback.airports_in(question)), expected, question)

    def test_report_is_not_an_anomaly_answer(self):
        text = report(120, AIRPORTS)
        self.assertIn("Raport sytuacyjny", text)
        self.assertIn("Na co zwrócić uwagę", text)

    def test_honest_about_missing_flight_data(self):
        self.assertIn("Nie mam danych o pojedynczych rejsach", ask("Które loty po 18:00 są zagrożone?"))

    def test_llm_failure_falls_back_to_rules(self):
        with mock.patch.dict(os.environ, {"LLM_API_KEY": "x"}), \
                mock.patch("agent.ask._chat", side_effect=OSError("brak sieci")):
            text = ask("Jaka jest pogoda?")
        self.assertIn("Bieżąca pogoda", text)
        self.assertIn("LLM niedostępny", text)

    def test_llm_receives_window_and_default_minutes_for_tools(self):
        calls = []

        def fake_chat(messages, tools):
            calls.append(messages)
            if len(calls) == 1:
                return {"role": "assistant", "content": None, "tool_calls": [
                    {"id": "1", "type": "function",
                     "function": {"name": "recent_anomalies", "arguments": "{\"airport\": \"ORD\"}"}}]}
            return {"role": "assistant", "content": "ok"}

        with mock.patch.dict(os.environ, {"LLM_API_KEY": "x"}), mock.patch("agent.ask._chat", fake_chat), \
                mock.patch("agent.ask.call", return_value=[]) as tool:
            self.assertEqual(ask("Anomalie w Chicago?", minutes=360, airports=("ORD",)), "ok")
        tool.assert_called_once_with("recent_anomalies", {"airport": "ORD", "minutes": 360})
        self.assertIn("6 h", calls[0][0]["content"])


if __name__ == "__main__":
    unittest.main()
