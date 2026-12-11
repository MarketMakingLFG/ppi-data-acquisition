from __future__ import annotations

import json
import sys
import unittest
from email.message import Message
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import collect_raw_provider_evidence as base  # noqa: E402

FAKE_KEY = "FAKEKEY1234567890"


class FakeResponse:
    def __init__(self, payload: dict) -> None:
        self.status = 200
        self.headers = Message()
        self._raw = json.dumps(payload).encode("utf-8")

    def read(self, _limit: int) -> bytes:
        return self._raw

    def getcode(self) -> int:
        return self.status

    def __enter__(self) -> "FakeResponse":
        return self

    def __exit__(self, *_exc: object) -> None:
        return None


def alpha_failure(field: str, message: str) -> str:
    with patch.object(base, "urlopen", return_value=FakeResponse({field: message})):
        with patch.object(base.time, "sleep"):
            try:
                base.request_json(
                    provider="alpha_vantage",
                    host=base.ALPHA_HOST,
                    path="/query",
                    params={"function": "NEWS_SENTIMENT", "tickers": "STM", "apikey": FAKE_KEY},
                    sleep_fn=lambda _seconds: None,
                )
            except base.CollectionError as exc:
                return str(exc)
    raise AssertionError("Alpha Vantage notice did not fail closed")


class AlphaNoticeClassificationTests(unittest.TestCase):
    def test_daily_limit_is_classified_without_echoing_the_key(self) -> None:
        message = (
            f"We have detected your API key as {FAKE_KEY} and our standard API rate limit "
            "is 25 requests per day. Please subscribe to any of the premium plans."
        )
        error = alpha_failure("Information", message)
        self.assertIn("provider field Information:class=daily_request_limit", error)
        self.assertNotIn(FAKE_KEY, error)
        self.assertNotIn("25 requests", error)

    def test_burst_limit_is_classified(self) -> None:
        message = (
            "Thank you for using Alpha Vantage! Please consider spreading out your free API "
            "requests more sparingly (1 request per second). You may subscribe to any of the premium plans."
        )
        self.assertIn("class=burst_rate_limit", alpha_failure("Information", message))

    def test_premium_endpoint_is_classified(self) -> None:
        message = "Thank you for using Alpha Vantage! This is a premium endpoint."
        self.assertIn("class=premium_only", alpha_failure("Information", message))

    def test_invalid_key_and_invalid_call_are_distinct(self) -> None:
        key_error = alpha_failure("Error Message", "the parameter apikey is invalid or missing.")
        call_error = alpha_failure("Error Message", "Invalid API call. Please retry or visit the documentation.")
        self.assertIn("provider field Error Message:class=invalid_api_key", key_error)
        self.assertIn("provider field Error Message:class=invalid_request", call_error)

    def test_unknown_notice_is_unclassified_and_still_not_retried(self) -> None:
        calls = []

        def fake_urlopen(*_args: object, **_kwargs: object) -> FakeResponse:
            calls.append(1)
            return FakeResponse({"Note": f"something new for {FAKE_KEY}"})

        with patch.object(base, "urlopen", side_effect=fake_urlopen):
            with self.assertRaises(base.CollectionError) as raised:
                base.request_json(
                    provider="alpha_vantage",
                    host=base.ALPHA_HOST,
                    path="/query",
                    params={"apikey": FAKE_KEY},
                    sleep_fn=lambda _seconds: None,
                )
        self.assertIn("provider field Note:class=unclassified", str(raised.exception))
        self.assertNotIn(FAKE_KEY, str(raised.exception))
        self.assertEqual(len(calls), 1)

    def test_non_string_notice_is_unclassified(self) -> None:
        self.assertEqual(base.classify_alpha_notice({"nested": "per day"}), "unclassified")
        self.assertEqual(base.classify_alpha_notice(None), "unclassified")


if __name__ == "__main__":
    unittest.main()
