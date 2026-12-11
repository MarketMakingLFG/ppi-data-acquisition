from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from email.message import Message
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import collect_raw_provider_evidence as base  # noqa: E402
import collect_raw_provider_evidence_batch4 as batch4  # noqa: E402
import run_resumable_batch4 as resume4  # noqa: E402

FAKE_MASSIVE_KEY = "massive-test-key-0123456789"
FAKE_MARKETDATA_TOKEN = "marketdata-test-token-0123456789"


class FakeResponse:
    def __init__(self, payload: dict, headers: Message | None = None) -> None:
        self.status = 200
        self.headers = headers or Message()
        self._raw = json.dumps(payload).encode("utf-8")

    def read(self, _limit: int) -> bytes:
        return self._raw

    def getcode(self) -> int:
        return self.status

    def __enter__(self) -> "FakeResponse":
        return self

    def __exit__(self, *_exc: object) -> None:
        return None


def massive_news(ticker: str) -> dict:
    return {
        "status": "OK",
        "count": 2,
        "results": [
            {
                "id": f"{ticker}-1",
                "title": f"{ticker} headline one",
                "article_url": f"https://news.example.com/{ticker}/1",
                "published_utc": "2026-12-10T14:05:00Z",
                "publisher": {"name": "Example News", "homepage_url": "https://news.example.com/"},
                "tickers": [ticker],
                "insights": [{"ticker": ticker, "sentiment": "positive", "sentiment_reasoning": "fixture"}],
            },
            {
                "id": f"{ticker}-2",
                "title": f"{ticker} headline two",
                "article_url": f"https://wire.example.org/{ticker}/2",
                "published_utc": "2026-12-09T09:30:00Z",
                "publisher": {"name": "Example Wire", "homepage_url": "https://wire.example.org/"},
                "tickers": [ticker, "QQQ"],
                "insights": [{"ticker": ticker, "sentiment": "neutral", "sentiment_reasoning": "fixture"}],
            },
        ],
    }


def receipt_for(provider: str, path: str, **extra: object) -> dict:
    return {
        "provider": provider,
        "host": "fixture",
        "path": path,
        "attempt": 1,
        "http_status": 200,
        "request_started_at_utc": "2026-12-11T00:00:00Z",
        "response_received_at_utc": "2026-12-11T00:00:01Z",
        "response_bytes": 10,
        "response_sha256": "c" * 64,
        **extra,
    }


class MassiveRequestTests(unittest.TestCase):
    def request(self, payload: dict) -> tuple[dict, dict, list]:
        captured = []

        def fake_urlopen(request, timeout):  # noqa: ANN001
            captured.append(request)
            return FakeResponse(payload)

        with patch.object(base, "urlopen", side_effect=fake_urlopen):
            result, receipt = base.request_json(
                provider="massive",
                host=base.MASSIVE_HOST,
                path=batch4.RECOGNITION_PATH,
                params={"ticker": "STM", "order": "desc", "sort": "published_utc", "limit": 50},
                headers={"Authorization": f"Bearer {FAKE_MASSIVE_KEY}"},
                sleep_fn=lambda _seconds: None,
            )
        return result, receipt, captured

    def test_key_travels_in_header_and_never_in_url(self) -> None:
        _, receipt, captured = self.request(massive_news("STM"))
        self.assertEqual(len(captured), 1)
        url = captured[0].full_url
        self.assertTrue(url.startswith("https://api.massive.com/v2/reference/news?"))
        self.assertIn("ticker=STM", url)
        self.assertNotIn(FAKE_MASSIVE_KEY, url)
        self.assertNotIn("apiKey", url)
        self.assertEqual(captured[0].get_header("Authorization"), f"Bearer {FAKE_MASSIVE_KEY}")
        self.assertNotIn(FAKE_MASSIVE_KEY, json.dumps(receipt))
        self.assertEqual(receipt["provider"], "massive")
        self.assertEqual(receipt["path"], "/v2/reference/news")

    def test_error_status_fails_closed_without_echoing_message(self) -> None:
        with self.assertRaises(base.CollectionError) as raised:
            self.request({"status": "ERROR", "error": f"Unknown API Key {FAKE_MASSIVE_KEY}"})
        self.assertIn("Massive returned status 'ERROR'", str(raised.exception))
        self.assertNotIn(FAKE_MASSIVE_KEY, str(raised.exception))

    def test_missing_results_fails_closed(self) -> None:
        with self.assertRaises(base.CollectionError) as raised:
            self.request({"status": "OK"})
        self.assertIn("missing results", str(raised.exception))

    def test_rate_limit_retry_waits_for_a_full_slot(self) -> None:
        sleeps: list[float] = []
        calls = []

        def fake_urlopen(request, timeout):  # noqa: ANN001
            calls.append(1)
            if len(calls) == 1:
                raise HTTPError(request.full_url, 429, "Too Many Requests", Message(), None)
            return FakeResponse(massive_news("ON"))

        with patch.object(base, "urlopen", side_effect=fake_urlopen):
            payload, _ = base.request_json(
                provider="massive",
                host=base.MASSIVE_HOST,
                path=batch4.RECOGNITION_PATH,
                params={"ticker": "ON"},
                headers={"Authorization": f"Bearer {FAKE_MASSIVE_KEY}"},
                sleep_fn=sleeps.append,
            )
        self.assertEqual(payload["status"], "OK")
        self.assertEqual(len(calls), 2)
        self.assertGreaterEqual(sleeps[0], base.MASSIVE_RATE_LIMIT_RETRY_SECONDS)

    def test_shared_key_rate_limit_waits_grow_and_stop_after_six_attempts(self) -> None:
        sleeps: list[float] = []
        calls = []

        def fake_urlopen(request, timeout):  # noqa: ANN001
            calls.append(1)
            raise HTTPError(request.full_url, 429, "Too Many Requests", Message(), None)

        with patch.object(base, "urlopen", side_effect=fake_urlopen):
            with self.assertRaises(base.CollectionError) as raised:
                base.request_json(
                    provider="massive",
                    host=base.MASSIVE_HOST,
                    path=batch4.RECOGNITION_PATH,
                    params={"ticker": "ON"},
                    headers={"Authorization": f"Bearer {FAKE_MASSIVE_KEY}"},
                    sleep_fn=sleeps.append,
                )
        self.assertEqual(len(calls), base.MASSIVE_MAX_ATTEMPTS)
        self.assertEqual(sleeps, [13.0, 26.0, 39.0, 52.0, 65.0])
        self.assertIn("attempt=6:HTTPError", str(raised.exception))
        self.assertNotIn(FAKE_MASSIVE_KEY, str(raised.exception))

    def test_other_providers_keep_three_attempts(self) -> None:
        calls = []

        def fake_urlopen(request, timeout):  # noqa: ANN001
            calls.append(1)
            raise HTTPError(request.full_url, 503, "Unavailable", Message(), None)

        with patch.object(base, "urlopen", side_effect=fake_urlopen):
            with self.assertRaises(base.CollectionError):
                base.request_json(
                    provider="marketdata",
                    host=base.MARKETDATA_HOST,
                    path="/v1/stocks/candles/D/ON/",
                    params={},
                    sleep_fn=lambda _seconds: None,
                )
        self.assertEqual(len(calls), base.MAX_ATTEMPTS)

    def test_unauthorized_is_not_retried(self) -> None:
        calls = []

        def fake_urlopen(request, timeout):  # noqa: ANN001
            calls.append(1)
            raise HTTPError(request.full_url, 403, "Forbidden", Message(), None)

        with patch.object(base, "urlopen", side_effect=fake_urlopen):
            with self.assertRaises(base.CollectionError) as raised:
                base.request_json(
                    provider="massive",
                    host=base.MASSIVE_HOST,
                    path=batch4.RECOGNITION_PATH,
                    params={"ticker": "ON"},
                    headers={"Authorization": f"Bearer {FAKE_MASSIVE_KEY}"},
                    sleep_fn=lambda _seconds: None,
                )
        self.assertEqual(len(calls), 1)
        self.assertNotIn(FAKE_MASSIVE_KEY, str(raised.exception))

    def test_event_time_uses_newest_massive_article(self) -> None:
        self.assertEqual(
            base.provider_event_time("independent_recognition", massive_news("NXPI"), "2026-12-11T00:00:01Z"),
            "2026-12-10T14:05:00Z",
        )
        self.assertEqual(
            base.provider_event_time("independent_recognition", {"status": "OK", "results": []}, "2026-12-11T00:00:01Z"),
            "2026-12-11T00:00:01Z",
        )
        alpha = {"feed": [{"time_published": "20261209T101500"}]}
        self.assertEqual(
            base.provider_event_time("independent_recognition", alpha, "2026-12-11T00:00:01Z"),
            "2026-12-09T10:15:00Z",
        )

    def test_resume_key_accepts_only_exact_massive_news_path(self) -> None:
        self.assertEqual(
            resume4.request_key("massive", "/v2/reference/news", {"ticker": "MCHP"}),
            ("MCHP", "independent_recognition"),
        )
        with self.assertRaises(resume4.ResumeError):
            resume4.request_key("massive", "/v3/reference/tickers", {"ticker": "MCHP"})


class ShardedCollectionTests(unittest.TestCase):
    def test_sharded_collection_records_sixteen_massive_operations(self) -> None:
        scope = json.loads((ROOT / "config/r11_batch_004.json").read_text(encoding="utf-8"))
        calls: list[tuple[str, str, dict, dict]] = []
        sleeps: list[float] = []
        candle_times = [1765411200 + 86400 * day for day in range(5)]

        def fake_request_json(*, provider, host, path, params, headers=None, sleep_fn=None):  # noqa: ANN001
            calls.append((provider, path, dict(params), dict(headers or {})))
            if provider == "massive":
                return massive_news(params["ticker"]), receipt_for("massive", path)
            if path.startswith("/v1/stocks/candles/D/"):
                extra = {}
                if path.rstrip("/").endswith("QQQ"):
                    extra = {
                        "rate_limit_limit": 100,
                        "rate_limit_remaining": 90,
                        "rate_limit_consumed": 1,
                        "rate_limit_reset_epoch": int(time.time()) + 3600,
                    }
                return {"s": "ok", "t": candle_times, "c": [1, 2, 3, 4, 5]}, receipt_for("marketdata", path, **extra)
            if path.startswith("/v1/options/chain/"):
                return {"s": "ok", "updated": [candle_times[-1]]}, receipt_for("marketdata", path)
            raise AssertionError(f"unexpected provider call {provider} {path}")

        def fake_yfinance(entity: str):  # noqa: ANN202
            return {"entity": entity}, receipt_for("yahoo_finance_via_yfinance", "yfinance", operation="expectation_history", entity=entity)

        env = {"PPI_MASSIVE_API_KEY": FAKE_MASSIVE_KEY, "PPI_MARKETDATA_TOKEN": FAKE_MARKETDATA_TOKEN}
        with tempfile.TemporaryDirectory() as tmp, \
                patch.dict(os.environ, env, clear=False), \
                patch.object(base, "request_json", side_effect=fake_request_json), \
                patch.object(base, "fetch_yfinance_expectations", side_effect=fake_yfinance), \
                patch.object(base.time, "sleep", side_effect=sleeps.append):
            output = Path(tmp) / "package"
            receipt = batch4.collect_sharded(scope, output, "", Path(tmp) / "shards.json")
            manifest = json.loads((output / "cumulative-manifest.json").read_text(encoding="utf-8"))
            bundle = json.loads((output / "bundles/independent_recognition/STM.json").read_text(encoding="utf-8"))
            package_text = "".join(path.read_text(encoding="utf-8") for path in output.rglob("*.json"))

        massive_calls = [call for call in calls if call[0] == "massive"]
        self.assertEqual(len(massive_calls), 16)
        self.assertEqual([call[2]["ticker"] for call in massive_calls], scope["cumulative_tickers"])
        for _, path, params, headers in massive_calls:
            self.assertEqual(path, "/v2/reference/news")
            self.assertEqual(params, {"ticker": params["ticker"], "order": "desc", "sort": "published_utc", "limit": 50})
            self.assertEqual(headers, {"Authorization": f"Bearer {FAKE_MASSIVE_KEY}"})
        self.assertEqual(sleeps, [base.MASSIVE_MIN_INTERVAL_SECONDS] * 15)
        self.assertEqual(receipt["contract_id"], "PPI-R11-PUBLIC-ACQUISITION-004-R3")
        self.assertEqual(receipt["massive_request_count"], 16)
        self.assertEqual(receipt["provider_request_count"], 65)
        self.assertNotIn("alpha_vantage_request_count", receipt)
        self.assertEqual(manifest["massive_request_count"], 16)
        self.assertEqual(bundle["provider_receipt"]["operation"], "ticker_news")
        self.assertEqual(bundle["provider_event_at_utc"], "2026-12-10T14:05:00Z")
        self.assertNotIn(FAKE_MASSIVE_KEY, package_text)
        self.assertNotIn(FAKE_MARKETDATA_TOKEN, package_text)

    def test_missing_massive_key_fails_before_any_provider_call(self) -> None:
        scope = json.loads((ROOT / "config/r11_batch_004.json").read_text(encoding="utf-8"))
        env = {"PPI_MASSIVE_API_KEY": "", "PPI_MARKETDATA_TOKEN": FAKE_MARKETDATA_TOKEN}
        with tempfile.TemporaryDirectory() as tmp, \
                patch.dict(os.environ, env, clear=False), \
                patch.object(base, "request_json", side_effect=AssertionError("no provider call expected")):
            with self.assertRaises(base.CollectionError) as raised:
                batch4.collect_sharded(scope, Path(tmp) / "package", "", Path(tmp) / "shards.json")
        self.assertIn("PPI_MASSIVE_API_KEY is missing", str(raised.exception))


class WorkflowAndContractTests(unittest.TestCase):
    def test_workflow_binds_massive_key_and_drops_alpha_vantage(self) -> None:
        text = (ROOT / ".github/workflows/collect-r11-public-evidence-batch4.yml").read_text(encoding="utf-8")
        self.assertNotIn("ALPHA_VANTAGE", text)
        self.assertEqual(text.count("PPI_MASSIVE_API_KEY: ${{ secrets.POLYGON_API_KEY }}"), 4)
        self.assertNotIn("secrets.PPI_MASSIVE_API_KEY", text)
        self.assertIn('test "${#PPI_MASSIVE_API_KEY}" -ge 8', text)

    def test_job_log_scanner_checks_the_massive_key(self) -> None:
        completed = subprocess.run(
            [sys.executable, "-c", "import scan_job_log_batch4, scan_job_log; print(','.join(scan_job_log.SECRET_ENV))"],
            cwd=ROOT / "src",
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertEqual(completed.stdout.strip(), "PPI_MASSIVE_API_KEY,PPI_MARKETDATA_TOKEN,PPI_PRIVATE_HANDOFF_TOKEN")

    def test_r3_changes_only_contract_identity_and_private_binding(self) -> None:
        identity = {
            "contract_id", "supersedes", "revision_reason", "private_contract_id", "collector_release_id",
            "collector_release_contract_path", "private_recognition_record_windows_hours", "private_shadow_policy_id",
        }
        r2 = json.loads((ROOT / "contracts/PPI-R11-PUBLIC-ACQUISITION-004-R2.json").read_text(encoding="utf-8"))
        r3 = json.loads((ROOT / "contracts/PPI-R11-PUBLIC-ACQUISITION-004-R3.json").read_text(encoding="utf-8"))
        self.assertEqual({k: v for k, v in r2.items() if k not in identity}, {k: v for k, v in r3.items() if k not in identity})
        self.assertEqual(r3["private_recognition_record_windows_hours"], {"primary": 168, "fallback": 720})
        self.assertEqual(r3["private_shadow_policy_id"], "PPI-R11-SHADOW-POLICY-002")
        self.assertEqual(r3["maximum_input_age_hours"], 168)
        c2 = json.loads((ROOT / "contracts/PPI-PUBLIC-COLLECTOR-004-R2.json").read_text(encoding="utf-8"))
        c3 = json.loads((ROOT / "contracts/PPI-PUBLIC-COLLECTOR-004-R3.json").read_text(encoding="utf-8"))
        self.assertEqual(
            {k: v for k, v in c2.items() if k not in {"contract_id", "supersedes"}},
            {k: v for k, v in c3.items() if k not in {"contract_id", "supersedes"}},
        )

    def test_r1_records_are_kept_and_superseded(self) -> None:
        for name in ("PPI-R11-PUBLIC-ACQUISITION-004", "PPI-PUBLIC-COLLECTOR-004"):
            r1 = json.loads((ROOT / f"contracts/{name}-R1.json").read_text(encoding="utf-8"))
            r2 = json.loads((ROOT / f"contracts/{name}-R2.json").read_text(encoding="utf-8"))
            self.assertEqual(r1["contract_id"], f"{name}-R1")
            self.assertEqual(r2["contract_id"], f"{name}-R2")
            self.assertEqual(r2["supersedes"], f"{name}-R1")
            self.assertEqual(r2["authorized_actions"], [])
        for name in ("PPI-R11-PUBLIC-ACQUISITION-004", "PPI-PUBLIC-COLLECTOR-004"):
            r2 = json.loads((ROOT / f"contracts/{name}-R2.json").read_text(encoding="utf-8"))
            r3 = json.loads((ROOT / f"contracts/{name}-R3.json").read_text(encoding="utf-8"))
            self.assertEqual(r3["contract_id"], f"{name}-R3")
            self.assertEqual(r3["supersedes"], f"{name}-R2")
            self.assertEqual(r3["authorized_actions"], [])
        acquisition = json.loads((ROOT / "contracts/PPI-R11-PUBLIC-ACQUISITION-004-R3.json").read_text(encoding="utf-8"))
        self.assertEqual(acquisition["massive_request"]["credential_transport"], "authorization_bearer_header")
        self.assertEqual(acquisition["massive_request"]["credential_secret"], "POLYGON_API_KEY")
        self.assertEqual(acquisition["massive_request"]["rate_limit_retry"]["maximum_attempts"], base.MASSIVE_MAX_ATTEMPTS)
        self.assertEqual(acquisition["maximum_input_age_hours"], 168)
        for field in (
            "private_dispatch_authorized", "scoring_authorized", "registry_mutation_authorized",
            "production_authorized", "publication_authorized", "trading_authorized", "r12_authorized",
        ):
            self.assertIs(acquisition[field], False)


if __name__ == "__main__":
    unittest.main()
