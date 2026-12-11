from __future__ import annotations

import hashlib
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

import collect_raw_provider_evidence as base  # noqa: E402
import collect_r11_batch as collect  # noqa: E402
import fetch_yfinance_expectations_r11_batch as yfx_batch  # noqa: E402
import publish_r11_batch_handoff as handoff  # noqa: E402
import r11_batch  # noqa: E402
import r11_batch_checkpoint_store as store  # noqa: E402
import run_resumable_r11_batch as resume  # noqa: E402

BATCH5 = ["AAPL", "MU", "NVDA", "AMD", "AVGO", "INTC", "TSM", "ARM", "QCOM", "MRVL",
          "GFS", "TXN", "STM", "ON", "NXPI", "MCHP", "ADI", "MPWR", "LSCC", "AMBA"]
RUN_ENV = {
    "GITHUB_RUN_ID": "777",
    "GITHUB_RUN_ATTEMPT": "1",
    "GITHUB_SHA": "a" * 40,
    "GITHUB_EVENT_NAME": "workflow_dispatch",
    "PPI_MASSIVE_API_KEY": "massive-test-key",
    "PPI_MARKETDATA_TOKEN": "marketdata-test-token",
}


def copy_definitions(destination: Path) -> None:
    for relative in ("config/r11_batches", "contracts"):
        shutil.copytree(ROOT / relative, destination / relative)


class FakeProviders:
    """Deterministic provider stand-ins; no network is ever touched."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []
        self.clock = 1_700_000_000

    def request_json(self, *, provider, host, path, params, headers=None, **_):
        self.calls.append((provider, path))
        if provider == "massive":
            assert "apiKey" not in params and headers["Authorization"].startswith("Bearer ")
            payload = {"status": "OK", "results": [{"published_utc": "2026-12-10T12:00:00Z", "title": params["ticker"]}]}
        elif "/candles/" in path:
            payload = {"s": "ok", "t": [self.clock - 86400, self.clock], "c": [1.0, 2.0]}
        else:
            payload = {"s": "ok", "updated": [self.clock - 3600], "optionSymbol": ["X"]}
        raw = json.dumps(payload, sort_keys=True).encode()
        receipt = {
            "provider": provider, "host": host, "path": path, "attempt": 1, "http_status": 200,
            "request_started_at_utc": "2026-12-11T22:00:00Z", "response_received_at_utc": "2026-12-11T22:00:01Z",
            "response_bytes": len(raw), "response_sha256": hashlib.sha256(raw).hexdigest(),
        }
        if provider == "marketdata":
            receipt.update({"rate_limit_limit": 100, "rate_limit_remaining": 99, "rate_limit_consumed": 1,
                            "rate_limit_reset_epoch": 4_000_000_000})
        return payload, receipt

    def fetch(self, entity):
        self.calls.append(("yahoo", entity))
        payload = {"entity": entity, "yfinance_version": "1.5.1", "eps_trend": {}}
        raw = json.dumps(payload).encode()
        return payload, {
            "provider": "yahoo_finance_via_yfinance", "operation": "expectation_history", "entity": entity,
            "attempt": 1, "request_started_at_utc": "2026-12-11T22:00:00Z", "response_received_at_utc": "2026-12-11T22:00:02Z",
            "response_bytes": len(raw), "response_sha256": hashlib.sha256(raw).hexdigest(), "package_version": "1.5.1",
        }


class BatchDefinitionTests(unittest.TestCase):
    def test_batch_five_definition_is_frozen_and_derived(self) -> None:
        batch = r11_batch.load_batch(5)
        self.assertEqual(batch.tickers, BATCH5)
        self.assertEqual(batch.new_tickers, ["ADI", "MPWR", "LSCC", "AMBA"])
        self.assertEqual([tickers for _, tickers in batch.shards], [BATCH5[i:i + 4] for i in range(0, 20, 4)])
        self.assertEqual((batch.bundle_count, batch.path_count, batch.provider_request_count, batch.massive_request_count), (80, 82, 81, 20))
        self.assertEqual(batch.public_contract_id, "PPI-R11-PUBLIC-ACQUISITION-005-R2")
        self.assertEqual(batch.private_contract_id, "PPI-R11-BATCH-EVIDENCE-005-R2")
        self.assertEqual(batch.collector_release_id, "PPI-PUBLIC-COLLECTOR-005-R2")
        self.assertEqual(batch.confirmation, "COLLECT-R11-BATCH-5")
        self.assertIsNotNone(batch.request_id_pattern.fullmatch("r11-batch5-0123abcd"))
        self.assertIsNone(batch.request_id_pattern.fullmatch("r11-batch4-0123abcd"))
        self.assertEqual(batch.contract["workflow_path"], ".github/workflows/collect-r11-public-evidence.yml")

    def test_frozen_contract_pins_scope_and_licensing_bytes(self) -> None:
        contract = json.loads((ROOT / "contracts/PPI-R11-PUBLIC-ACQUISITION-005-R2.json").read_text())
        self.assertEqual(contract["scope_sha256"], hashlib.sha256((ROOT / "config/r11_batches/batch_005.json").read_bytes()).hexdigest())
        self.assertEqual(contract["licensing_sha256"], hashlib.sha256((ROOT / "config/r11_batches/licensing_batch_005.json").read_bytes()).hexdigest())
        self.assertEqual(contract["private_recognition_record_windows_hours"], {"primary": 168, "fallback": 720})

    def test_scope_edit_after_freeze_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_definitions(root)
            path = root / "config/r11_batches/batch_005.json"
            path.write_text(path.read_text() + " ")
            with self.assertRaisesRegex(r11_batch.BatchDefinitionError, "scope bytes differ"):
                r11_batch.load_batch(5, root)

    def test_reordered_or_substituted_tickers_fail_closed(self) -> None:
        for mutate in (
            lambda s: s["cumulative_tickers"].reverse(),
            lambda s: s["cumulative_tickers"].__setitem__(-1, "TSLA"),
            lambda s: s.__setitem__("authorized_actions", ["registry_append"]),
            lambda s: s.__setitem__("scoring_authorized", True),
        ):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                copy_definitions(root)
                path = root / "config/r11_batches/batch_005.json"
                scope = json.loads(path.read_text())
                mutate(scope)
                path.write_text(json.dumps(scope, indent=2) + "\n")
                with self.assertRaises(r11_batch.BatchDefinitionError):
                    r11_batch.load_batch(5, root)

    def test_unfrozen_contract_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            copy_definitions(root)
            path = root / "contracts/PPI-R11-PUBLIC-ACQUISITION-005-R2.json"
            contract = json.loads(path.read_text())
            contract["status"] = "draft"
            path.write_text(json.dumps(contract))
            with self.assertRaisesRegex(r11_batch.BatchDefinitionError, "not frozen"):
                r11_batch.load_batch(5, root)

    def test_completed_and_undefined_batches_are_not_served(self) -> None:
        for sequence in (1, 4, 21):
            with self.assertRaises(r11_batch.BatchDefinitionError):
                r11_batch.load_batch(sequence)
        with self.assertRaises(r11_batch.BatchDefinitionError):
            r11_batch.load_batch(6)  # no frozen batch-6 definition yet
        for text in ("5a", "-5", "", "05; rm"):
            with self.assertRaises(r11_batch.BatchDefinitionError):
                r11_batch.parse_sequence(text)

    def test_cli_rejects_wrong_confirmation_and_request_id(self) -> None:
        with self.assertRaises(r11_batch.BatchDefinitionError):
            r11_batch.main(["--batch", "5", "--confirmation", "COLLECT-R11-BATCH-4"])
        with self.assertRaises(r11_batch.BatchDefinitionError):
            r11_batch.main(["--batch", "5", "--request-id", "r11-batch4-0123abcd"])
        self.assertEqual(r11_batch.main(["--batch", "5", "--confirmation", "COLLECT-R11-BATCH-5", "--request-id", "r11-batch5-0123abcd"]), 0)

    def test_batch_four_frozen_files_are_untouched(self) -> None:
        for relative in ("config/r11_batch_004.json", "src/collect_raw_provider_evidence_batch4.py",
                         ".github/workflows/collect-r11-public-evidence-batch4.yml"):
            self.assertTrue((ROOT / relative).is_file(), relative)


class CollectionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.batch = r11_batch.load_batch(5)

    def collect(self, root: Path, providers: FakeProviders, request_id: str = "r11-batch5-0123abcd") -> dict:
        with patch.dict(os.environ, RUN_ENV):
            return collect.collect_sharded(
                self.batch, root / "package", request_id, root / "shard.json",
                request_json=providers.request_json, fetch=providers.fetch, sleep=lambda _: None,
            )

    def test_exact_package_and_ledger(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            providers = FakeProviders()
            receipt = self.collect(root, providers)
            self.assertEqual(receipt["provider_request_count"], 81)
            self.assertEqual(receipt["massive_request_count"], 20)
            self.assertEqual(receipt["batch_sequence"], 5)
            self.assertEqual(receipt["contract_id"], "PPI-R11-PUBLIC-ACQUISITION-005-R2")
            self.assertEqual(receipt["workflow_path"], r11_batch.WORKFLOW_PATH)
            self.assertEqual(len(providers.calls), 81)
            self.assertEqual(providers.calls[0], ("marketdata", "/v1/stocks/candles/D/QQQ/"))
            files = {p.relative_to(root / "package").as_posix() for p in (root / "package").rglob("*") if p.is_file()}
            self.assertEqual(files, self.batch.expected_paths())
            self.assertEqual(len(files), 82)
            manifest = json.loads((root / "package/cumulative-manifest.json").read_text())
            self.assertEqual(manifest["cumulative_tickers"], BATCH5)
            self.assertEqual(manifest["new_candidate_tickers"], ["ADI", "MPWR", "LSCC", "AMBA"])
            self.assertEqual(manifest["bundle_count"], 80)
            bundle = json.loads((root / "package/bundles/market_time_series/AMBA.json").read_text())
            self.assertEqual(bundle["batch_sequence"], 5)
            self.assertEqual(bundle["benchmark"], "QQQ")
            self.assertEqual(bundle["authorized_actions"], [])
            shard = json.loads((root / "shard.json").read_text())
            self.assertEqual([row["shard_id"] for row in shard["shards"]], [0, 1, 2, 3, 4])
            self.assertEqual(sum(row["provider_request_count"] for row in shard["shards"]) + 1, 81)
            self.assertFalse(any(b"massive-test-key" in p.read_bytes() or b"marketdata-test-token" in p.read_bytes()
                                 for p in root.rglob("*") if p.is_file()))

    def test_batch_four_request_id_is_refused_before_provider_calls(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            providers = FakeProviders()
            with self.assertRaises(base.CollectionError):
                self.collect(Path(tmp), providers, request_id="r11-batch4-0123abcd")
            self.assertEqual(providers.calls, [])

    def test_insufficient_marketdata_budget_fails_before_other_providers(self) -> None:
        providers = FakeProviders()
        original = providers.request_json

        def short_budget(**kwargs):
            payload, receipt = original(**kwargs)
            receipt["rate_limit_remaining"] = 39  # 40 ticker MarketData calls are required
            return payload, receipt

        providers.request_json = short_budget  # type: ignore[assignment]
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(base.CollectionError, "credit budget insufficient"):
                self.collect(Path(tmp), providers)
            self.assertEqual(len(providers.calls), 1)

    def test_handoff_archive_requires_exact_batch_inventory(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.collect(root, FakeProviders())
            sha1, size1 = handoff.deterministic_zip(self.batch, root / "package", root / "a.zip")
            sha2, _ = handoff.deterministic_zip(self.batch, root / "package", root / "b.zip")
            self.assertEqual(sha1, sha2)
            self.assertGreater(size1, 0)
            (root / "package/extra.json").write_text("{}")
            with self.assertRaises(Exception):
                handoff.package_paths(self.batch, root / "package")


class ResumeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.batch = r11_batch.load_batch(5)

    def test_request_keys_are_bounded_to_frozen_scope(self) -> None:
        self.assertEqual(resume.request_key(self.batch, "massive", "/v2/reference/news", {"ticker": "AMBA"}), ("AMBA", "independent_recognition"))
        self.assertEqual(resume.request_key(self.batch, "marketdata", "/v1/stocks/candles/D/QQQ/", {}), resume.BENCHMARK_KEY)
        with self.assertRaises(resume.ResumeError):
            resume.request_key(self.batch, "massive", "/v2/reference/news", {"ticker": "CRUS"})
        with self.assertRaises(resume.ResumeError):
            resume.request_key(self.batch, "alpha_vantage", "/query", {"tickers": "ADI"})
        self.assertEqual(len(resume.all_expected_keys(self.batch)), 81)

    def test_only_complete_prior_shards_are_reused_and_benchmark_is_refreshed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            providers = FakeProviders()
            session = resume.CheckpointSession(batch=self.batch, output=root / "cp.json", run_id=777, attempt=1,
                                               head_sha="a" * 40, started="2026-12-11T22:00:00Z", prior_attempt=None,
                                               reusable={}, reused_shards=[])
            for ticker in BATCH5[:6]:  # shard 0 complete, shard 1 partial
                for category in r11_batch.CATEGORIES:
                    session.record((ticker, category), {"x": 1}, {"response_sha256": "b" * 64})
            session.record(resume.BENCHMARK_KEY, {"s": "ok"}, {"response_sha256": "c" * 64})
            value = json.loads((root / "cp.json").read_text())
            prior, _, reusable, shards = resume.validate_checkpoint(value, self.batch, current_run_id=777, current_attempt=2,
                                                                    current_head_sha="a" * 40)
            self.assertEqual(prior, 1)
            self.assertEqual(shards, [0])
            self.assertNotIn(resume.BENCHMARK_KEY, reusable)
            self.assertEqual(len(reusable), 16)
            del providers

    def test_checkpoint_from_another_batch_or_head_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            resume.CheckpointSession(batch=self.batch, output=root / "cp.json", run_id=777, attempt=1,
                                     head_sha="a" * 40, started="2026-12-11T22:00:00Z", prior_attempt=None,
                                     reusable={}, reused_shards=[])
            value = json.loads((root / "cp.json").read_text())
            with self.assertRaises(resume.ResumeError):
                resume.validate_checkpoint(value, self.batch, current_run_id=777, current_attempt=2, current_head_sha="b" * 40)
            tampered = dict(value, batch_sequence=4)
            tampered["checkpoint_sha256"] = resume.checkpoint_digest(tampered)
            with self.assertRaisesRegex(resume.ResumeError, "batch mismatch"):
                resume.validate_checkpoint(tampered, self.batch, current_run_id=777, current_attempt=2, current_head_sha="a" * 40)

    def test_end_to_end_runner_with_fake_providers(self) -> None:
        providers = FakeProviders()
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, RUN_ENV), \
                patch.object(base, "request_json", providers.request_json), \
                patch.object(collect, "fetch_expectations", lambda batch, entity: providers.fetch(entity)), \
                patch.object(base.time, "sleep", lambda _: None):
            root = Path(tmp)
            code = resume.main(["--batch", "5", "--output-root", str(root / "out"), "--request-id", "r11-batch5-0123abcd",
                                "--failure-output", str(root / "fail.json"), "--shard-receipt-output", str(root / "shard.json"),
                                "--checkpoint-output", str(root / "cp.json")])
            self.assertEqual(code, 0)
            shard = json.loads((root / "shard.json").read_text())
            self.assertEqual(shard["provider_calls_this_attempt"], 81)
            self.assertEqual(shard["recomputed_shards"], [0, 1, 2, 3, 4])
            self.assertIsNone(shard["resumed_from_attempt"])


class HelperTests(unittest.TestCase):
    def test_checkpoint_namespace_is_per_batch(self) -> None:
        store.configure(5)
        digest, tag = "a" * 64, "b" * 64
        self.assertIsNotNone(store.ASSET_RE.fullmatch(f"ppi-r11-batch5-checkpoint-1-2-{digest}-{tag}.json"))
        self.assertIsNone(store.ASSET_RE.fullmatch(f"ppi-r11-batch4-checkpoint-1-2-{digest}-{tag}.json"))
        self.assertEqual(store.release_tag(9), "ppi-r11-batch5-checkpoints-9")
        self.assertNotEqual(store.checkpoint_auth_tag(b"x", "k"), "")

    def test_yahoo_wrapper_refuses_entities_outside_frozen_scope(self) -> None:
        with self.assertRaises(SystemExit):
            yfx_batch.main(["--batch", "5", "--entity", "CRUS"])
        with self.assertRaises(SystemExit):
            yfx_batch.main(["--entity", "ADI"])

    def test_generic_workflow_shape(self) -> None:
        text = (ROOT / ".github/workflows/collect-r11-public-evidence.yml").read_text()
        self.assertIn("    environment: r11-public-acquisition-protected", text)
        self.assertIn('python src/r11_batch.py --batch "$BATCH" --confirmation "$CONFIRMATION" --request-id "$REQUEST_ID"', text)
        self.assertLess(text.index("Validate frozen batch definition"), text.index("Verify protected environment"))
        self.assertLess(text.index("Validate exact public boundary"), text.index("Collect or reuse verified"))
        self.assertIn("python src/run_resumable_r11_batch.py", text)
        self.assertIn("actions/attest@", text)
        self.assertNotIn("contents: write", text)
        self.assertNotIn("batch4.py", text.replace("publish_private_handoff_batch4.py", ""))
        worker = (ROOT / "deployment-protection/r11-worker/worker.mjs").read_text()
        self.assertIn('".github/workflows/collect-r11-public-evidence.yml"', worker)
        self.assertFalse((ROOT / ".github/workflows/collect-r11-public-evidence-batch.yml").exists())
        archived = (ROOT / "archive/workflows/collect-r11-public-evidence-batch3.yml").read_text()
        self.assertIn("src/run_resumable_r2.py", archived)
        self.assertNotIn("src/run_resumable_r2.py", text)

    def test_r2_supersedes_r1_with_only_workflow_path_and_ids_changed(self) -> None:
        r1 = json.loads((ROOT / "contracts/PPI-R11-PUBLIC-ACQUISITION-005-R1.json").read_text())
        r2 = json.loads((ROOT / "contracts/PPI-R11-PUBLIC-ACQUISITION-005-R2.json").read_text())
        self.assertEqual(r2["supersedes"], r1["contract_id"])
        changed = {k for k in set(r1) | set(r2) if r1.get(k) != r2.get(k)}
        self.assertEqual(changed, {"contract_id", "supersedes", "revision_reason", "private_contract_id", "collector_release_id",
                                   "collector_release_contract_path", "workflow_path", "scope_sha256", "licensing_sha256"})
        c1 = json.loads((ROOT / "contracts/PPI-PUBLIC-COLLECTOR-005-R1.json").read_text())
        c2 = json.loads((ROOT / "contracts/PPI-PUBLIC-COLLECTOR-005-R2.json").read_text())
        self.assertEqual({k for k in set(c1) | set(c2) if c1.get(k) != c2.get(k)}, {"contract_id", "supersedes", "public_contract_id", "source_binding"})
        b1, b2 = dict(c1["source_binding"]), dict(c2["source_binding"])
        self.assertEqual(b2.pop("workflow_path"), ".github/workflows/collect-r11-public-evidence.yml")
        b1.pop("workflow_path")
        self.assertEqual(b1, b2)


if __name__ == "__main__":
    unittest.main()
