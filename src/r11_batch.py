#!/usr/bin/env python3
"""Frozen per-batch definition for the batch-parameterized R11 public pipeline.

Batches 5 onward share one collector, one resumable runner, one handoff
publisher, one checkpoint store and one protected workflow. What differs per
batch lives in three frozen files:

* ``config/r11_batches/batch_NNN.json`` (scope: tickers, shards, counts);
* ``contracts/PPI-R11-PUBLIC-ACQUISITION-NNN-RK.json`` (public contract);
* ``contracts/PPI-PUBLIC-COLLECTOR-NNN-RK.json`` (collector release contract).

The public contract pins the SHA-256 of the scope and licensing files, so a
scope edit after the contract is frozen fails closed. Every count is derived
from the ticker list and must equal the frozen value; nothing is trusted only
because a config file says so. Batches 1-4 keep their own frozen pipelines.
"""
from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
PUBLIC_REPOSITORY = "MarketMakingLFG/ppi-data-acquisition"
PUBLIC_REPOSITORY_ID = 1312286476
PRIVATE_REPOSITORY = "musksuman3/ai-signal-engine"
PRIVATE_REPOSITORY_ID = 1290626648
WORKFLOW_PATH = ".github/workflows/collect-r11-public-evidence-batch.yml"
QUEUE_RECEIPT_SHA256 = "afd074a959c2c612f6dd5f6c91ed66ce2346144167c73b4d21999005e9a049b3"
CATEGORIES = (
    "expectation_history",
    "independent_recognition",
    "market_time_series",
    "specialized_contract_data",
)
CATEGORY_PROVIDERS = {
    "expectation_history": "yahoo_finance_via_yfinance:1.5.1",
    "independent_recognition": "massive:ticker_news",
    "market_time_series": "marketdata:daily_candles",
    "specialized_contract_data": "marketdata:option_chain",
}
YFINANCE_VERSION = "1.5.1"
BENCHMARK = "QQQ"
TICKERS_PER_BATCH = 4
FIRST_GENERIC_BATCH = 5
LAST_BATCH = 20
TICKER_RE = re.compile(r"^[A-Z][A-Z0-9.\-]{0,9}$")
FALSE_AUTHORITY_FIELDS = (
    "private_dispatch_authorized",
    "scoring_authorized",
    "registry_mutation_authorized",
    "production_authorized",
    "publication_authorized",
    "trading_authorized",
    "r12_authorized",
)


class BatchDefinitionError(ValueError):
    pass


def require(condition: bool, message: str) -> None:
    if not condition:
        raise BatchDefinitionError(message)


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def read_object(path: Path) -> tuple[dict[str, Any], bytes]:
    require(path.is_file() and not path.is_symlink(), f"frozen batch file missing or unsafe: {path.name}")
    raw = path.read_bytes()
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BatchDefinitionError(f"frozen batch file is not valid JSON: {path.name}") from exc
    require(isinstance(value, dict), f"frozen batch file must be an object: {path.name}")
    return value, raw


def scope_path(sequence: int, root: Path = ROOT) -> Path:
    return root / "config" / "r11_batches" / f"batch_{sequence:03d}.json"


@dataclass(frozen=True)
class Batch:
    sequence: int
    scope: dict[str, Any]
    scope_path: str
    scope_sha256: str
    contract: dict[str, Any]
    contract_path: str
    contract_sha256: str
    collector: dict[str, Any]
    collector_path: str
    licensing_path: str
    licensing_sha256: str

    @property
    def public_contract_id(self) -> str:
        return str(self.scope["contract_id"])

    @property
    def private_contract_id(self) -> str:
        return str(self.scope["private_contract_id"])

    @property
    def collector_release_id(self) -> str:
        return str(self.scope["collector_release_id"])

    @property
    def tickers(self) -> list[str]:
        return list(self.scope["cumulative_tickers"])

    @property
    def new_tickers(self) -> list[str]:
        return list(self.scope["new_candidate_tickers"])

    @property
    def shards(self) -> list[tuple[int, list[str]]]:
        return [(int(row["shard_id"]), list(row["tickers"])) for row in self.scope["shards"]]

    @property
    def ticker_count(self) -> int:
        return len(self.scope["cumulative_tickers"])

    @property
    def bundle_count(self) -> int:
        return len(CATEGORIES) * self.ticker_count

    @property
    def path_count(self) -> int:
        return self.bundle_count + 2

    @property
    def provider_request_count(self) -> int:
        return self.bundle_count + 1

    @property
    def massive_request_count(self) -> int:
        return self.ticker_count

    @property
    def marketdata_ticker_request_count(self) -> int:
        return 2 * self.ticker_count

    @property
    def slug(self) -> str:
        return f"batch{self.sequence}"

    @property
    def confirmation(self) -> str:
        return f"COLLECT-R11-BATCH-{self.sequence}"

    @property
    def request_id_pattern(self) -> re.Pattern[str]:
        return re.compile(rf"^r11-batch{self.sequence}-[0-9a-f]{{8}}$")

    def expected_paths(self) -> set[str]:
        return {
            *(f"bundles/{category}/{ticker}.json" for category in CATEGORIES for ticker in self.tickers),
            "cumulative-manifest.json",
            "collection-receipt.json",
        }


def _validate_scope(scope: dict[str, Any], sequence: int) -> None:
    require(scope.get("schema_version") == "1.0.0", "scope schema mismatch")
    require(scope.get("repository") == PUBLIC_REPOSITORY, "scope repository mismatch")
    require(scope.get("repository_id") == PUBLIC_REPOSITORY_ID, "scope repository ID mismatch")
    require(scope.get("batch_sequence") == sequence, "scope batch sequence mismatch")
    suffix = f"{sequence:03d}-R"
    for field, prefix in (
        ("contract_id", "PPI-R11-PUBLIC-ACQUISITION-"),
        ("private_contract_id", "PPI-R11-BATCH-EVIDENCE-"),
        ("collector_release_id", "PPI-PUBLIC-COLLECTOR-"),
    ):
        value = scope.get(field)
        require(isinstance(value, str) and re.fullmatch(re.escape(prefix + suffix) + r"[1-9][0-9]?", value) is not None,
                f"scope {field} is not a batch-{sequence} revision")
    require(scope.get("queue_receipt_sha256") == QUEUE_RECEIPT_SHA256, "scope queue receipt mismatch")
    tickers = scope.get("cumulative_tickers")
    require(isinstance(tickers, list) and all(isinstance(t, str) and TICKER_RE.fullmatch(t) for t in tickers), "scope tickers invalid")
    require(len(tickers) == TICKERS_PER_BATCH * sequence, "scope cumulative ticker count mismatch")
    require(len(set(tickers)) == len(tickers), "scope tickers are duplicated")
    require(scope.get("new_candidate_tickers") == tickers[-TICKERS_PER_BATCH:], "scope new tickers are not the last queue batch")
    require(scope.get("categories") == list(CATEGORIES), "scope categories mismatch")
    shards = scope.get("shards")
    expected_shards = [
        {"shard_id": index, "tickers": tickers[TICKERS_PER_BATCH * index: TICKERS_PER_BATCH * (index + 1)]}
        for index in range(sequence)
    ]
    require(shards == expected_shards, "scope shard partition drift")
    count = len(tickers)
    require(scope.get("expected_massive_request_count") == count, "scope Massive count mismatch")
    require(scope.get("expected_bundle_count") == 4 * count, "scope bundle count mismatch")
    require(scope.get("expected_path_count") == 4 * count + 2, "scope path count mismatch")
    require(scope.get("expected_provider_request_count") == 4 * count + 1, "scope provider count mismatch")
    require(scope.get("expectation_provider") == "yahoo_finance_via_yfinance", "scope expectation provider mismatch")
    require(scope.get("pinned_yfinance_version") == YFINANCE_VERSION, "scope yfinance version mismatch")
    require(scope.get("recognition_provider") == "massive:ticker_news", "scope recognition provider mismatch")
    require(scope.get("benchmark") == BENCHMARK, "scope benchmark mismatch")
    require(scope.get("maximum_input_age_hours") == 168, "scope freshness mismatch")
    require(scope.get("licensing_path") == f"config/r11_batches/licensing_batch_{sequence:03d}.json", "scope licensing path mismatch")
    require(scope.get("collection_only") is True, "scope must be collection-only")
    require(scope.get("public_raw_storage_authorized") is False, "scope authorizes public raw storage")
    require(scope.get("private_release_handoff_required") is True, "scope must require private handoff")
    for field in FALSE_AUTHORITY_FIELDS:
        require(scope.get(field) is False, f"scope authority must remain false: {field}")
    require(scope.get("authorized_actions") == [], "scope grants downstream authority")


def _validate_licensing(value: dict[str, Any], scope: dict[str, Any]) -> None:
    count = len(scope["cumulative_tickers"])
    require(value.get("status") == "frozen", "licensing dispositions are not frozen")
    require(value.get("contract_id") == scope["contract_id"], "licensing contract binding mismatch")
    require(value.get("public_raw_artifact_policy") == "public_storage_prohibited", "licensing permits public raw storage")
    require(value.get("private_handoff_repository") == PRIVATE_REPOSITORY, "licensing handoff repository mismatch")
    require(value.get("private_handoff_repository_id") == PRIVATE_REPOSITORY_ID, "licensing handoff repository ID mismatch")
    expected = {
        ("yahoo_finance_via_yfinance", "expectation_history"): count,
        ("massive", "ticker_news"): count,
        ("marketdata", "daily_candles"): count + 1,
        ("marketdata", "option_chain"): count,
    }
    rows = value.get("dispositions")
    require(isinstance(rows, list) and len(rows) == len(expected), "licensing disposition set mismatch")
    for row in rows:
        key = (row.get("provider"), row.get("operation"))
        require(key in expected, f"unexpected licensing disposition: {key}")
        require(row.get("maximum_batch_requests") == expected[key], f"licensing request bound mismatch: {key}")
        require(row.get("disposition") == "private_repository_handoff", f"licensing disposition mismatch: {key}")
        require(row.get("public_retention") == "hash_and_metadata_only", f"licensing retention mismatch: {key}")
    require(value.get("expected_provider_request_count") == 4 * count + 1, "licensing provider count mismatch")
    require(value.get("failure_behavior") == "fail_closed", "licensing must fail closed")
    require(value.get("authorized_actions") == [], "licensing grants downstream authority")


def _validate_contract(contract: dict[str, Any], scope: dict[str, Any], *, scope_rel: str, scope_sha: str,
                       licensing_sha: str) -> None:
    count = len(scope["cumulative_tickers"])
    require(contract.get("schema_version") == "1.0.0", "public contract schema mismatch")
    require(contract.get("status") == "frozen", "public contract is not frozen")
    require(contract.get("contract_id") == scope["contract_id"], "public contract ID mismatch")
    require(contract.get("private_contract_id") == scope["private_contract_id"], "public contract private binding mismatch")
    require(contract.get("collector_release_id") == scope["collector_release_id"], "public contract collector binding mismatch")
    require(contract.get("collector_release_contract_path") == f"contracts/{scope['collector_release_id']}.json", "collector contract path mismatch")
    require(contract.get("repository") == PUBLIC_REPOSITORY and contract.get("repository_id") == PUBLIC_REPOSITORY_ID, "public contract repository mismatch")
    require(contract.get("private_handoff_repository") == PRIVATE_REPOSITORY, "public contract handoff repository mismatch")
    require(contract.get("private_handoff_repository_id") == PRIVATE_REPOSITORY_ID, "public contract handoff repository ID mismatch")
    require(contract.get("workflow_path") == WORKFLOW_PATH, "public contract workflow mismatch")
    require(contract.get("batch_sequence") == scope["batch_sequence"], "public contract batch mismatch")
    require(contract.get("scope_path") == scope_rel, "public contract scope path mismatch")
    require(contract.get("scope_sha256") == scope_sha, "scope bytes differ from the frozen public contract")
    require(contract.get("licensing_path") == scope["licensing_path"], "public contract licensing path mismatch")
    require(contract.get("licensing_sha256") == licensing_sha, "licensing bytes differ from the frozen public contract")
    require(contract.get("cumulative_tickers") == scope["cumulative_tickers"], "public contract tickers mismatch")
    require(contract.get("new_candidate_tickers") == scope["new_candidate_tickers"], "public contract new tickers mismatch")
    require(contract.get("categories") == list(CATEGORIES), "public contract categories mismatch")
    require(contract.get("category_providers") == CATEGORY_PROVIDERS, "public contract provider mapping mismatch")
    require(contract.get("massive_batch_request_count") == count, "public contract Massive count mismatch")
    require(contract.get("queue_receipt_sha256") == QUEUE_RECEIPT_SHA256, "public contract queue receipt mismatch")
    require(contract.get("maximum_input_age_hours") == 168, "public contract freshness mismatch")
    require(contract.get("private_recognition_record_windows_hours") == {"primary": 168, "fallback": 720}, "public contract recognition windows mismatch")
    require(contract.get("exact_success_package") == {
        "bundle_count": 4 * count, "manifest_count": 1, "receipt_count": 1, "path_count": 4 * count + 2,
    }, "public contract package shape mismatch")
    require(contract.get("expected_provider_request_count") == 4 * count + 1, "public contract provider count mismatch")
    require(contract.get("public_storage") == "hash_and_metadata_only", "public contract storage mismatch")
    for field in FALSE_AUTHORITY_FIELDS:
        require(contract.get(field) is False, f"public contract authority must remain false: {field}")
    require(contract.get("authorized_actions") == [], "public contract grants downstream authority")


def _validate_collector(collector: dict[str, Any], scope: dict[str, Any], *, scope_rel: str) -> None:
    count = len(scope["cumulative_tickers"])
    require(collector.get("schema_version") == "1.0.0", "collector contract schema mismatch")
    require(collector.get("status") == "frozen", "collector contract is not frozen")
    require(collector.get("contract_id") == scope["collector_release_id"], "collector contract ID mismatch")
    require(collector.get("public_contract_id") == scope["contract_id"], "collector public contract binding mismatch")
    require(collector.get("repository") == PUBLIC_REPOSITORY and collector.get("repository_id") == PUBLIC_REPOSITORY_ID, "collector repository mismatch")
    binding = collector.get("source_binding")
    require(isinstance(binding, dict), "collector source binding missing")
    require(binding.get("method") == "runtime_head_sha_and_receipt_hashes", "collector binding method mismatch")
    require(binding.get("required_branch") == "main", "collector branch mismatch")
    require(binding.get("workflow_path") == WORKFLOW_PATH, "collector workflow mismatch")
    require(binding.get("scope_path") == scope_rel, "collector scope path mismatch")
    require(binding.get("licensing_path") == scope["licensing_path"], "collector licensing path mismatch")
    require(binding.get("collector_entrypoint_path") == "src/run_resumable_r11_batch.py", "collector entrypoint mismatch")
    require(collector.get("pinned_yfinance_version") == YFINANCE_VERSION, "collector yfinance version mismatch")
    require(collector.get("massive_batch_request_count") == count, "collector Massive count mismatch")
    require(collector.get("expected_provider_request_count") == 4 * count + 1, "collector provider count mismatch")
    require(collector.get("expected_bundle_count") == 4 * count, "collector bundle count mismatch")
    require(collector.get("expected_path_count") == 4 * count + 2, "collector path count mismatch")
    require(collector.get("shard_count") == scope["batch_sequence"] and collector.get("tickers_per_shard") == TICKERS_PER_BATCH, "collector shard shape mismatch")
    require(collector.get("public_raw_artifact_uploaded") is False, "collector uploads public raw artifacts")
    require(collector.get("private_release_handoff") is True, "collector must hand off privately")
    require(collector.get("authorized_actions") == [], "collector contract grants downstream authority")


def load_batch(sequence: int, root: Path = ROOT) -> Batch:
    require(isinstance(sequence, int) and not isinstance(sequence, bool), "batch sequence must be an integer")
    require(FIRST_GENERIC_BATCH <= sequence <= LAST_BATCH, f"batch {sequence} is not served by the generic pipeline")
    path = scope_path(sequence, root)
    scope, scope_raw = read_object(path)
    _validate_scope(scope, sequence)
    scope_rel = path.relative_to(root).as_posix()
    licensing_file = root / scope["licensing_path"]
    licensing, licensing_raw = read_object(licensing_file)
    _validate_licensing(licensing, scope)
    contract_file = root / "contracts" / f"{scope['contract_id']}.json"
    contract, contract_raw = read_object(contract_file)
    scope_sha = sha256_bytes(scope_raw)
    licensing_sha = sha256_bytes(licensing_raw)
    _validate_contract(contract, scope, scope_rel=scope_rel, scope_sha=scope_sha, licensing_sha=licensing_sha)
    collector_file = root / "contracts" / f"{scope['collector_release_id']}.json"
    collector, _ = read_object(collector_file)
    _validate_collector(collector, scope, scope_rel=scope_rel)
    return Batch(
        sequence=sequence,
        scope=scope,
        scope_path=scope_rel,
        scope_sha256=scope_sha,
        contract=contract,
        contract_path=contract_file.relative_to(root).as_posix(),
        contract_sha256=sha256_bytes(contract_raw),
        collector=collector,
        collector_path=collector_file.relative_to(root).as_posix(),
        licensing_path=scope["licensing_path"],
        licensing_sha256=licensing_sha,
    )


def parse_sequence(text: str) -> int:
    require(isinstance(text, str) and re.fullmatch(r"[0-9]{1,2}", text.strip()) is not None, "batch sequence input is invalid")
    return int(text.strip())


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Validate one frozen generic R11 batch definition")
    parser.add_argument("--batch", required=True)
    parser.add_argument("--confirmation")
    parser.add_argument("--request-id", default="")
    args = parser.parse_args(argv)
    batch = load_batch(parse_sequence(args.batch))
    if args.confirmation is not None:
        require(args.confirmation == batch.confirmation, "confirmation does not name this batch")
    if args.request_id:
        require(batch.request_id_pattern.fullmatch(args.request_id) is not None, "Invalid request_id")
    print(json.dumps({
        "status": "validated_frozen_r11_batch_definition",
        "batch_sequence": batch.sequence,
        "public_contract_id": batch.public_contract_id,
        "private_contract_id": batch.private_contract_id,
        "collector_release_id": batch.collector_release_id,
        "scope_sha256": batch.scope_sha256,
        "contract_sha256": batch.contract_sha256,
        "new_tickers": batch.new_tickers,
        "provider_request_count": batch.provider_request_count,
        "authorized_actions": [],
    }, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
