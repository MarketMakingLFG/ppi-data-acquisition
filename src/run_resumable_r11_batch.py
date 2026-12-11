#!/usr/bin/env python3
"""Entrypoint: collect one generic R11 batch with verified cross-attempt shard reuse.

Same resume policy as batch 4: only shards whose every operation is present in
an authenticated prior-attempt checkpoint of the same run and head are reused;
the QQQ benchmark (the live MarketData quota preflight) is never reused.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
from typing import Any

import collect_raw_provider_evidence as collector
import collect_r11_batch
import r11_batch

CHECKPOINT_SCHEMA = "1.0.0"
CHECKPOINT_STATUS = "r11_private_checkpoint_material"
RESUME_POLICY = "reuse_verified_completed_shards_only"
BENCHMARK_KEY = (collector.BENCHMARK, "benchmark_market_time_series")


class ResumeError(ValueError):
    pass


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ResumeError(message)


def canonical_json(value: Any) -> bytes:
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8")


def checkpoint_digest(value: dict[str, Any]) -> str:
    zeroed = dict(value)
    zeroed["checkpoint_sha256"] = "0" * 64
    return hashlib.sha256(canonical_json(zeroed)).hexdigest()


def expected_shard_keys(batch: r11_batch.Batch) -> dict[int, set[tuple[str, str]]]:
    return {
        shard_id: {(ticker, category) for ticker in tickers for category in r11_batch.CATEGORIES}
        for shard_id, tickers in batch.shards
    }


def all_expected_keys(batch: r11_batch.Batch) -> set[tuple[str, str]]:
    return set().union(*expected_shard_keys(batch).values()) | {BENCHMARK_KEY}


def validate_checkpoint(
    value: dict[str, Any], batch: r11_batch.Batch, *, current_run_id: int, current_attempt: int, current_head_sha: str
) -> tuple[int, str, dict[tuple[str, str], dict[str, Any]], list[int]]:
    require(value.get("schema_version") == CHECKPOINT_SCHEMA, "checkpoint schema mismatch")
    require(value.get("status") == CHECKPOINT_STATUS, "checkpoint status mismatch")
    require(value.get("repository") == r11_batch.PUBLIC_REPOSITORY, "checkpoint repository mismatch")
    require(value.get("batch_sequence") == batch.sequence, "checkpoint batch mismatch")
    require(value.get("workflow_run_id") == current_run_id, "checkpoint run ID mismatch")
    prior_attempt = value.get("workflow_run_attempt")
    require(isinstance(prior_attempt, int) and 0 < prior_attempt < current_attempt, "checkpoint attempt is not prior to current attempt")
    require(value.get("head_sha") == current_head_sha, "checkpoint head SHA mismatch")
    started = value.get("collection_started_at_utc")
    require(isinstance(started, str) and started.endswith("Z"), "checkpoint collection start missing")
    require(value.get("authorized_actions") == [], "checkpoint authorized_actions must be empty")
    digest = value.get("checkpoint_sha256")
    require(isinstance(digest, str) and len(digest) == 64, "checkpoint digest missing")
    require(checkpoint_digest(value) == digest, "checkpoint digest mismatch")

    allowed = all_expected_keys(batch)
    operations = value.get("operations")
    require(isinstance(operations, list), "checkpoint operations must be a list")
    by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for operation in operations:
        require(isinstance(operation, dict), "checkpoint operation must be an object")
        require(set(operation) == {"entity", "category", "payload", "receipt", "origin_attempt"}, "checkpoint operation fields drift")
        key = (str(operation.get("entity", "")), str(operation.get("category", "")))
        require(key in allowed, f"unexpected checkpoint operation: {key}")
        require(key not in by_key, f"duplicate checkpoint operation: {key}")
        require(isinstance(operation.get("payload"), dict), f"checkpoint payload must be an object: {key}")
        receipt = operation.get("receipt")
        require(isinstance(receipt, dict), f"checkpoint receipt must be an object: {key}")
        origin_attempt = operation.get("origin_attempt")
        require(isinstance(origin_attempt, int) and 0 < origin_attempt <= prior_attempt, "checkpoint origin attempt invalid")
        response_sha = receipt.get("response_sha256")
        require(isinstance(response_sha, str) and len(response_sha) == 64 and all(c in "0123456789abcdef" for c in response_sha),
                f"checkpoint response digest invalid: {key}")
        by_key[key] = operation

    shard_keys = expected_shard_keys(batch)
    reusable_shards = [shard_id for shard_id, expected in shard_keys.items() if expected.issubset(by_key)]
    reusable = {key: by_key[key] for shard_id in reusable_shards for key in shard_keys[shard_id]}
    return prior_attempt, started, reusable, reusable_shards


def request_key(batch: r11_batch.Batch, provider: str, path: str, params: dict[str, Any]) -> tuple[str, str]:
    if provider == "massive":
        require(path == collect_r11_batch.RECOGNITION_PATH, "unexpected Massive operation")
        key = (str(params.get("ticker", "")), "independent_recognition")
    elif provider == "marketdata" and path.startswith("/v1/stocks/candles/D/"):
        ticker = path.rstrip("/").split("/")[-1]
        key = BENCHMARK_KEY if ticker == collector.BENCHMARK else (ticker, "market_time_series")
    elif provider == "marketdata" and path.startswith("/v1/options/chain/"):
        key = (path.rstrip("/").split("/")[-1], "specialized_contract_data")
    else:
        raise ResumeError(f"unexpected provider operation: {provider} {path}")
    require(key in all_expected_keys(batch), f"provider operation outside frozen scope: {key}")
    return key


class CheckpointSession:
    def __init__(self, *, batch: r11_batch.Batch, output: Path, run_id: int, attempt: int, head_sha: str, started: str,
                 prior_attempt: int | None, reusable: dict[tuple[str, str], dict[str, Any]], reused_shards: list[int]) -> None:
        self.batch = batch
        self.output = output
        self.run_id = run_id
        self.attempt = attempt
        self.head_sha = head_sha
        self.started = started
        self.prior_attempt = prior_attempt
        self.reused_shards = sorted(reused_shards)
        self.operations = {key: copy.deepcopy(operation) for key, operation in reusable.items()}
        self.network_calls = 0
        self.persist()

    def persist(self) -> None:
        value: dict[str, Any] = {
            "schema_version": CHECKPOINT_SCHEMA,
            "status": CHECKPOINT_STATUS,
            "repository": r11_batch.PUBLIC_REPOSITORY,
            "batch_sequence": self.batch.sequence,
            "workflow_run_id": self.run_id,
            "workflow_run_attempt": self.attempt,
            "head_sha": self.head_sha,
            "collection_started_at_utc": self.started,
            "resumed_from_attempt": self.prior_attempt,
            "resume_policy": RESUME_POLICY,
            "operations": [self.operations[key] for key in sorted(self.operations)],
            "authorized_actions": [],
            "checkpoint_sha256": "0" * 64,
        }
        value["checkpoint_sha256"] = checkpoint_digest(value)
        self.output.parent.mkdir(parents=True, exist_ok=True)
        self.output.write_bytes(canonical_json(value))

    def cached(self, key: tuple[str, str]) -> tuple[dict[str, Any], dict[str, Any]] | None:
        operation = self.operations.get(key)
        if operation is None:
            return None
        return copy.deepcopy(operation["payload"]), copy.deepcopy(operation["receipt"])

    def record(self, key: tuple[str, str], payload: dict[str, Any], receipt: dict[str, Any]) -> None:
        require(key not in self.operations, f"provider operation repeated within attempt: {key}")
        self.operations[key] = {
            "entity": key[0],
            "category": key[1],
            "payload": copy.deepcopy(payload),
            "receipt": copy.deepcopy(receipt),
            "origin_attempt": self.attempt,
        }
        self.network_calls += 1
        self.persist()


def load_prior_checkpoint(path: Path | None, batch: r11_batch.Batch, *, run_id: int, attempt: int, head_sha: str
                          ) -> tuple[int | None, str, dict[tuple[str, str], dict[str, Any]], list[int]]:
    started = collector.utc_now()
    if path is None or not path.is_file():
        return None, started, {}, []
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ResumeError("prior checkpoint is not valid JSON") from exc
    require(isinstance(value, dict), "prior checkpoint must be an object")
    return validate_checkpoint(value, batch, current_run_id=run_id, current_attempt=attempt, current_head_sha=head_sha)


def patch_receipts(batch: r11_batch.Batch, output_root: Path, shard_receipt_output: Path, *, started: str,
                   prior_attempt: int | None, reused_shards: list[int], network_calls: int) -> None:
    collection_path = output_root / "collection-receipt.json"
    collection = json.loads(collection_path.read_text(encoding="utf-8"))
    require(isinstance(collection, dict), "collection receipt malformed")
    collection["collection_started_at_utc"] = started
    collection_path.write_bytes(collector.canonical_json(collection))

    shard_receipt = json.loads(shard_receipt_output.read_text(encoding="utf-8"))
    require(isinstance(shard_receipt, dict), "shard receipt malformed")
    per_shard = len(r11_batch.CATEGORIES) * r11_batch.TICKERS_PER_BATCH
    shard_receipt["resumed_from_attempt"] = prior_attempt if reused_shards else None
    shard_receipt["resume_policy"] = RESUME_POLICY
    shard_receipt["reused_shards"] = sorted(reused_shards)
    shard_receipt["recomputed_shards"] = [shard_id for shard_id, _ in batch.shards if shard_id not in reused_shards]
    shard_receipt["reused_provider_request_count"] = per_shard * len(reused_shards)
    shard_receipt["provider_calls_this_attempt"] = network_calls
    shard_receipt["benchmark_reused"] = False
    shard_receipt_output.write_bytes(collector.canonical_json(shard_receipt))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run one generic R11 batch collection with verified checkpoint reuse")
    parser.add_argument("--batch", required=True)
    parser.add_argument("--output-root", type=Path, required=True)
    parser.add_argument("--request-id", default="")
    parser.add_argument("--failure-output", type=Path, required=True)
    parser.add_argument("--shard-receipt-output", type=Path, required=True)
    parser.add_argument("--checkpoint-input", type=Path)
    parser.add_argument("--checkpoint-output", type=Path, required=True)
    args = parser.parse_args(argv)

    run_id = int(os.environ.get("GITHUB_RUN_ID", "0"))
    attempt = int(os.environ.get("GITHUB_RUN_ATTEMPT", "0"))
    head_sha = os.environ.get("GITHUB_SHA", "").strip().lower()
    prior_attempt: int | None = None
    reused_shards: list[int] = []
    session: CheckpointSession | None = None
    try:
        require(run_id > 0 and attempt > 0, "workflow run identity is invalid")
        require(len(head_sha) == 40 and all(c in "0123456789abcdef" for c in head_sha), "workflow head SHA invalid")
        batch = r11_batch.load_batch(r11_batch.parse_sequence(args.batch))
        prior_attempt, started, reusable, reused_shards = load_prior_checkpoint(
            args.checkpoint_input, batch, run_id=run_id, attempt=attempt, head_sha=head_sha
        )
        session = CheckpointSession(batch=batch, output=args.checkpoint_output, run_id=run_id, attempt=attempt,
                                    head_sha=head_sha, started=started, prior_attempt=prior_attempt,
                                    reusable=reusable, reused_shards=reused_shards)
        active = session

        def resumable_request_json(*, provider: str, host: str, path: str, params: dict[str, Any],
                                   headers: dict[str, str] | None = None, **kwargs: Any) -> tuple[dict[str, Any], dict[str, Any]]:
            key = request_key(batch, provider, path, params)
            cached = active.cached(key)
            if cached is not None:
                return cached
            payload, receipt = collector.request_json(provider=provider, host=host, path=path, params=params, headers=headers, **kwargs)
            active.record(key, payload, receipt)
            return payload, receipt

        def resumable_fetch(entity: str) -> tuple[dict[str, Any], dict[str, Any]]:
            key = (entity, "expectation_history")
            require(key in all_expected_keys(batch), "Yahoo Finance entity outside frozen scope")
            cached = active.cached(key)
            if cached is not None:
                return cached
            payload, receipt = collect_r11_batch.fetch_expectations(batch, entity)
            active.record(key, payload, receipt)
            return payload, receipt

        result = collect_r11_batch.collect_sharded(
            batch, args.output_root, args.request_id, args.shard_receipt_output,
            request_json=resumable_request_json, fetch=resumable_fetch,
        )
        patch_receipts(batch, args.output_root, args.shard_receipt_output, started=started,
                       prior_attempt=prior_attempt, reused_shards=reused_shards, network_calls=session.network_calls)
        print(json.dumps({
            "status": result["status"],
            "batch_sequence": batch.sequence,
            "bundle_count": result["bundle_count"],
            "reused_shards": reused_shards,
            "provider_calls_this_attempt": session.network_calls,
        }, sort_keys=True))
        return 0
    except Exception as exc:
        safe = {
            "schema_version": "1.0.0",
            "status": "collection_failed_closed",
            "error_type": type(exc).__name__,
            "error": str(exc)[:1000],
            "repository": r11_batch.PUBLIC_REPOSITORY,
            "workflow_run_id": run_id,
            "workflow_run_attempt": attempt,
            "head_sha": head_sha,
            "resumed_from_attempt": prior_attempt,
            "reused_shards": reused_shards,
            "provider_calls_this_attempt": session.network_calls if session else 0,
            "authorized_actions": [],
        }
        collector.write_json(args.failure_output, safe)
        raise


if __name__ == "__main__":
    raise SystemExit(main())
