#!/usr/bin/env python3
"""Collect the exact sharded public provider package for one generic R11 batch (5-20).

Behaviour matches the batch-4 R3 collector; only the batch identity, ticker
scope and derived counts come from the frozen batch definition in r11_batch.
Provider calls go through injectable callables so the resumable runner can
reuse verified shards from a prior attempt without a second code path.
"""
from __future__ import annotations

import hashlib
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import collect_raw_provider_evidence as collector
import r11_batch

RECOGNITION_PATH = "/v2/reference/news"
RECOGNITION_OPERATION = "ticker_news"
RECOGNITION_LIMIT = 50
CANDLE_COUNTBACK = 65

RequestJson = Callable[..., tuple[dict[str, Any], dict[str, Any]]]
FetchExpectations = Callable[[str], tuple[dict[str, Any], dict[str, Any]]]


def checkpoint_digest(rows: list[dict[str, Any]]) -> str:
    payload = collector.canonical_json(sorted(rows, key=lambda item: (item["entity"], item["category"])))
    return hashlib.sha256(payload).hexdigest()


def historical_option_date(payload: dict[str, Any]) -> str:
    values = payload.get("t")
    collector.require(isinstance(values, list), "MarketData candle payload has no timestamps")
    try:
        ordered = sorted({float(value) for value in values})
        collector.require(len(ordered) >= 2, "MarketData candle payload lacks a prior closed session")
        # The second-latest distinct session is always a closed session,
        # independent of response ordering.
        return datetime.fromtimestamp(ordered[-2], tz=timezone.utc).date().isoformat()
    except (TypeError, ValueError, OSError) as exc:
        raise collector.CollectionError("MarketData candle timestamp is invalid") from exc


def require_marketdata_preflight(receipt: dict[str, Any], remaining_calls: int) -> None:
    collector.require(remaining_calls >= 0, "remaining MarketData call count is invalid")
    required = ("rate_limit_limit", "rate_limit_remaining", "rate_limit_consumed", "rate_limit_reset_epoch")
    missing = [field for field in required if not isinstance(receipt.get(field), int)]
    collector.require(not missing, f"MarketData quota preflight headers missing: {missing}")
    consumed = int(receipt["rate_limit_consumed"])
    remaining = int(receipt["rate_limit_remaining"])
    reset_epoch = int(receipt["rate_limit_reset_epoch"])
    collector.require(0 <= consumed <= 1, f"MarketData QQQ preflight consumed unexpected credits: {consumed}")
    collector.require(reset_epoch > int(collector.time.time()), "MarketData quota preflight reset timestamp is stale")
    collector.require(
        remaining >= remaining_calls,
        f"MarketData credit budget insufficient: remaining={remaining}, required_after_current={remaining_calls}, reset_epoch={reset_epoch}",
    )


def provider_event_time(category: str, payload: dict[str, Any], fallback: str) -> str:
    if category == "specialized_contract_data":
        values = payload.get("updated")
        if isinstance(values, list) and values:
            try:
                latest = max(float(value) for value in values)
                return datetime.fromtimestamp(latest, tz=timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
            except (TypeError, ValueError, OSError):
                pass
    return collector.provider_event_time(category, payload, fallback)


def fetch_expectations(batch: r11_batch.Batch, entity: str) -> tuple[dict[str, Any], dict[str, Any]]:
    """Run the pinned Yahoo helper in a subprocess, bounded to the frozen batch scope."""
    collector.require(entity in batch.tickers, "Yahoo Finance entity outside frozen batch scope")
    helper = Path(__file__).with_name("fetch_yfinance_expectations_r11_batch.py")
    collector.require(helper.is_file(), "public Yahoo expectation helper is missing")
    started = collector.utc_now()
    try:
        completed = subprocess.run(
            [sys.executable, str(helper), "--batch", str(batch.sequence), "--entity", entity],
            capture_output=True,
            check=False,
            timeout=collector.YFINANCE_TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired as exc:
        raise collector.CollectionError(f"Yahoo Finance expectation fetch timed out for {entity}") from exc
    except OSError as exc:
        raise collector.CollectionError(f"Yahoo Finance expectation helper could not start for {entity}") from exc
    received = collector.utc_now()
    stdout = bytes(completed.stdout or b"")
    stderr = bytes(completed.stderr or b"")
    collector.require(len(stdout) <= collector.MAX_YFINANCE_BYTES, "Yahoo Finance expectation response exceeded size limit")
    collector.require(completed.returncode == 0, f"Yahoo Finance expectation fetch failed for {entity} with exit code {completed.returncode}")
    collector.require(bool(stdout), f"Yahoo Finance expectation fetch returned no data for {entity}")
    try:
        payload = json.loads(stdout.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise collector.CollectionError(f"Yahoo Finance expectation fetch returned malformed JSON for {entity}") from exc
    collector.require(isinstance(payload, dict), "Yahoo Finance expectation payload must be an object")
    collector.require(payload.get("entity") == entity, "Yahoo Finance expectation entity mismatch")
    collector.require(payload.get("yfinance_version") == collector.YFINANCE_VERSION, "Yahoo Finance helper version mismatch")
    return payload, {
        "provider": "yahoo_finance_via_yfinance",
        "operation": "expectation_history",
        "entity": entity,
        "attempt": 1,
        "request_started_at_utc": started,
        "response_received_at_utc": received,
        "response_bytes": len(stdout),
        "response_sha256": hashlib.sha256(stdout).hexdigest(),
        "stderr_sha256": hashlib.sha256(stderr).hexdigest(),
        "package_version": collector.YFINANCE_VERSION,
        "timeout_seconds": collector.YFINANCE_TIMEOUT_SECONDS,
    }


def _checkpoint_row(ticker: str, category: str, receipt: dict[str, Any]) -> dict[str, Any]:
    return {
        "entity": ticker,
        "category": category,
        "provider": receipt["provider"],
        "operation": receipt["operation"],
        "response_sha256": receipt["response_sha256"],
    }


def collect_sharded(
    batch: r11_batch.Batch,
    output_root: Path,
    request_id: str,
    shard_receipt_output: Path,
    *,
    request_json: RequestJson | None = None,
    fetch: FetchExpectations | None = None,
    sleep: Callable[[float], None] | None = None,
) -> dict[str, Any]:
    request_json = request_json or collector.request_json
    fetch = fetch or (lambda entity: fetch_expectations(batch, entity))
    sleep = sleep or collector.time.sleep
    seq = batch.sequence
    collector.require(not request_id or batch.request_id_pattern.fullmatch(request_id) is not None, "request_id does not match this batch")
    collector.require(not output_root.exists() or not any(output_root.rglob("*")), "output root must be empty")

    massive_key = os.environ.get("PPI_MASSIVE_API_KEY", "").strip()
    marketdata_token = os.environ.get("PPI_MARKETDATA_TOKEN", "").strip()
    collector.require(len(massive_key) >= 8, "PPI_MASSIVE_API_KEY is missing")
    collector.require(len(marketdata_token) >= 8, "PPI_MARKETDATA_TOKEN is missing")

    collection_started = collector.utc_now()
    request_receipts: list[dict[str, Any]] = []
    payloads: dict[tuple[str, str], dict[str, Any]] = {}
    receipts: dict[tuple[str, str], dict[str, Any]] = {}
    shard_rows: list[dict[str, Any]] = []
    recognition_index = 0
    marketdata_headers = {"Authorization": f"Bearer {marketdata_token}"}

    # The QQQ benchmark call comes first so its rate-limit headers act as a
    # real quota preflight before any Massive or Yahoo work is spent.
    benchmark_payload, benchmark_receipt = request_json(
        provider="marketdata",
        host=collector.MARKETDATA_HOST,
        path=f"/v1/stocks/candles/D/{collector.BENCHMARK}/",
        params={"countback": CANDLE_COUNTBACK, "adjustsplits": "true"},
        headers=marketdata_headers,
    )
    benchmark_receipt = {
        **benchmark_receipt,
        "operation": "daily_candles",
        "category": "benchmark_market_time_series",
        "entity": collector.BENCHMARK,
    }
    request_receipts.append(benchmark_receipt)
    remaining_marketdata_calls = batch.marketdata_ticker_request_count
    require_marketdata_preflight(benchmark_receipt, remaining_marketdata_calls)

    for shard_id, tickers in batch.shards:
        checkpoint_rows: list[dict[str, Any]] = []

        for ticker in tickers:
            if recognition_index:
                sleep(collector.MASSIVE_MIN_INTERVAL_SECONDS)
            # The key travels only in the Authorization header, never in the URL.
            payload, receipt = request_json(
                provider="massive",
                host=collector.MASSIVE_HOST,
                path=RECOGNITION_PATH,
                params={"ticker": ticker, "order": "desc", "sort": "published_utc", "limit": RECOGNITION_LIMIT},
                headers={"Authorization": f"Bearer {massive_key}"},
            )
            recognition_index += 1
            receipt = {**receipt, "operation": RECOGNITION_OPERATION, "category": "independent_recognition", "entity": ticker}
            payloads[(ticker, "independent_recognition")] = payload
            receipts[(ticker, "independent_recognition")] = receipt
            request_receipts.append(receipt)
            checkpoint_rows.append(_checkpoint_row(ticker, "independent_recognition", receipt))

        for ticker in tickers:
            payload, receipt = fetch(ticker)
            payloads[(ticker, "expectation_history")] = payload
            receipts[(ticker, "expectation_history")] = receipt
            request_receipts.append({**receipt, "category": "expectation_history"})
            checkpoint_rows.append(_checkpoint_row(ticker, "expectation_history", receipt))

        for ticker in tickers:
            candles, candle_receipt = request_json(
                provider="marketdata",
                host=collector.MARKETDATA_HOST,
                path=f"/v1/stocks/candles/D/{ticker}/",
                params={"countback": CANDLE_COUNTBACK, "adjustsplits": "true"},
                headers=marketdata_headers,
            )
            candle_receipt = {**candle_receipt, "operation": "daily_candles", "category": "market_time_series", "entity": ticker}
            remaining_marketdata_calls -= 1
            payloads[(ticker, "market_time_series")] = candles
            receipts[(ticker, "market_time_series")] = candle_receipt
            request_receipts.append(candle_receipt)
            checkpoint_rows.append(_checkpoint_row(ticker, "market_time_series", candle_receipt))

            option_date = historical_option_date(candles)
            options, option_receipt = request_json(
                provider="marketdata",
                host=collector.MARKETDATA_HOST,
                path=f"/v1/options/chain/{ticker}/",
                params={"date": option_date, "dte": 45, "side": "call", "strikeLimit": 3, "minOpenInterest": 1, "nonstandard": "false"},
                headers=marketdata_headers,
            )
            option_receipt = {
                **option_receipt,
                "operation": "option_chain",
                "category": "specialized_contract_data",
                "entity": ticker,
                "marketdata_pricing_mode": "historical_eod",
                "marketdata_option_date": option_date,
                "marketdata_option_date_source": "penultimate_daily_candle_session",
            }
            remaining_marketdata_calls -= 1
            payloads[(ticker, "specialized_contract_data")] = options
            receipts[(ticker, "specialized_contract_data")] = option_receipt
            request_receipts.append(option_receipt)
            checkpoint_rows.append(_checkpoint_row(ticker, "specialized_contract_data", option_receipt))

        expected_rows = len(tickers) * len(r11_batch.CATEGORIES)
        collector.require(len(checkpoint_rows) == expected_rows, f"shard {shard_id} request count mismatch")
        shard_rows.append({
            "shard_id": shard_id,
            "tickers": tickers,
            "status": "complete",
            "checkpoint_sha256": checkpoint_digest(checkpoint_rows),
            "provider_request_count": expected_rows,
        })

    collector.require(remaining_marketdata_calls == 0, "MarketData operation accounting mismatch")
    collector.require(len(request_receipts) == batch.provider_request_count, "provider operation count mismatch")

    entries: list[dict[str, Any]] = []
    for ticker in batch.tickers:
        for category in r11_batch.CATEGORIES:
            payload = payloads[(ticker, category)]
            receipt = receipts[(ticker, category)]
            observed_at = str(receipt["response_received_at_utc"])
            value: dict[str, Any] = {
                "schema_version": "1.0.0",
                "contract_id": batch.public_contract_id,
                "private_contract_id": batch.private_contract_id,
                "collector_release_id": batch.collector_release_id,
                "queue_receipt_sha256": r11_batch.QUEUE_RECEIPT_SHA256,
                "batch_sequence": seq,
                "category": category,
                "entity": ticker,
                "observed_at_utc": observed_at,
                "provider_event_at_utc": provider_event_time(category, payload, observed_at),
                "source_kind": "external_provider_private_handoff_candidate",
                "source_content_modified": False,
                "synthetic_content_used": False,
                "licensing_disposition": "private_repository_handoff",
                "provider_receipt": receipt,
                "raw_provider_payload": payload,
                "private_review_status": "not_performed",
                "scoring_status": "not_performed",
                "authorized_actions": [],
            }
            if category == "market_time_series":
                value["benchmark"] = collector.BENCHMARK
                value["benchmark_provider_payload"] = benchmark_payload
                value["benchmark_provider_receipt"] = benchmark_receipt
            relative = Path("bundles") / category / f"{ticker}.json"
            artifact_sha = collector.write_json(output_root / relative, value)
            entries.append({
                "entity": ticker,
                "category": category,
                "artifact_path": relative.as_posix(),
                "artifact_sha256": artifact_sha,
                "provider": receipt["provider"],
                "response_sha256": receipt["response_sha256"],
                "provider_event_at_utc": value["provider_event_at_utc"],
                "response_received_at_utc": observed_at,
                "licensing_disposition": "private_repository_handoff",
            })

    collector.require(len(entries) == batch.bundle_count, "bundle count mismatch")
    expected_pairs = {(ticker, category) for ticker in batch.tickers for category in r11_batch.CATEGORIES}
    collector.require({(item["entity"], item["category"]) for item in entries} == expected_pairs, "bundle coverage mismatch")

    manifest = {
        "schema_version": "1.0.0",
        "status": "private_handoff_candidate_complete",
        "contract_id": batch.public_contract_id,
        "private_contract_id": batch.private_contract_id,
        "collector_release_id": batch.collector_release_id,
        "queue_receipt_sha256": r11_batch.QUEUE_RECEIPT_SHA256,
        "batch_sequence": seq,
        "cumulative_tickers": batch.tickers,
        "new_candidate_tickers": batch.new_tickers,
        "categories": list(r11_batch.CATEGORIES),
        "bundle_count": batch.bundle_count,
        "exact_path_count": batch.path_count,
        "provider_operation_count": batch.provider_request_count,
        "massive_request_count": batch.massive_request_count,
        "bundles": entries,
        "public_raw_storage_authorized": False,
        "private_review_status": "not_performed",
        "scoring_status": "not_performed",
        "authorized_actions": [],
    }
    manifest_sha = collector.write_json(output_root / "cumulative-manifest.json", manifest)
    collection_receipt = {
        "schema_version": "1.0.0",
        "status": "collection_complete_private_handoff",
        "repository": r11_batch.PUBLIC_REPOSITORY,
        "repository_id": r11_batch.PUBLIC_REPOSITORY_ID,
        "workflow_path": r11_batch.WORKFLOW_PATH,
        "workflow_run_id": int(os.environ.get("GITHUB_RUN_ID", "0")),
        "workflow_run_attempt": int(os.environ.get("GITHUB_RUN_ATTEMPT", "0")),
        "head_sha": os.environ.get("GITHUB_SHA", "").lower(),
        "workflow_event": os.environ.get("GITHUB_EVENT_NAME", ""),
        "request_id": request_id,
        "collection_started_at_utc": collection_started,
        "collection_completed_at_utc": collector.utc_now(),
        "contract_id": batch.public_contract_id,
        "contract_sha256": batch.contract_sha256,
        "scope_sha256": batch.scope_sha256,
        "private_contract_id": batch.private_contract_id,
        "collector_release_id": batch.collector_release_id,
        "queue_receipt_sha256": r11_batch.QUEUE_RECEIPT_SHA256,
        "batch_sequence": seq,
        "provider_request_count": batch.provider_request_count,
        "massive_request_count": batch.massive_request_count,
        "provider_requests": request_receipts,
        "bundle_count": batch.bundle_count,
        "exact_path_count": batch.path_count,
        "manifest_sha256": manifest_sha,
        "public_raw_storage_authorized": False,
        "private_repository_dispatched": False,
        "registry_mutation_authorized": False,
        "scoring_authorized": False,
        "production_authorized": False,
        "publication_authorized": False,
        "trading_authorized": False,
        "r12_authorized": False,
        "authorized_actions": [],
    }
    collector.write_json(output_root / "collection-receipt.json", collection_receipt)
    actual_paths = {path.relative_to(output_root).as_posix() for path in output_root.rglob("*") if path.is_file()}
    collector.require(actual_paths == batch.expected_paths(), f"unexpected success package paths: {sorted(actual_paths ^ batch.expected_paths())}")

    shard_receipt = {
        "schema_version": "1.0.0",
        "status": "r11_public_shards_complete",
        "repository": r11_batch.PUBLIC_REPOSITORY,
        "repository_id": r11_batch.PUBLIC_REPOSITORY_ID,
        "workflow_path": r11_batch.WORKFLOW_PATH,
        "workflow_run_id": collection_receipt["workflow_run_id"],
        "workflow_run_attempt": collection_receipt["workflow_run_attempt"],
        "head_sha": collection_receipt["head_sha"],
        "batch_sequence": seq,
        "shard_count": len(shard_rows),
        "shards": shard_rows,
        "benchmark_request_count": 1,
        "provider_request_count": batch.provider_request_count,
        "private_analysis_authorized": False,
        "registry_mutation_authorized": False,
        "production_authorized": False,
        "publication_authorized": False,
        "trading_authorized": False,
        "r12_authorized": False,
        "authorized_actions": [],
    }
    collector.write_json(shard_receipt_output, shard_receipt)
    return collection_receipt
