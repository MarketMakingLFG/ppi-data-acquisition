#!/usr/bin/env python3
"""Run the pinned Yahoo expectation helper for one ticker of a frozen generic R11 batch.

The base helper bounds entities to a fixed tuple. Here the bound is the
cumulative ticker list of a batch whose scope bytes are pinned by its frozen
public contract, so a ticker outside that frozen scope is refused before any
provider call. The fetch itself is the unchanged base helper.
"""
from __future__ import annotations

import sys

import fetch_yfinance_expectations as base
import r11_batch


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) != 4 or args[0] != "--batch" or args[2] != "--entity":
        raise SystemExit("usage: fetch_yfinance_expectations_r11_batch.py --batch N --entity TICKER")
    batch = r11_batch.load_batch(r11_batch.parse_sequence(args[1]))
    entity = args[3]
    if entity not in batch.tickers:
        raise SystemExit("entity is outside the frozen batch scope")
    base.SUPPORTED_ENTITIES = tuple(batch.tickers)
    return base.main(["--entity", entity])


if __name__ == "__main__":
    raise SystemExit(main())
