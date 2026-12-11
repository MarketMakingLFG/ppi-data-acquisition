#!/usr/bin/env python3
from __future__ import annotations

import scan_job_log

scan_job_log.EXPECTED_WORKFLOW_PATH = ".github/workflows/collect-r11-public-evidence-batch4.yml"
scan_job_log.SECRET_ENV = (
    "PPI_MASSIVE_API_KEY",
    "PPI_MARKETDATA_TOKEN",
    "PPI_PRIVATE_HANDOFF_TOKEN",
)

if __name__ == "__main__":
    raise SystemExit(scan_job_log.main())
