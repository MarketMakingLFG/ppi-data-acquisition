#!/usr/bin/env python3
"""Job-log credential scan and protected-environment receipts for the generic R11 batch workflow."""
from __future__ import annotations

import r11_batch
import scan_job_log

scan_job_log.EXPECTED_WORKFLOW_PATH = r11_batch.WORKFLOW_PATH
scan_job_log.SECRET_ENV = (
    "PPI_MASSIVE_API_KEY",
    "PPI_MARKETDATA_TOKEN",
    "PPI_PRIVATE_HANDOFF_TOKEN",
)

if __name__ == "__main__":
    raise SystemExit(scan_job_log.main())
