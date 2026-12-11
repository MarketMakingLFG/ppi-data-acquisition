# Archived R11 producer workflows

Files here are not executed (GitHub only runs workflows under `.github/workflows/`).

- `collect-r11-public-evidence-batch3.yml`: byte-for-byte copy of the completed batch-3 producer workflow that lived at
  `.github/workflows/collect-r11-public-evidence.yml` until contract `PPI-R11-PUBLIC-ACQUISITION-005-R2`. Batch-3 attestations
  stay bound to their own signer commit; this copy keeps the batch-3 regression tests meaningful. Since 005-R2 that path hosts
  the batch-parameterized collector for batches 5-20, because the live independent deployment-protection worker only approves
  that already-allowlisted path.
