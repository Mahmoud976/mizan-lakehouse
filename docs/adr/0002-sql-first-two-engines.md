# ADR 0002 — SQL first, two engines, one test that proves they agree

**Status:** accepted · **Date:** 2026-12-23

## Context
Portfolio projects usually pick one engine and hope. Spark is what the job descriptions ask
for; DuckDB is what actually runs on a laptop and in CI in seconds. Two transform
implementations would drift apart within a week.

## Decision
- Every transform is a **SQL file**. `DuckDBEngine` and `SparkEngine` differ only in how they
  register Parquet tables and write results.
- The one genuine dialect difference — subtracting two dates (integer in DuckDB, interval in
  Spark) — is isolated behind a `days_between(a, b)` token each engine renders.
- CI runs the pipeline on both engines, and `tests/test_engine_parity.py` asserts they return
  the same result on a shared frame.

## Consequences
- A transform is written once and runs on a laptop, in CI and on a cluster.
- Anything Spark-specific (Delta Lake, Structured Streaming, UDFs) needs a new adapter rather
  than a second code path. That is deliberate.
