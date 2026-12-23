# ADR 0001 — Bronze / silver / gold, rebuilt, not patched

**Status:** accepted · **Date:** 2026-12-23

## Context
A pipeline that mutates its own output is hard to trust: a failed run leaves half-written
state and the next run cannot tell what happened. That is the failure mode behind most
"the numbers don't match" conversations.

## Decision
- **Bronze is append-only** and keeps every batch as delivered, with `_source`, `_batch`
  and `_ingest_ts`. It is the system of record.
- **Silver is rebuilt from bronze on every run**, so it is idempotent: rerunning after a
  failure cannot double-count. Deduplication is `ROW_NUMBER() ... ORDER BY updated_at DESC`,
  which is also how the OLTP source's updates and tombstones are absorbed.
- **Gold is rebuilt from silver** in dependency order: dimensions, then facts, then marts.

## Consequences
- A silver rule can change and be replayed without touching the source.
- The cost is a full rebuild per run; at this volume that is seconds. At 100× the volume,
  silver would become incremental with a merge key, and bronze would move to a table format
  with snapshots.
