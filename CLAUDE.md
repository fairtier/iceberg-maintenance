# iceberg-maintenance

Nightly Iceberg table maintenance (small-file compaction, snapshot expiry and
an orphan-file sweep) for a FairTier box warehouse, run as a Kubernetes
CronJob.

Published as `github.com/fairtier/iceberg-maintenance`. Docker images at
`ghcr.io/fairtier/iceberg-maintenance`.

This repo is the **baked-image** form of the maintenance job. It replaces a
per-run `pip install pyiceberg[pyarrow]` that used to happen inside the box
Helm chart at job start — that install was the biggest CPU/IO spike of the
nightly run on a 2‑vCPU box. The chart that schedules the image lives in the
FairTier monorepo at `apps/box/iceberg-maintenance/`, and the design +
history is in `docs/plans/iceberg-maintenance.md` there. Box images MUST be
**public** on `ghcr.io/fairtier` and built in a separate GitHub repo like this
one — boxes have no GitLab pull secret.

## Commands

```bash
uv run pytest -v                       # tests
uv run ruff check .                    # lint
uv run ruff format --check .           # format check
uv run ty check                        # type check
uv run python -m iceberg_maintenance   # run locally (needs env vars — see README.md)
```

All code must pass `ruff check`, `ruff format --check`, and `ty check` with
zero errors before committing.

## Package management

[uv](https://github.com/astral-sh/uv); the lockfile (`uv.lock`) is committed.
`pyiceberg` is pinned **exactly** to `0.12.0` — do not loosen it. The
compaction rewrite depends on PyIceberg-internal helpers
(`_dataframe_to_data_files`, `ArrowScan._record_batches_from_scan_tasks_and_deletes`,
and `_DeleteFiles`, which `_ReplaceEverything` subclasses), which is only safe
because the version is frozen.
0.12.0 added a public streaming `Transaction.overwrite`, and it is **not** a
replacement: it writes the parquet inside the transaction, which would fuse the
rewrite to the commit and undo `commit_swap`'s retry. The long note in
`compact_table` spells this out — read it before touching the two-phase block.

## Project structure

```
src/iceberg_maintenance/
  __init__.py       # version
  __main__.py       # entry point (python -m iceberg_maintenance)
  catalog.py        # the REST catalog with a bounded HTTP timeout (BoundedRestCatalog)
  config.py         # environment-variable configuration (Config dataclass)
  maintenance.py    # compaction + snapshot expiry logic and the main loop
  orphans.py        # orphan-file sweep — the only code here that DELETES
  verify.py         # read-only pre-arming proof (python -m iceberg_maintenance.verify)
  telemetry.py      # OpenTelemetry setup + the instruments maintenance.py uses
  report.py         # run report to the box workspace-api, with a disk outbox
scripts/
  detect_delete_exposure.py  # read-only: may an old image have undone deletes? Not in the image
tests/              # pytest suite (conftest.py holds the local-warehouse fixture)
```

## Observability

Traces + metrics via OpenTelemetry, OTLP over **HTTP** (no grpcio in the
image). Enabled only when `OTEL_EXPORTER_OTLP_ENDPOINT` (or a per-signal
endpoint) is set — otherwise the OpenTelemetry API's no-op path, so a box with
no collector runs unchanged. See the README's "Observability" section for the
span tree and the metric list.

Rules that keep it honest:

- **Telemetry never fails the run.** Setup and shutdown swallow their own
  exceptions; instrumentation calls sit on the API, not the SDK.
- **Flush at exit.** `telemetry.setup()` returns a shutdown callable that
  `main` calls in a `finally` — a CronJob exits long before batched spans or
  periodic metrics would export on their own.
- **Metrics stay low-cardinality; table names ride on spans only.** Outcomes
  are the closed `Outcome.kind` vocabulary, not free text.

## CI/CD

- **CI**: GitHub Actions runs `ruff check`, `ruff format`, `ty check`, and
  `pytest` on push to master and PRs.
- **Python version**: `.python-version` is the one source; uv runs lint and
  tests on it, and CI fails unless every `FROM python:` in the Dockerfile is
  the same minor. Dependabot bumps the FROM only, so move both in its PR (and
  mind the pyiceberg wheel ceiling noted in the Dockerfile).
- **Release**: a `v*` tag triggers a multi-arch (amd64 + arm64) Docker build +
  push to GHCR. After release, bump the image tag in the box chart's
  `values.yaml` via GitOps. `pyproject.toml`'s `version` is the one source of
  the version (`__version__` reads it from the installed package's metadata;
  telemetry reports it): bump it and `uv.lock` (`uv lock`) in a PR, merge,
  then tag that commit `v<version>`. `scripts/check_version.py` refuses a tag
  that differs (release.yml, before anything is built) and, in CI, a version
  below the newest `v*` tag.

## Run report

`report.deliver` runs in `main`'s `finally`, for every outcome. It must never
raise, never change the exit code, and stay bounded in time (README "Run
report to the workspace API"). Every error string goes through
`report.scrub` before it is kept on disk or sent; the report goes only to
`WORKSPACE_API_URL`, the box's own workspace-api, never to a FairTier service.
The JSON keys are the proto field names of
`workspace-api/proto/machine.proto`; a key the proto does not have is refused
by the API, so change both together.

## Correctness invariants (do not regress)

- **Streaming, not buffering.** Compaction rewrites a table by streaming the
  scan through `stream_batches` in `REWRITE_CHUNK_BYTES` chunks — peak memory
  is O(1) in table size. Never reintroduce a whole-table `scan().to_arrow()` or
  a "skip big tables" size cap; both were removed for causing box-wide stalls.
  **And never go back to `scan.to_arrow_batch_reader()`** — it looks like the
  streaming API but `ArrowScan.to_record_batches` `executor.map`s every data
  file up front and keeps each finished file's batches until the consumer gets
  there, so a slow consumer (us: parquet + upload) buffers the whole table.
  That OOM-killed the 1Gi nightly job on 2026-07-31; `stream_batches` and
  `tests/test_compaction.py::test_stream_batches_reads_one_file_at_a_time`
  exist to keep it out. "OOM is a bug, not a small box."
- **Atomic swap, one `replace` snapshot.** The old files (data and delete
  files) go and the new data files come in one snapshot whose operation is
  `replace` (`_ReplaceEverything`): no intermediate snapshot (0.15.0 committed
  a `delete` that left the table empty, then an `append`), and readers that
  follow appends do not take the compaction for new rows
  (`test_the_swap_is_one_replace_snapshot`). Its manifest list is the
  rewrite's manifest alone: no DELETED entries for what it removed, and no
  carried-over manifest of an earlier delete's DELETED entries, because the
  sweep counts DELETED entries as references and would never free those files
  (`test_files_an_earlier_delete_removed_are_released_after_a_compaction`).
  A crash before commit leaves the
  table completely untouched (only orphan parquet in storage, which the sweep
  below reclaims).
- **The sweep refuses before it deletes.** `orphans.py` is the only code here
  that removes files, so every ambiguity resolves to *keep*: it subtracts a
  superset (every retained snapshot, every manifest, every entry including
  `DELETED` ones, every metadata JSON, every statistics file), it aborts the
  whole table on any read error or an empty reference set, it never touches a
  file younger than `ORPHAN_MIN_AGE_SECONDS` (a concurrent writer's in-flight
  upload is unreferenced by construction), it caps deletions per table, and it
  ships in `dry-run`. Never make `delete` the default, never narrow the
  reference set to the *current* snapshot (that is the time-travel window —
  `test_a_retained_snapshots_files_survive_a_compaction`), and never let a
  partially-read manifest reach the delete list
  (`test_an_unreadable_manifest_deletes_nothing`). The reference set comes from
  the metadata loaded at the start of the table, so before deleting it asks the
  catalog again and deletes nothing without an answer
  (`test_a_catalog_lost_after_the_load_deletes_nothing`,
  `test_a_file_committed_since_the_load_is_not_deleted`). Keys are opaque
  strings: never compare a reference only through `parse_location` /
  `normalize`, which read it as a URL and cut it at `?` or `#` (a live
  `x#1.parquet` was deleted that way). References go in under `spellings`, a
  listed key that does not `round_trips` is kept and reported, and a location
  that does not is refused
  (`test_a_live_file_whose_key_is_not_a_url_survives_an_armed_sweep`).
- **The verifier never deletes, and never passes vacuously.** A box is armed on
  the strength of `verify.py`, so it calls `find_orphans` and never
  `sweep_table` — `ORPHAN_SWEEP_MODE=delete` must not leak into it
  (`test_verify_deletes_nothing_even_when_armed`) — and it must FAIL when the
  orphan set intersects the live set
  (`test_a_live_file_in_the_orphan_set_fails`), or it proves nothing. Its
  read-back skips to the oldest snapshot that actually plans files (an oldest
  retained snapshot can be a truncate, which makes "the oldest snapshot
  survived" vacuous) and counts rows through `stream_batches`, never
  `scan().to_arrow()`.
- **An unavailable catalog is retried; a lost race is not.** `commit_swap`
  re-offers the finished rewrite to a catalog that did not answer (connection
  error, 5xx) because the rewrite is the expensive half and the commit is one
  HTTP call. It must never retry a lost race (`_LOST_RACE`), and must never rebase the swap onto a
  snapshot a concurrent writer produced — the swap replaces every live
  file, so that would drop their rows
  (`test_a_concurrent_write_during_the_retry_is_not_clobbered` for our retry,
  `test_the_inner_retry_does_not_clobber_a_concurrent_writer` for pyiceberg's).
  Pyiceberg's own retry does rebase, and misses a racing delete in a snapshot
  labelled `append` or `replace`, so `_without_inner_retry` turns it off for the
  swap (`test_a_racing_delete_is_not_undone_whatever_its_label`). Both
  `_LOST_RACE` types must stay classified as `conflict`, never `failed`: contention is
  normal and must not page. On a state-unknown 5xx it re-reads the table
  before believing the commit failed. Both retries act only on an exception,
  so every catalog HTTP call must be bounded: open the catalog through
  `open_catalog` / `catalog_properties` (`BoundedRestCatalog`, default 60 s of
  silence), never a bare `load_catalog(type="rest")`, which waits forever on a
  half-open connection (`tests/test_catalog_http.py`). The verifier opens and
  reads the catalog the same way.
- **Catalog reads are retried; the sweep's re-check is not.** `CatalogPatience`
  retries the walk's reads (`load_catalog`, the listings, `load_table`) on an
  unavailable catalog, within one sleep budget for the whole run, so a dead or
  flapping catalog costs one round of backoff, not one per table
  (`test_the_sleep_budget_is_per_run_not_per_read`). Never route a write, or
  the orphan sweep's pre-delete `load_table` in `_still_orphans`, through it:
  no answer there must still delete nothing.
- **Deletes are applied by us, by path, and checked by count.** The rewrite
  never uses PyIceberg's delete matching (`task.delete_files`), which misses
  real deletes: `plan_deletes` reads every manifest entry (DELETED ones too)
  and maps each live position delete to the live data files it names (equal
  `file_path` bounds that end in a data file's name, as DuckDB 2.0 writes
  them, else the file's `file_path` column), `stream_batches` drops those
  positions, and the rewrite must read and write exactly the rows the
  manifests say survive (record counts less distinct in-range positions) or
  it raises before the commit
  (`test_a_reader_that_misses_a_delete_commits_nothing`). A delete is applied
  only where it spells the data file's `file_path` exactly (as the spec, Java
  and PyIceberg match); `_key` (`normalize_literal`, never `normalize`, which
  cuts at `?`/`#`) folds schemes and slashes only to *notice* a delete that
  reaches a file, which is then a refusal
  (`test_a_delete_that_spells_a_live_path_differently_is_not_applied`). The
  scan must have planned every live data file of the manifests, since the swap
  removes them all (`test_a_scan_that_misses_a_live_file_rewrites_nothing`). The swap's `_ReplaceEverything`
  leaves every DELETES manifest out, so a compacted table has no delete files;
  that is safe only because the commit asserts the snapshot the rewrite read
  (`test_a_delete_committed_during_the_rewrite_survives`). A table with at
  least `MIN_DELETE_FILES` is due whatever the small-file gates say.
- **Safe skips, checked before any write.** `plan_deletes` refuses (a reason
  string, `unsupported`) unless the table is v2 (the swap cannot commit v3),
  has no equality deletes (nothing on a workspace writes them; they match by
  value), every data entry decoded, every live delete is a position delete
  this job can read, and every live data file a delete names agrees with it
  under the spec: not newer than the delete and in its partition. DuckDB
  applies a position delete by path alone; where the spec would not, engines
  already disagree and the job does not pick
  (`test_unmatched_delete_files_are_skipped`,
  `test_a_live_path_named_by_an_old_delete_still_blocks`). A delete aimed at no
  live data file is dead (truncate, replace, the dlt merge's copy-on-write),
  whatever the sequence numbers: never read, dropped by the swap
  (`test_deletes_a_rewrite_left_behind_do_not_block_and_rows_survive`). Never
  bring a sequence-number clause back for dead deletes: it blocked every
  merged table forever. `delete_files_reason` keeps the 0.13-0.14 question
  ("does a live delete apply?") for `scripts/detect_delete_exposure.py`, which
  repeats it; `tests/test_detect.py` holds the two to the same answers. A read
  error stays `failed`, never a skip; a manifest that reads but that PyIceberg
  cannot parse, `UndecodableManifest`, is a skip here and a refusal in the
  sweep. Tables whose manifest entries PyIceberg mis-decodes (DuckDB 1.x's
  Iceberg writer — `status` holds the snapshot id, `sequence_number` is null,
  so the swap's delete manifest is rejected at commit; DuckDB 2.0.1's decode
  fine) are skipped for compaction but still get (metadata-only) snapshot
  expiry. Both gates run *before* the rewrite: a skip discovered at commit time
  costs a full table rewrite into orphan parquet, every night, forever. The
  manifest gate also runs *before the size gates*, so `unsupported` counts a
  property of the table rather than of tonight's thresholds — behind them,
  lowering `SMALL_FILE_MAX_BYTES` silently took a box's count 2 → 0 with
  nothing fixed (`test_unrewritable_manifest_is_reported_even_when_not_a_candidate`).
- **Direct S3 IO.** `table.io` is replaced with a direct-credential
  `PyArrowFileIO` after `load_table()` to sidestep Lakekeeper's forced
  `S3V4RestSigner` (a known PyIceberg async-s3fs bug). `table.refresh()` puts
  the catalog's IO back, and that one needs `s3fs`, which the image lacks: use
  `_refresh`.
