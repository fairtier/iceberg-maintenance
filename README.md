# iceberg-maintenance

[![CI](https://github.com/fairtier/iceberg-maintenance/actions/workflows/ci.yml/badge.svg)](https://github.com/fairtier/iceberg-maintenance/actions/workflows/ci.yml)
[![License](https://img.shields.io/github/license/fairtier/iceberg-maintenance)](LICENSE)

Nightly [Apache Iceberg](https://iceberg.apache.org/) table maintenance for a
[FairTier](https://fairtier.com) box warehouse: **small-file compaction**,
**snapshot expiry** and an **orphan-file sweep**, run as a Kubernetes CronJob
against the on-box
[Lakekeeper](https://lakekeeper.io/) catalog.

This is the baked-image form of what used to be a `pip install pyiceberg` at
job start inside the box chart. The per-run install was the single biggest
CPU/IO spike of the nightly job on a small (2‑vCPU) box; shipping a prebuilt
`ghcr.io/fairtier/iceberg-maintenance` image removes it. The Helm chart that
schedules it lives in the FairTier monorepo at
`apps/box/iceberg-maintenance/`, and the full design is in
`docs/plans/iceberg-maintenance.md` there.

## What it does

For every table in the warehouse:

1. **Compaction** — when a table has accumulated at least `MIN_INPUT_FILES`
   small (`< SMALL_FILE_MAX_BYTES`) data files *and* those small files are a
   meaningful share of the table (`≥ REWRITE_MIN_SMALL_FRACTION` by bytes), the
   table is rewritten. The rewrite **streams** the scan (`stream_batches`, one
   data file open at a time) through a chunked read → write
   (`REWRITE_CHUNK_BYTES` per flush), so peak memory is **O(1) in table size** —
   there is no size cap, and the job cannot OOM on a large table. The swap (drop
   every old data file and every delete file, add the new ones) is a single
   atomic Iceberg snapshot with the operation `replace`, the one Iceberg names
   for compaction: no intermediate snapshot with an empty table to time-travel
   to, and readers that follow a table by its appends skip it, since no row is
   new.

   **Delete files are applied, then dropped.** DuckDB writes `DELETE`,
   `UPDATE` and `MERGE` as merge-on-read position deletes (so do dbt's
   `delete+insert` and `merge` incremental models), one delete file per data
   file a statement touches, and every reader then plans over all of them. The
   rewrite drops the rows they name itself, by path, from the delete files'
   own `file_path`/`pos` columns, and the swap leaves the delete files out, so
   a compacted table has none. A table carrying at least `MIN_DELETE_FILES`
   delete files is rewritten whatever the small-file gates below say. Before
   committing, the job checks that the rows it read and wrote equal what the
   manifests and the delete files say survive (every file's record count less
   its distinct deleted positions); a mismatch fails the table, commits
   nothing, and leaves only orphan parquet. Tables where that cannot be done
   the way every reader would are skipped, see
   [Deliberately not handled](#deliberately-not-handled).

   A rewrite also has to be worth it. A data file holds one partition, so a table
   with one small file in each of 400 partitions would come out as it went in. The
   job estimates how many files it could save at most, and leaves the table alone,
   counted as healthy, if that is less than `MIN_INPUT_FILES - 1` (what
   `MIN_INPUT_FILES` files of an unpartitioned table save). It also leaves a table
   alone if nothing was written since it last compacted it, which the snapshot
   summary records as `iceberg-maintenance.compacted`. So changed settings reach
   such a table only after its next write. Data from before a table was
   repartitioned is rewritten into the new partitions, which can leave more files
   than there were; that happens once.

   > PyIceberg's own `scan.to_arrow_batch_reader()` is *not* lazy despite the
   > name: it `executor.map`s every data file up front and holds each finished
   > file's batches until the consumer catches up, i.e. O(table size). Using it
   > OOM-killed the nightly job on a 1Gi box (0.1.0); `stream_batches` drives
   > the sequential path instead, and a test pins the invariant.
2. **Snapshot expiry** — snapshots older than `MAX_SNAPSHOT_AGE_MS` (the
   customer-visible time-travel window) are expired, keeping the newest
   `MIN_SNAPSHOTS_TO_KEEP` regardless of age and never touching branch heads or
   tags. This is metadata-only.
3. **Orphan-file sweep** — the storage half expiry cannot do. Everything under
   the table's location is listed, every file any *retained* snapshot can still
   reach is subtracted, and what is left — if it is older than
   `ORPHAN_MIN_AGE_SECONDS` — is reported, and deleted only when
   `ORPHAN_SWEEP_MODE=delete`. It runs **after** expiry, so it sees the
   snapshots that pass just let go of. See [Orphan-file sweep](#orphan-file-sweep)
   below, because this is the one thing here that deletes.

The three are per-table and independent; a failure or skip on
one table never blocks the others, and a commit lost to a concurrent dlt load
is logged and retried next run (Iceberg optimistic concurrency — never
corrupted data).

> **A commit refused because the catalog is down is retried on the spot**
> (`COMMIT_MAX_ATTEMPTS`, exponential backoff). The rewrite is minutes of
> streaming and gigabytes through object storage; the commit is one HTTP call.
> A box lost a finished 1.4 GiB rewrite to a single `Connection refused` while
> Lakekeeper was crashlooping, and it became 1.4 GiB of orphans no OSS tool can
> sweep. Two things the retry will not do: retry a **lost race**
> (`CommitFailedException` — the rewrite is stale, yield; pyiceberg's own inner
> retry, which would rebase instead, is switched off for the swap), or re-aim
> the swap at a snapshot a **concurrent writer** produced (the swap replaces
> every live file, and rebasing it onto someone else's snapshot would silently
> drop their rows). A `500`/`502`/`504` says *state unknown*, so
> the retry re-reads the table first: if the swap landed and only the response
> was lost, it stops there rather than minting a second identical snapshot.

> **So is a catalog read** (`CATALOG_MAX_ATTEMPTS`, the same doubling
> backoff): the catalog's own start (its config and the token), the namespace
> and table listings, and each table's load. They are idempotent, so a retry
> re-asks a question and writes nothing, and a `4xx` is an answer, never
> retried. The wait-for-catalog gate only proves the catalog answered before
> the run: on a box that stalled two minutes into one, the authorizer behind
> the catalog stopped answering (`503 AuthorizationBackendError`) and the token
> endpoint flapped `502`/`503` for about three minutes, and both attempts of
> the Job failed, the second in `load_catalog` 90 s after the first. The
> sleeping is budgeted per run: all reads together wait at most two full rounds
> of the backoffs (about 7.5 min by default), so a catalog that is really
> gone, or flaps on every read, costs that once, not once per table, and an early blip still leaves a full
> round for a later outage; after it
> each read is asked once. The sweep's re-check just before it deletes is
> deliberately not retried: no answer there still deletes nothing.
>
> **Neither retry can act on a call that never returns**, and PyIceberg's REST
> catalog sets no HTTP timeout, so a connection the catalog stopped answering
> without closing (a stalled node, a half-open socket) used to hang the run
> for good, and with `concurrencyPolicy: Forbid` the nights after it. Every
> catalog call (the token, the config, the listings, the loads, the commit)
> now gives up after `CATALOG_HTTP_TIMEOUT_SECONDS` of silence and raises a
> timeout, which both retries treat like a refused connection. It bounds
> silence, not a slow answer that is still arriving (nor a hung DNS lookup,
> which happens before the connect timeout starts). A commit that timed out
> may have landed, so the commit retry re-reads the table first, as after a
> lost `5xx` response. `python -m iceberg_maintenance.verify` opens the catalog
> the same way and retries its listings and loads the same way.

### Orphan-file sweep

Snapshot expiry is metadata-only, so on its own it frees **nothing**.
Compaction is worse than nothing for storage: every rewrite replaces a
generation of data files, and the generation it replaced is unreferenced the
moment the swap commits — but still paid for, forever. A rewrite whose commit
is *lost* orphans its output without even buying a compaction: one box streamed
107 fresh parquet files (~1.4 GiB) and then lost the commit to a crashlooping
catalog.

No OSS tool does this — Lakekeeper's `remove_orphan_files` queue is
Enterprise-only, PyIceberg's implementation (PR #1958) never merged, everything
else is JVM — so `orphans.py` does it, written as a set of refusals:

- **A superset is subtracted.** Every snapshot in the metadata (not just the
  current one — time travel is a product promise), every manifest of every
  snapshot, every manifest entry including `DELETED` ones, every metadata JSON
  in `metadata_log`, every statistics file. When in doubt a file is kept.
- **Any surprise aborts that table.** An unreadable manifest, a listing that
  errors, an empty reference set, or a location shallow enough to be a bucket
  root ends the sweep for that table having deleted nothing. There is no
  partial-knowledge path that deletes.
- **The catalog has the last word.** The table was loaded before compaction and
  expiry ran, and manifests are read straight from object storage, so nothing
  else would notice a catalog that went away halfway through. An armed sweep
  asks it again just before deleting: no answer means nothing is deleted and
  the run fails, and whatever was committed since the load is kept. (One question
  per table per run. It is not repeated during a long delete pass.)
- **Age, not just reachability.** Nothing younger than `ORPHAN_MIN_AGE_SECONDS`
  is ever removed: a concurrent writer's in-flight upload is unreferenced by
  construction, and the reference set is read *before* the listing.
- **A blast-radius cap.** `ORPHAN_MAX_DELETES` files per table per run. It
  truncates rather than aborts (the next run takes the rest) and logs when it
  bites — a silent cap reads as "swept clean" when it is not.
- **Keys are compared as they are.** PyIceberg reads a location as a URL,
  which cuts it at `?` or `#` and drops tabs and newlines: before 0.13.1 a
  reference to `s3://b/t/data/x#1.parquet` reached the reference set as
  `b/t/data/x`, so the live file looked unreferenced and an armed sweep deleted
  it. A reference now counts under its literal key *and* under PyIceberg's
  reading of it; a listed key that PyIceberg would read as something else
  (`?`, `#`, tab, CR or LF in it) is never judged: it is kept, named in the
  outcome and a warning, and counted in
  `iceberg_maintenance_orphan_files_unexamined`; and a table whose location
  holds one of those characters is refused, because its listing would start in
  another directory.
- **Off unless armed.** The default is `dry-run`: it measures and reports.
  `ORPHAN_SWEEP_MODE=delete` is a deliberate, per-deployment decision taken
  after a run's report has been read **and the live set has been checked
  against it on that deployment** — see the verifier below.

Even in `dry-run` the numbers are worth having on their own — until this
existed, nothing anywhere said how much orphaned parquet a warehouse was
paying for.

**A night that finds a whole table's worth is usually expiry, not a leak.**
PyIceberg's snapshot expiry deletes no files, so an armed sweep is the storage
half of expiry. A file becomes an orphan the night the last retained snapshot
that reaches it expires: every snapshot whose manifests list it, the `DELETED`
entry of the overwrite that replaced it included (see above), has left both
the `MAX_SNAPSHOT_AGE_MS` window and the newest `MIN_SNAPSHOTS_TO_KEEP`. On a
table rewritten whole and rarely (a monthly `replace` load), the floor is what
holds old copies, so how many it holds depends on how many snapshots each
write commits: a plain PyIceberg overwrite commits two (a `delete` and an
`append`), so the default floor of 5 keeps about three copies, while a load
that commits more snapshots than the floor (a streamed load, one append per
chunk, hundreds of snapshots) pushes everything older out of the floor at once.
Even then a copy goes in two steps. The next run frees what only the older
snapshots reached (say, the previous load's own files, which compaction had
replaced); but the copy the load itself replaced stays referenced by the
`DELETED` entries of the load's opening `delete` snapshot, which the window
keeps, and is freed by the first run after that snapshot is older than
`MAX_SNAPSHOT_AGE_MS` (7 days by default). Either way the freed files are far
older than `ORPHAN_MIN_AGE_SECONDS`, so an armed run finds **and deletes** a
whole copy of the table in one pass, and nothing the night after. None of this
is a backlog: the thing to watch is what a run found and did **not** delete
(`ORPHAN_MAX_DELETES`, a failed delete) growing run over run.

### The verifier — `python -m iceberg_maintenance.verify`

Arming is per warehouse, so the proof has to be per warehouse: that on *these*
objects, the files nothing references and the files everything reads are two
disjoint sets. A warehouse written by an engine we have not met is not covered
by another one's proof — DuckDB's Iceberg writer already decodes differently
enough to make compaction unsafe on the tables it wrote.

`verify.py` is that proof, and it is **read-only by construction**: it calls
`find_orphans`, never `sweep_table`, so no value of `ORPHAN_SWEEP_MODE` —
including `delete` — makes it remove anything.

```bash
python -m iceberg_maintenance.verify [--table ns.name ...] [--read-back]
```

Per table it asserts that the live data files are all referenced, that none of
them is in the orphan set, and that the current `metadata.json`, manifest list
and manifests are not either; it prints the listed/referenced/orphan counts
with the bytes split by prefix, and exits **1** if anything failed or the sweep
refused. `--read-back` additionally reads the table at HEAD and at the oldest
snapshot **that actually has data** — the oldest retained snapshot can be a
truncate that plans zero files, which makes "the oldest snapshot survived" a
vacuous pass — checking every planned file still exists, and counting rows
through `stream_batches` rather than `scan().to_arrow()` (which is an OOM, not
a read-back).

Run it before arming a deployment, and again after that deployment's first
armed run.

### Deliberately not handled

- **Delete files the table's readers would not all apply alike** — skipped
  loudly (`unsupported`), snapshot expiry still runs. Which deletes a table
  has is read from the current snapshot's manifests, never from the summary's
  `total-delete-files` (absent on tables DuckDB 1.5.3/1.5.4 wrote, stale after
  a truncate) or PyIceberg's matching of deletes to data files (it matches
  DuckDB 1.5.x deletes on a partition-evolved table to nothing). Trusting
  either once let a rewrite bring deleted rows back. Compacted only if all of
  this holds (`plan_deletes`):
  - a format v2 table (the swap cannot commit v3, v1 has no deletes);
  - no equality deletes, removed or not. Nothing on a workspace writes them:
    DuckDB 2.0.1 writes position deletes only, and dlt and PyIceberg rewrite
    data files instead;
  - every data entry decoded, and every manifest parsed;
  - every live position delete readable here: parquet, or pinned to one data
    file by equal `file_path` bounds that end in a data file's name (DuckDB 2.0
    writes them so; a bound cut to 16 characters does not), and naming no null
    path;
  - every live data file such a delete names is one the spec applies it to:
    not newer than the delete (sequence numbers) and in its partition. DuckDB
    applies a position delete by path alone, the spec and so Java and
    PyIceberg only under those two conditions; where they differ (DuckDB 1.5.x
    on a repartitioned table, or a file re-added at a path an old delete
    names) the engines already disagree about the table and no rewrite can
    pick for them.

  A position delete aimed at no live data file removes no row, whatever the
  sequence numbers: what a truncate, a replace or a copy-on-write rewrite of
  the files it named (the dlt merge) leaves behind. It is not read, and the
  swap drops it with the rest. A manifest or delete file that cannot be read
  fails the table (`failed`, non-zero exit, no heartbeat) with nothing written.

  `scripts/detect_delete_exposure.py` is the read-only check for what older
  images did: it reports per table whether a rewrite may already have undone
  deletes, unconfirmed, or still would. It is not in the image; its docstring has
  the verdicts and how to run it.

  From 0.15.0 the swap also drops the dead delete files that are this
  script's evidence: once a table compacts, its current snapshot no longer
  shows what an old rewrite left, and expiry removes the older snapshots that
  do within `MAX_SNAPSHOT_AGE_MS`. On a box that never ran the script, run it
  before that image arrives.

  **Rollout — known limits** (from 0.11.0, when the skip came in). That image stopped new damage; it does not detect
  old damage. A table an older image already rewrote has its deletes dead, so
  it compacts normally, stays out of `tables_unsupported`, and nothing alerts.
  And the nightly expiry (`MAX_SNAPSHOT_AGE_MS`, 7 days by default) removes its
  pre-rewrite snapshot, the only recovery point. So run the script on each box
  *before* deploying this image, and keep the JSON (`--json`). For any table flagged `SUSPECTED_DAMAGE` or `NEEDS_HUMAN_CHECK`, raise
  `MAX_SNAPSHOT_AGE_MS` on that box until someone has decided. A snapshot is
  expired only when it is older than that and outside the newest
  `MIN_SNAPSHOTS_TO_KEEP`, so this holds the snapshot however many commits follow.
  It applies to every table in the warehouse, it lengthens the customer-visible
  time-travel window, and it cannot bring back a snapshot already expired. The
  chart value is `expiry.maxSnapshotAgeMs`, which the root chart has no per-box
  parameter for, and the box's Application self-heals, so a per-box override needs
  one added first.
- **Tables whose manifests PyIceberg can't decode** — on tables written by
  DuckDB's Iceberg writer, PyIceberg reads the manifest *entry header* wrong:
  `status` comes back holding the snapshot id and `sequence_number` is `None`
  (the `data_file` half decodes fine, so reads and scans are unaffected).
  Rewriting entries we can't read faithfully would be reckless, and the commit
  rejects them anyway (`Only entries with status ADDED can have null sequence
  number`), so compaction skips those tables — checked **before** any parquet
  is written, since discovering it at commit time means a whole table rewritten
  into orphan files for nothing. Snapshot expiry still runs.

  One shape PyIceberg cannot parse at all: DuckDB 1.5.4 deleting from a table
  partitioned by `(g)` and later by `(g, h)`, with data under both, writes a
  manifest that names one partition field twice. Compaction counts that table as
  `unsupported` and the orphan sweep refuses it, since what it references is
  unknown.

  The check also runs **before the size gates**, so it is asked of every table
  and not only of the ones tonight's thresholds elected for a rewrite. Whether
  PyIceberg can decode a table is a property of the engine that wrote it, and
  a count that moves when you tune `SMALL_FILE_MAX_BYTES` is not measuring it:
  lowering that threshold 32 MiB → 8 MiB on a production box took
  `tables_unsupported` from 2 to 0 with the interop bug exactly where it was,
  because the two affected tables (~8.5 MiB per file) stopped clearing
  `MIN_INPUT_FILES` and returned "healthy" one gate earlier.

  This is not a rare edge: **every table a dbt model materializes through
  DuckDB lands this way**, so a warehouse's un-compactable share grows with its
  transformation layer, not with anything the operator did. It stayed invisible
  until 2026-08-13 because expiry still ran and the run reported "0 errors" —
  which is why both cases above are now **counted** and published as
  `iceberg_maintenance_tables_unsupported`, distinct from both a success and a
  failure. Neither is a run error, and neither is fine.

## Usage

```bash
docker run --rm \
  -e CATALOG_URI=http://lakekeeper:8181/catalog \
  -e WAREHOUSE=default \
  -e OIDC_CLIENT_ID=... \
  -e OIDC_CLIENT_SECRET=... \
  -e OIDC_TOKEN_URL=https://auth.example/api/login/oauth/access_token \
  -e AWS_ENDPOINT_URL=https://s3.example \
  -e AWS_ACCESS_KEY_ID=... \
  -e AWS_SECRET_ACCESS_KEY=... \
  -e AWS_REGION=auto \
  ghcr.io/fairtier/iceberg-maintenance:latest
```

Exit code is `0` when every table was processed cleanly, `1` if any table hit a
non-transient error (compaction/expiry commit conflicts are transient and do
not fail the run).

## Configuration

All configuration is via environment variables (injected by the box Helm
chart). Defaults mirror that chart's `values.yaml`.

### Required

| Variable              | Description                                                            |
|-----------------------|------------------------------------------------------------------------|
| `CATALOG_URI`         | Lakekeeper Iceberg REST catalog URL (e.g. `http://lakekeeper:8181/catalog`) |
| `WAREHOUSE`           | Lakekeeper warehouse to maintain                                       |
| `OIDC_CLIENT_ID`      | OAuth2 client id — a Lakekeeper principal with `describe`, `select` and `modify` on the warehouse (no `create` needed) |
| `OIDC_CLIENT_SECRET`  | OAuth2 client secret                                                   |
| `OIDC_TOKEN_URL`      | OAuth2 token endpoint (Casdoor)                                        |
| `AWS_ENDPOINT_URL`    | S3-compatible endpoint for **direct** data-file IO (bypasses the catalog's forced signer — see below) |
| `AWS_ACCESS_KEY_ID`   | Storage access key                                                     |
| `AWS_SECRET_ACCESS_KEY` | Storage secret key                                                   |

### Optional

| Variable                     | Default        | Description                                                                 |
|------------------------------|----------------|-----------------------------------------------------------------------------|
| `AWS_REGION`                 | `auto`         | S3 region (`auto` for Cloudflare R2)                                        |
| `SMALL_FILE_MAX_BYTES`       | `8388608`      | A data file below this counts as "small". Judges *on-disk parquet* bytes while `REWRITE_CHUNK_BYTES` bounds *in-memory Arrow* bytes — keep it below the compacted output size or every rewrite re-qualifies its own output (see `config.py`) |
| `MIN_INPUT_FILES`            | `8`            | Compact only when a table has at least this many small files               |
| `MIN_DELETE_FILES`           | `8`            | Compact a table carrying at least this many delete files, whatever `MIN_INPUT_FILES` and `REWRITE_MIN_SMALL_FRACTION` say (deletes applied, delete files dropped). Below it, deletes are applied and dropped only when the small-file gates elect the table |
| `REWRITE_MIN_SMALL_FRACTION` | `0.3`          | Write-amplification gate: rewrite only when small files are ≥ this fraction of the table by bytes |
| `COMMIT_MAX_ATTEMPTS`        | `5`            | Offers of the finished rewrite to an *unavailable* catalog before giving up. A lost commit race is never retried |
| `COMMIT_RETRY_BACKOFF_SECONDS` | `15`         | First backoff between those attempts; doubles (15s, 30s, 60s, 120s) |
| `CATALOG_MAX_ATTEMPTS`       | `5`            | Attempts of each catalog read (the catalog's start, the listings, a table's load) against an *unavailable* catalog. All reads together sleep at most two full rounds of the backoffs per run; after it each read is asked once. A `4xx` is never retried |
| `CATALOG_RETRY_BACKOFF_SECONDS` | `15`        | First backoff between those attempts; doubles (15s, 30s, 60s, 120s) |
| `CATALOG_HTTP_TIMEOUT_SECONDS` | `60`         | How long one catalog HTTP call may wait in silence (to connect, or for the next bytes of a response) before it fails as a timeout, which the two retries above take as an unavailable catalog. Must be above zero |
| `REWRITE_CHUNK_BYTES`        | `134217728`    | Streaming chunk size — the **only** thing that sets peak rewrite memory (constant in table size), and the approximate output data-file size |
| `MAX_SNAPSHOT_AGE_MS`        | `604800000`    | Time-travel window; snapshots older than this are expired (7 days)         |
| `MIN_SNAPSHOTS_TO_KEEP`      | `5`            | Retention floor: always keep the newest N snapshots regardless of age      |
| `ORPHAN_SWEEP_MODE`          | `dry-run`      | `off`, `dry-run` (find and report) or `delete` (actually remove). A value that is none of the three fails the run rather than defaulting |
| `ORPHAN_MIN_AGE_SECONDS`     | `604800`       | Never delete a file younger than this, however unreachable it looks (7 days) |
| `ORPHAN_MAX_DELETES`         | `1000`         | Blast-radius cap, per table per run. Truncates loudly; the next run takes the rest |
| `TEXTFILE_PATH`              | *(unset)*      | Write the run's numbers here as a node_exporter textfile — see below. Unset writes nothing |
| `WORKSPACE_API_URL`          | *(unset)*      | The box workspace-api's internal port (e.g. `http://workspace-api:8081`): send the run report there — see below. Unset sends nothing |
| `REPORT_OUTBOX_DIR`          | *(unset)*      | Directory on a volume that outlives the pod, where undelivered reports wait for the next run. Unset keeps them in memory only |

### Run report to the workspace API

With `WORKSPACE_API_URL` set, every run ends by sending one summary to the
box's own workspace-api (`machine.v1.MaintenanceReportService/ReportMaintenanceRun`
on its internal port), which its machine status shows (Console, MCP
`machine_status`): the run's id, start and end, `status` (`success`; `partial`
when the walk finished with failed operations; `failed` when it stopped early,
with the reason), the sweep's mode, and the counts (tables, failed operations,
un-compactable tables, files compacted in and out, snapshots expired, orphan
files and bytes found, deleted, unexamined, refused tables), plus one entry per
table (at most 1000) with its three outcomes, its counts and its first error.
It is sent for a failed run too: that is the report that matters most. The
token is a client-credentials grant of the same OIDC client the run uses for
the catalog, so the API's internal port has to admit that client's
application: workspace-api 0.73.0 and later admits its
`INTERNAL_MAINTENANCE_APP` (default `iceberg-maintenance`, which a FairTier
machine creates for this job) to this one RPC and nothing else. A client it
does not admit gets `permission_denied`, and the report waits in the outbox.
It is box-local: nothing goes anywhere but that URL.

Error text is scrubbed before it is kept or sent (`report.scrub`): the run's
own secrets (OIDC client secret, S3 key pair) and their URL-encoded forms, URL
userinfo, bearer tokens and presigned-URL signatures become `***`, and it is
put on one line and cut to 500 characters. The API cuts and redacts again.

A report the API does not take is kept, as the dlt-worker keeps its run
reports: it is written to `REPORT_OUTBOX_DIR` (one `<run id>.json`, mode 0600,
written atomically) before it is sent and removed once the API took it or
refused it for good (HTTP 400). Tonight's report is tried three times, 10 s
and 30 s apart; then what earlier runs kept, oldest first, once each, and the
first miss ends the turn. Everything else, including `unimplemented` from a
workspace API older than the reports, is kept for the next run. At most 30
reports, none older than 30 days. Delivery never fails the run and never
changes its exit code.

### Observability without a collector (node_exporter textfile)

OTLP below is the richer signal, but it needs a collector on the far end. Set
`TEXTFILE_PATH=/textfile/iceberg_maintenance.prom` and a **clean** run also
writes eight gauges to a file the box's existing node exporter already scrapes:

| Metric | Meaning |
|---|---|
| `iceberg_maintenance_last_success_timestamp_seconds` | When the last error-free run finished |
| `iceberg_maintenance_tables_scanned` | Tables it visited |
| `iceberg_maintenance_tables_unsupported` | Tables it **could not compact at all** |
| `iceberg_maintenance_orphan_files` | Files no retained snapshot can reach |
| `iceberg_maintenance_orphan_bytes` | Object storage those files hold — reported whether or not the sweep is armed to delete them |
| `iceberg_maintenance_orphan_files_deleted` | What the run actually removed (0 in `dry-run`, by design) |
| `iceberg_maintenance_orphan_files_unexamined` | Unreferenced-looking files kept unjudged because their key holds `?`, `#`, tab, CR or LF. Never deleted; non-zero means look at the warning |
| `iceberg_maintenance_orphan_sweep_armed` | 1 when `ORPHAN_SWEEP_MODE=delete` |
| `iceberg_maintenance_orphan_sweep_refused` | Tables whose sweep refused to run |

The last three exist so a backlog can be alerted on at all. A large, flat
`orphan_bytes` is either a fault or a deployment that has (correctly) not been
armed yet, and only `orphan_sweep_armed` tells them apart; `orphan_files_deleted`
separates "capped but draining" from "deleting nothing"; and `orphan_sweep_refused`
is the honesty check on the other two, because a refused table reports **zero**
orphans — so the backlog figure falls when the sweep stops working.

Three things about it are deliberate:

- **A run with any error writes nothing.** `last_success` has to mean last
  success or a staleness alert built on it is a lie, so a failed run leaves
  the previous value standing and lets it go stale.
- **It is written to a temp file and renamed.** The exporter can scrape
  mid-write, and a half-written file fails the parse for the *whole* scrape,
  not just this metric.
- **A failure to write it does not fail the run.** A warehouse that was
  maintained correctly must not be reported as broken because a hostPath was
  not mounted; the staleness alert covers a heartbeat that stops arriving.

`tables_unsupported` is the one worth wiring an alert to. It counts tables
compaction can never run on as things stand — delete files its readers would
not all apply alike, or manifests PyIceberg cannot decode — as distinct from the `skipped` outcome, which is the
write-amplification gate declining a healthy table and is normal every night.
Because the manifest check runs ahead of the size gates, the number answers
"how much of this warehouse can compaction never repair", not "how much of it
did tonight's thresholds happen to look at".
Snapshot expiry still runs on unsupported tables, which is exactly why they
look fine from the outside: one production box carried an un-compactable dbt
staging table for weeks while every run reported "12 tables scanned, 0 errors"
and stamped a success heartbeat.

### Observability (OpenTelemetry)

Off unless a collector is configured: set `OTEL_EXPORTER_OTLP_ENDPOINT` (OTLP
over **HTTP**, so `http://collector:4318`) and the run exports traces and
metrics; leave it unset and every instrumentation call goes through the
OpenTelemetry API's no-op path, costing nothing. `OTEL_SDK_DISABLED=true` and
the rest of the standard `OTEL_*` variables (`OTEL_SERVICE_NAME`,
`OTEL_EXPORTER_OTLP_HEADERS`, `OTEL_RESOURCE_ATTRIBUTES`, …) work as usual;
`service.name` defaults to `iceberg-maintenance` and the warehouse rides along
as the resource attribute `iceberg.warehouse`.

A run is one trace:

```
iceberg.maintenance.run
└── iceberg.maintenance.table                  iceberg.table, iceberg.namespace
    ├── iceberg.catalog.load_table
    ├── iceberg.compact                        iceberg.outcome + the input/small
    │   ├── iceberg.compact.check_deletes        file counts every gate decided on,
    │   │                                        and the delete files (`.delete.*`)
    │   ├── iceberg.compact.plan
    │   ├── iceberg.compact.check_manifests
    │   ├── iceberg.compact.rewrite            one "chunk written" event per flush
    │   └── iceberg.compact.commit               (rows, bytes, files so far)
    ├── iceberg.expire_snapshots               iceberg.outcome, snapshot counts
    └── iceberg.sweep_orphans                  iceberg.orphans.mode/listed/
                                                 files/bytes/deleted/unexamined
```

Catalog HTTP calls (Lakekeeper, the OAuth token endpoint) are traced too, via
`opentelemetry-instrumentation-requests` — without them the trace is our spans
separated by unexplained gaps. Data-file IO goes through PyArrow's C++ S3
client and stays invisible.

| Metric                                          | Type      | Attributes                      |
|-------------------------------------------------|-----------|---------------------------------|
| `iceberg.maintenance.run.duration`              | histogram | `iceberg.outcome` (`ok`/`errors`/`failed`) |
| `iceberg.maintenance.tables.scanned`            | counter   | —                               |
| `iceberg.maintenance.operations`                | counter   | `iceberg.operation`, `iceberg.outcome` |
| `iceberg.maintenance.operation.duration`        | histogram | `iceberg.operation`, `iceberg.outcome` |
| `iceberg.maintenance.compaction.files.rewritten`| counter   | —                               |
| `iceberg.maintenance.compaction.files.written`  | counter   | —                               |
| `iceberg.maintenance.compaction.bytes.rewritten`| counter   | —                               |
| `iceberg.maintenance.snapshots.expired`         | counter   | —                               |
| `iceberg.maintenance.orphans.files.found`       | counter   | —                               |
| `iceberg.maintenance.orphans.bytes.found`       | counter   | —                               |
| `iceberg.maintenance.orphans.files.deleted`     | counter   | — (zero in `dry-run`, which is the point of having both) |

`iceberg.outcome` is the headline label — `compacted`, `healthy`, `skipped`,
`unsupported`, `empty`, `expired`, `nothing`, `clean`, `orphans`, `swept`,
`disabled`, `conflict`, `failed` (see
`Outcome` in `maintenance.py`). Alert on `failed`, and on a standing
`unsupported`; a rising `conflict` means compaction keeps losing the commit
race to concurrent dlt loads. Table names are deliberately **spans-only**,
never metric attributes — the counters answer "did tonight go well", the trace
answers "which table". (The run's closing log line is the exception, and names
the un-compactable tables outright: a count of 1 is only actionable if you
know which one.)

Two things this job does because it is a CronJob and not a server: it
force-flushes both pipelines at exit (a batch process dies long before batched
spans or periodic metrics would export on their own), and it defaults
`OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE` to `delta`, since a fresh
process every night would otherwise make cumulative counters read as a nightly
reset. Setting that variable explicitly still wins.

### Why direct S3 credentials?

Lakekeeper force-overrides clients to `FsspecFileIO` + `S3V4RestSigner`, and
PyIceberg's `S3V4RestSigner` event handler never fires under async s3fs (a
known PyIceberg bug). So after `load_table()` the job replaces `table.io` with
a direct-credential `PyArrowFileIO` built from the `AWS_*` variables — the same
workaround dlt-worker uses via AWS env vars.

## Pinned PyIceberg

`pyiceberg` is pinned **exactly** to `0.11.1` (not a floor). The compaction
rewrite drives two PyIceberg-internal helpers — `_dataframe_to_data_files` to
write a chunk (the released 0.11.1 public API still rejects a reader:
`ValueError("Expected PyArrow table")`) and `ArrowScan`'s sequential
`_record_batches_from_scan_tasks_and_deletes` to *read* one file at a time.
Depending on internals is safe *only* while the version is frozen. When a
PyIceberg release ships `Table.overwrite`/`append` accepting a
`RecordBatchReader`, the hand-rolled write block collapses to
`table.overwrite(stream_batches(scan, tasks))` — note: still **not**
`scan.to_arrow_batch_reader()`, which buffers whole files behind an executor.
See the `AWAITING-UPSTREAM` note in
[`maintenance.py`](src/iceberg_maintenance/maintenance.py).

## Development

```bash
uv sync                        # install deps + dev tools
uv run ruff check .            # lint
uv run ruff format --check .   # format check
uv run ty check                # type check
uv run pytest -v               # tests
uv run python -m iceberg_maintenance   # run (needs the env vars above)
```

## Releasing

Images are published to `ghcr.io/fairtier/iceberg-maintenance` by the
[release workflow](.github/workflows/release.yml) on any `v*` tag
(multi-arch: linux/amd64 + linux/arm64):

```bash
git tag v0.3.0 && git push origin v0.3.0
```

Then bump the image tag in the box chart
(`apps/box/iceberg-maintenance/values.yaml`) via GitOps.
