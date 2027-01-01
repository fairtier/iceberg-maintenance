"""Nightly Iceberg maintenance for a box warehouse: compaction + expiry.

Walks every table in the warehouse and
  1. where a table has accumulated enough small data files, rewrites it by
     streaming the scan straight into fresh data files — no whole-table
     materialization, so peak memory is O(1) in table size and there is no
     size cap (stream_batches -> chunked write; note that PyIceberg's own
     scan().to_arrow_batch_reader() is NOT lazy — see stream_batches);
  2. expires snapshots past the time-travel window (metadata-only: branch
     heads and tags are never expired, and a retention floor of the newest
     snapshots is kept);
  3. sweeps the object storage those two leave behind — files under the
     table's location that no retained snapshot can reach any more (see
     orphans.py; reports by default, deletes only when armed).

Safe against concurrent dlt loads: Iceberg's optimistic concurrency turns a
clash into a failed commit here (logged, retried next night), never corrupted
data. A catalog that is merely *unavailable* is a different thing and is
retried on the spot rather than costing the whole rewrite behind it — see
commit_swap.

Every per-table operation reports an `Outcome` — a label a metric can count
plus the sentence a human reads — and the whole run is one trace when a
collector is configured (see telemetry.py).

Tables with position deletes (DuckDB's DELETE/UPDATE/MERGE, so dbt's
`delete+insert` and `merge` models, are merge-on-read) are compacted too: the
rewrite applies the deletes itself, by path, and the swap drops every delete
file, so the result has none (see plan_deletes). A table that has them is due
once it carries MIN_DELETE_FILES of them, whatever the small-file gates say.

Deliberately NOT handled here, each skipped loudly as `unsupported` (snapshot
expiry still runs — it never touches data files):
  - deletes the table's readers do not all apply alike, equality deletes, and
    delete files on a v3 table — see plan_deletes;
  - tables whose manifests PyIceberg cannot decode faithfully (DuckDB 1.x's
    Iceberg writer) — see unrewritable_manifest_reason.

The full design lives in docs/plans/iceberg-maintenance.md in the FairTier
platform repo.
"""

import gc
import itertools
import logging
import math
import os
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
from typing import Any

import pyarrow
import pyarrow.compute
import pyarrow.parquet as pq
import requests
from opentelemetry.trace import Span, StatusCode
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import (
    CommitFailedException,
    CommitStateUnknownException,
    ServerError,
    ServiceUnavailableError,
    ValidationException,
)
from pyiceberg.expressions import AlwaysTrue

# NOTE: `_dataframe_to_data_files`, `_record_batches_from_scan_tasks_and_deletes`
# (used via ArrowScan in stream_batches) and `_DeleteFiles` (subclassed by
# _ReplaceEverything) are PyIceberg-internal (underscore) helpers. Depending on
# them is deliberate and safe *because the version is pinned* (pyproject.toml
# pins pyiceberg==0.12.0) — internals can't shift under a frozen pin. `_dataframe_to_data_files` is the same function
# `Table.overwrite` calls; we drive it directly to keep the parquet writing
# OUTSIDE the transaction, which the public API does not allow and which the
# commit retry requires (see the long note in compact_table). Revisit on every
# pyiceberg bump.
from pyiceberg.io.pyarrow import (
    ArrowScan,
    PyArrowFileIO,
    _dataframe_to_data_files,
    schema_to_pyarrow,
)
from pyiceberg.manifest import (
    DataFileContent,
    FileFormat,
    ManifestContent,
    ManifestEntryStatus,
)
from pyiceberg.table import TableProperties
from pyiceberg.table.snapshots import Operation, Summary
from pyiceberg.table.update.snapshot import _DeleteFiles, _SnapshotProducer
from pyiceberg.typedef import EMPTY_DICT

from . import orphans, report, telemetry
from .catalog import catalog_properties
from .config import MIB, Config, load_config
from .telemetry import tracer

# pyarrow generates its compute functions at import, so a type checker sees
# none of them.
pc: Any = pyarrow.compute

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("maintenance")


@dataclass(frozen=True)
class Outcome:
    """What one per-table operation did.

    Two audiences, one object: `kind` is the low-cardinality label a dashboard
    counts (`iceberg.outcome` on spans and metrics), `message` is the sentence
    an operator reads in the log. Split so neither has to be derived from the
    other — no dashboard parsing prose, and no prose flattened to fit a label.

    `kind` is a closed vocabulary:

      compacted    the table was rewritten and the swap committed
      healthy      nothing to do — too few small files to bother
      skipped      compaction declined this table for now (write amplification,
                   or a scan that surprised us by yielding no rows)
      unsupported  compaction can never run here as things stand: delete files
                   the table's readers would not all apply alike, equality or
                   v3 deletes, or manifests PyIceberg cannot decode
      empty        no snapshot at all
      expired      snapshots were expired
      nothing      expiry had nothing outside the window and floor
      clean        the orphan sweep found nothing unreachable
      orphans      the orphan sweep found files but is not armed to delete
      swept        the orphan sweep deleted unreachable files
      disabled     the orphan sweep is switched off
      conflict     lost the commit race to a concurrent write; retried next run
      failed       raised

    The counts say what a `compacted` or `expired` outcome did, for the run
    report (report.py); every other outcome leaves them at zero.
    """

    kind: str
    message: str
    files_in: int = 0
    files_out: int = 0
    bytes_in: int = 0
    bytes_out: int = 0
    snapshots_expired: int = 0

    def __str__(self) -> str:
        return self.message


def direct_s3_io(cfg: Config) -> PyArrowFileIO:
    """FileIO with the box's own storage credentials (fairtier-storage).

    The catalog-configured IO can't be used: Lakekeeper forces
    py-io-impl=FsspecFileIO + s3.signer=S3V4RestSigner as server-side
    overrides, and PyIceberg's S3V4RestSigner event handler never fires in
    async s3fs — a known PyIceberg bug. Replacing table.io with a
    direct-credential PyArrowFileIO after load_table() is the established
    workaround (dlt-worker sidesteps the same bug via AWS env vars).
    """
    return PyArrowFileIO(
        {
            "s3.endpoint": cfg.aws_endpoint_url,
            "s3.access-key-id": cfg.aws_access_key_id,
            "s3.secret-access-key": cfg.aws_secret_access_key,
            "s3.region": cfg.aws_region,
        }
    )


def release_memory() -> None:
    """Return arena memory to the OS between tables.

    The per-table rewrite streams (O(1) in table size), but pyarrow still
    parks freed buffers in its memory pool and Python holds onto arena pages,
    so absent this the run's RSS creeps up as a high-water mark across a
    many-table warehouse rather than settling back down (the dlt-worker hit
    the same post-run high-water). Cheap enough to call unconditionally after
    every table.
    """
    gc.collect()
    try:
        pyarrow.default_memory_pool().release_unused()
    except Exception:
        # Best-effort — release_unused is an optimization, never fatal.
        log.debug("pyarrow release_unused failed (ignored)", exc_info=True)


def all_namespaces(catalog, patience: "CatalogPatience | None" = None):
    """Namespaces at every depth (Lakekeeper allows nesting; dlt stays flat)."""
    ask = patience.call if patience else _ask_once
    out = []
    stack = list(ask("list namespaces", catalog.list_namespaces))
    while stack:
        ns = stack.pop()
        out.append(ns)
        stack.extend(
            ask(f"list namespaces in {'.'.join(ns)}", catalog.list_namespaces, ns)
        )
    return out


def _ask_once(_what: str, fn: Callable, *args):
    return fn(*args)


def stream_batches(scan, tasks, deletes=None):
    """Yield the scan's record batches lazily — one data file, one batch at a time.

    Deliberately NOT `scan.to_arrow_batch_reader()`. Despite the name (and its
    docstring promising "less memory ... a RecordBatch is read one at a time"),
    0.11.1's `ArrowScan.to_record_batches` does:

        executor.map(lambda task: list(batches_of(task)), tasks)

    `Executor.map` submits EVERY file up front, each worker materializes one
    whole data file's batches into a list, and the results of finished futures
    sit in memory until the consumer reaches them. Our consumer — parquet
    encode + upload to object storage — is far slower than the readers, so
    those buffered lists pile up toward the whole table: peak memory is O(table
    size), not O(batch), and no chunk size can bound it. That is what
    OOM-killed the nightly job on a box at its 1Gi limit on 2026-07-31 (RSS
    pinned at the cap, node into swapless thrash, no log line naming the table
    it died on).

    Driving `_record_batches_from_scan_tasks_and_deletes` gives byte-identical
    batches (same projection, same delete handling, same `.cast` to the
    projected schema as `to_arrow_batch_reader` applies) from a plain
    generator: one file open at a time, one batch in flight, and the reader
    only advances when we ask for the next batch.

    Deletes are never PyIceberg's matching (`task.delete_files`), which misses
    some (see plan_deletes). `deletes`, when given, is called with each task
    as the reader reaches it and returns the row positions to drop from that
    file, or None; PyIceberg then drops them as it would its own. Without it
    nothing is dropped: right for a read that counts what the data files hold
    (verify.py), and for a table with no live deletes.
    """
    arrow_scan = ArrowScan(
        scan.table_metadata,
        scan.io,
        scan.projection(),
        scan.row_filter,
        scan.case_sensitive,
        scan.limit,
    )

    def batches():
        for task in tasks:
            positions = deletes(task) if deletes is not None else None
            dropped = (
                {task.file.file_path: [pyarrow.chunked_array([positions])]}
                if positions is not None and len(positions)
                else {}
            )
            yield from arrow_scan._record_batches_from_scan_tasks_and_deletes(
                [task], dropped
            )

    target_schema = schema_to_pyarrow(scan.projection())
    # The cast is what makes batches read from files with different physical
    # types (e.g. string vs large_string across dlt schema evolution) concat
    # into one chunk — DataScan.to_arrow_batch_reader wraps its batches exactly
    # the same way.
    reader = pyarrow.RecordBatchReader.from_batches(target_schema, batches()).cast(
        target_schema
    )
    yield from reader


# The `file_path` column of a position-delete file, a reserved field id.
_DELETE_FILE_PATH_ID = 2147483546
_DATA_FILE_SUFFIXES = (".parquet", ".avro", ".orc")


def _single_referenced_path(delete_file) -> str | None:
    """The one data file a position-delete file names, read from its metadata.

    A writer that names one data file per delete file, as DuckDB 2.0 does, sets
    its `file_path` lower and upper bounds both to that file's path. Java's
    `ContentFileUtil.referencedDataFile` and PyIceberg's own scan planning
    (`delete_file_index._referenced_data_file_path`) read equal bounds exactly
    so. DuckDB applies deletes from the file's contents, though, so the bounds
    are trusted only when they cannot be a truncation: a bound cut short (the
    spec's default metrics mode keeps 16 characters) does not end in a data
    file's name. Anything else says nothing, and the file is read.

    `referenced_data_file` (field 143) would say the same directly, but
    PyIceberg 0.12.0 does not decode it from a v2 manifest, and only v2 tables
    are compacted at all.
    """
    lower = (delete_file.lower_bounds or {}).get(_DELETE_FILE_PATH_ID)
    upper = (delete_file.upper_bounds or {}).get(_DELETE_FILE_PATH_ID)
    if not lower or lower != upper:
        return None
    try:
        path = lower.decode("utf-8")
    except UnicodeDecodeError:
        return None
    return path if path.endswith(_DATA_FILE_SUFFIXES) else None


def _key(io, path: str) -> str:
    """The object a path names, for noticing that a delete may reach a data file.

    Folds schemes and slashes (`orphans.normalize_literal`), so it errs toward
    "named": right for refusing, wrong for applying. A delete is applied only
    where it spells the data file's `file_path` exactly, as the spec, Java and
    PyIceberg's reader match it; a delete that reaches a file only through the
    folding is a disagreement (`_plan_deletes`). Literal rather than
    `orphans.normalize`, which reads the path as a URL and cuts it at `?` or
    `#`.
    """
    return orphans.normalize_literal(io, path)


class _Refused(Exception):
    """Something about a table's deletes that makes a rewrite unsafe; the message says what."""


@dataclass
class DeletePlan:
    """The deletes in one snapshot: which the rewrite applies, which the swap drops.

    `targets` maps each live data file (by `_key`) that a live position delete
    names to the delete files naming it; the rewrite drops exactly those rows,
    by path. `delete_files` is every live delete file in the snapshot, applied
    or dead: the swap commits none of them, so a compacted table carries no
    delete files.
    """

    targets: dict[str, list] = field(default_factory=dict)
    delete_files: list = field(default_factory=list)
    # The `_key` of every live data file holding rows: the rewrite must read
    # them all.
    live: set[str] = field(default_factory=set)


def _named_live_keys(table, delete_file, live) -> dict[str, set[str]]:
    """The live data files, by key, that a position-delete file names, and how it spells each.

    From its metadata when that pins it to one file
    (`_single_referenced_path`), otherwise from its `file_path` column, which
    only parquet lets us read here. Streamed by batch, so a large delete file
    costs no more than one batch.
    """
    single = _single_referenced_path(delete_file)
    if single is not None:
        key = _key(table.io, single)
        return {key: {single}} if key in live else {}
    if delete_file.file_format != FileFormat.PARQUET:
        raise _Refused(
            f"has a {delete_file.file_format.name.lower()} position-delete file "
            "this job cannot read"
        )
    named: dict[str, set[str]] = {}
    with table.io.new_input(delete_file.file_path).open() as stream:
        parquet = pq.ParquetFile(stream)
        for batch in parquet.iter_batches(columns=["file_path"]):
            for path in batch.column(0).unique().to_pylist():
                # Bounds skip nulls, so a null `file_path` (spec-invalid) is
                # only seen here.
                if path is None:
                    raise _Refused("has a position delete that names no file")
                key = _key(table.io, path)
                if key in live:
                    named.setdefault(key, set()).add(path)
    return named


def _disagreement(io, delete_entry, data_entry, spellings) -> str | None:
    """Why the readers of this table would not all apply this delete to this file.

    The spec applies a position delete to the data file at the path it names
    only if the data file is not newer than the delete (sequence numbers) and
    sits in the same partition, so Java and PyIceberg read it that way. DuckDB
    applies it by path alone. Where they differ the table already reads
    differently in different engines, and no rewrite can make them agree
    without choosing one: that is not this job's choice, so it skips.
    """
    delete_file, data_file = delete_entry.data_file, data_entry.data_file
    name = data_file.file_path.rsplit("/", 1)[-1]
    if delete_entry.sequence_number is None or data_entry.sequence_number is None:
        return f"a sequence number PyIceberg did not resolve ({name})"
    if delete_entry.sequence_number < data_entry.sequence_number:
        return (
            f"a delete older than the file it names ({name}): DuckDB applies it, "
            "the spec does not"
        )
    if (delete_file.spec_id, delete_file.partition) != (
        data_file.spec_id,
        data_file.partition,
    ):
        return (
            f"a delete filed under another partition than the file it names "
            f"({name}): DuckDB applies it, the spec does not"
        )
    if orphans.normalize(io, data_file.file_path) != _key(io, data_file.file_path):
        return f"a data file path that readers resolve differently ({name})"
    if spellings != {data_file.file_path}:
        return (
            f"a delete that names {name} by another spelling of its path: DuckDB "
            "may apply it, the spec does not"
        )
    return None


def plan_deletes(table, snapshot) -> DeletePlan | str:
    """What this snapshot's delete files do to its rows, or why a rewrite must not try.

    Read from the manifests themselves, because neither shortcut can be trusted
    with that:

    - The snapshot summary's `total-delete-files` is optional. DuckDB's iceberg
      extension at 1.5.3/1.5.4 (the dbt path) never writes it, and later writers
      count on from the previous summary, so one such commit anywhere in the
      history leaves it absent or zero. It also errs the other way: a truncate
      carries a stale positive count forward.
    - `task.delete_files` is PyIceberg's matching, not the table's truth. On a
      partition-evolved table DuckDB 1.5.x files a delete under the current
      spec while its data file stays under the old one: Record[0] under spec 2
      beside Record[0] under spec 1, or once data exists under the new spec too,
      Record[0, None]. Spec id or tuple differs, so it matches nothing and a
      table full of deletes plans with none.

    Any manifest not plainly DATA counts, as does a delete-typed entry inside a
    DATA manifest. Removed entries are read too; they apply to nothing.

    The rewrite applies position deletes itself, by path, and the swap then
    drops every delete file (see `_ReplaceEverything`). That is safe only where
    every reader applies each delete the same way, so the plan is refused (a
    reason string, reported `unsupported`) unless all of this holds:

    - a format v2 table: the swap cannot commit v3, so rewriting one just fails
      after the work, and v1 has no deletes;
    - no equality deletes, removed or not: they match by value, PyIceberg's
      plan raises on them, and nothing FairTier runs writes them (DuckDB 2.0.1
      writes position deletes only, one parquet file per data file it touches;
      dlt and PyIceberg rewrite instead);
    - every data entry decoded: an entry whose status PyIceberg cannot read may
      be live, under a path a delete names;
    - every live delete a position delete this job can read (parquet, or pinned
      to one file by its bounds) that names no null path;
    - every live data file such a delete names agrees with it: not newer than
      the delete, and in its partition, so the spec applies it as DuckDB does
      (`_disagreement`).

    A delete aimed at no live data file removes no row, whatever the sequence
    numbers: that is what a truncate, a replace, or a copy-on-write rewrite of
    the files it named (the dlt merge) leaves behind. It is dead, never read,
    and dropped by the swap like the rest. A delete file is read only for a
    table that passed the rest, and only when its bounds do not name its file.

    A manifest PyIceberg cannot parse at all is a reason too: nobody can say
    what its deletes apply to, and it will be just as unreadable tomorrow.

    Read errors deliberately propagate: `run_operation` records them as
    `failed`, the run exits non-zero, and nothing has been written.
    """
    try:
        return _plan_deletes(table, snapshot)
    except _Refused as exc:
        return str(exc)


def _plan_deletes(table, snapshot) -> DeletePlan:
    io = table.io
    seen = None
    equality = undecoded = False
    live_deletes = []
    live: dict[str, Any] = {}
    collided = False
    for manifest in snapshot.manifests(io=io):
        name = manifest.manifest_path.rsplit("/", 1)[-1]
        is_delete_manifest = manifest.content != ManifestContent.DATA
        if is_delete_manifest:
            seen = seen or f"manifest {name}"
        try:
            entries = orphans.manifest_entries(manifest, io)
        except orphans.UndecodableManifest as exc:
            raise _Refused(
                f"has a {manifest.content.name.lower()} manifest nobody can check: {exc}"
            ) from exc
        for entry in entries:
            content = entry.data_file.content
            if is_delete_manifest or content != DataFileContent.DATA:
                seen = seen or f"entry in {name}"
                equality = equality or content == DataFileContent.EQUALITY_DELETES
                if entry.status != ManifestEntryStatus.DELETED:
                    live_deletes.append(entry)
            elif not isinstance(entry.status, ManifestEntryStatus):
                undecoded = True
            elif entry.status != ManifestEntryStatus.DELETED:
                key = _key(io, entry.data_file.file_path)
                collided = collided or key in live
                live[key] = entry
    # What the scan must plan. PyIceberg's plan leaves out a file with no rows,
    # and the swap removes one with the rest, so neither side counts them.
    planned = {key for key, entry in live.items() if entry.data_file.record_count != 0}
    if seen is None:
        return DeletePlan(live=planned)
    what = f"has delete files (merge-on-read writes, {seen})"
    if table.metadata.format_version != 2:
        raise _Refused(
            f"{what} on a format v{table.metadata.format_version} table, which the "
            "swap cannot commit"
        )
    if equality:
        raise _Refused(f"{what}, among them equality deletes, which match by value")
    if undecoded:
        raise _Refused(f"{what} and data entries PyIceberg cannot decode")
    if collided:
        raise _Refused(f"{what} and two live data files at one object")

    plan = DeletePlan(
        delete_files=[entry.data_file for entry in live_deletes], live=planned
    )
    for entry in live_deletes:
        delete_file = entry.data_file
        if delete_file.content != DataFileContent.POSITION_DELETES:
            raise _Refused(
                f"{what}: a {delete_file.content.name.lower()} entry where a delete "
                "belongs"
            )
        for key, spellings in _named_live_keys(table, delete_file, live).items():
            why = _disagreement(io, entry, live[key], spellings)
            if why:
                raise _Refused(f"{what} that readers disagree on: {why}")
            plan.targets.setdefault(key, []).append(delete_file)
    if plan.delete_files and not plan.targets:
        log.info(
            "%s: %d delete file(s) aim at no live data file, so cannot apply",
            ".".join(table.name()),
            len(plan.delete_files),
        )
    return plan


def delete_files_reason(table, snapshot) -> str | None:
    """Why a rewrite that ignored this snapshot's deletes would change its rows, or None.

    Compaction asks `plan_deletes` and applies the deletes; this is the older
    question, which images 0.11.0-0.14.x skipped a table on.
    `scripts/detect_delete_exposure.py` repeats it for boxes still on those
    images, and `tests/test_detect.py` holds the two to the same answers.
    """
    plan = plan_deletes(table, snapshot)
    if isinstance(plan, str):
        return plan
    if plan.targets:
        return (
            f"has delete files that apply to {len(plan.targets)} live data file(s) "
            "(merge-on-read writes)"
        )
    return None


def _deleted_positions(table, task, deletes) -> pyarrow.Array:
    """The distinct row positions of this data file that these delete files remove.

    Read from each delete file's `file_path` and `pos` columns, keeping the
    rows that spell this file's path exactly (`plan_deletes` refused any other
    spelling that reaches it), streamed by batch. Only positions inside the
    file count: one past its end removes nothing in any reader.
    """
    path = task.file.file_path
    chunks = []
    for delete_file in deletes:
        with table.io.new_input(delete_file.file_path).open() as stream:
            parquet = pq.ParquetFile(stream)
            for batch in parquet.iter_batches(columns=["file_path", "pos"]):
                paths = batch.column(0)
                chunks.append(
                    pc.filter(batch.column(1), pc.equal(paths, path)).cast(
                        pyarrow.int64()
                    )
                )
    if not chunks:
        return pyarrow.array([], pyarrow.int64())
    positions = pc.unique(pyarrow.concat_arrays(chunks))
    inside = pc.and_(
        pc.greater_equal(positions, 0),
        pc.less(positions, task.file.record_count),
    )
    return pc.filter(positions, inside)


def unrewritable_manifest_reason(table, snapshot) -> str | None:
    """Why the commit phase would reject this table's manifests, or None.

    The atomic swap rewrites every live manifest entry as DELETED/EXISTING, and
    `ManifestWriterV2.prepare_entry` refuses any such entry with a null
    sequence number ("Only entries with status ADDED can have null sequence
    number"). Some manifests can't satisfy that, because PyIceberg does not
    decode them faithfully in the first place: on tables written by DuckDB's
    Iceberg writer (the dbt/DuckFlight path — `<uuidv7>.parquet` data files, an
    Avro schema that spells types as `{"type":"int"}` / `["null",{"type":
    "long"}]` rather than `"int"` / `["null","long"]`), the entry header comes
    back shifted: `status` holds the snapshot id, `snapshot_id` and
    `sequence_number` are None. The `data_file` half still decodes correctly,
    which is why reads and the scan are fine and only the rewrite trips.

    Checking up front is what makes the failure cheap. Discovered at commit
    time — as it was on 2026-07-31 — the job has already streamed the entire
    table into fresh parquet, so a table it can never compact costs a full
    rewrite of orphan files in object storage every single night.

    Skipping is the conservative answer, not a workaround: entries we cannot
    read faithfully are entries we must not rewrite. Snapshot expiry still runs
    (it commits through the catalog and never touches manifests). The interop
    bug itself belongs upstream.

    Asked of every table with a snapshot, not only of the ones tonight's size
    gates elected — see the call site in `_compact_table` for why that
    distinction cost a production signal.
    """
    for manifest in snapshot.manifests(io=table.io):
        if manifest.content != ManifestContent.DATA:
            continue
        for entry in manifest.fetch_manifest_entry(io=table.io, discard_deleted=True):
            if not isinstance(entry.status, ManifestEntryStatus):
                return (
                    f"manifest entry status is {entry.status!r}, not a status — "
                    f"PyIceberg cannot decode {manifest.manifest_path.rsplit('/', 1)[-1]}"
                )
            if entry.sequence_number is None:
                return (
                    "manifest entry has no sequence number "
                    f"({manifest.manifest_path.rsplit('/', 1)[-1]})"
                )
    return None


# A lost commit race: the catalog refused our requirements
# (`CommitFailedException`), or PyIceberg's own validation found a conflicting
# concurrent write (`ValidationException`). The second can only come from the
# retry inside `commit_transaction`, which `_without_inner_retry` turns off for
# the swap. It stays here because it would mean the same thing: yield, retry
# tomorrow, never report it as `failed`.
_LOST_RACE = (CommitFailedException, ValidationException)


# Commit failures that mean "the catalog was not there", as opposed to "someone
# else got there first" (_LOST_RACE — yield, retry tomorrow) or "this
# request is wrong" (4xx — retrying changes nothing).
_UNAVAILABLE_CATALOG = (
    # Nothing answered. Lakekeeper crashlooping, CoreDNS restarted, the box
    # mid-recovery — the 2026-08-27 failure verbatim ("Connection refused"),
    # which threw away a completed 1.4 GiB rewrite.
    requests.exceptions.ConnectionError,
    # Something answered the connection and then went silent for
    # CATALOG_HTTP_TIMEOUT_SECONDS (catalog.py): a half-open connection, a
    # stalled node. Without that timeout this never happened; the call hung.
    requests.exceptions.Timeout,
    # 503: up, not serving yet.
    ServiceUnavailableError,
    # Other 5xx.
    ServerError,
    # 500/502/504 on the commit endpoint specifically. AMBIGUOUS BY
    # CONSTRUCTION: PyIceberg raises this exact type to say the commit may or
    # may not have been applied, which is why the retry re-reads the table
    # before believing anything.
    CommitStateUnknownException,
)


class CatalogPatience:
    """Bounded retries for the run's catalog reads when the catalog is merely
    unavailable (`_UNAVAILABLE_CATALOG`: nothing answered, a 503, another 5xx).

    Reads only — the catalog's own start (config and token), the namespace and
    table listings, each table's load. They are idempotent, so retrying one
    re-asks a question and writes nothing; commits keep their own retry
    (`commit_swap`), a 4xx is never retried, and the orphan sweep's pre-delete
    re-check deliberately does not come through here (no answer there must
    still delete nothing). A read gets up to `catalog_max_attempts` attempts
    with a doubling backoff from `catalog_retry_backoff_seconds`, but the
    sleeping is budgeted **per run**: two full rounds of those backoffs (2 x
    (15 + 30 + 60 + 120) s by default) for all reads together, so one early
    blip still leaves a full round for a later outage, and a catalog that is
    really gone, or flaps on every read, costs that once rather than once per
    table; after it, each read is asked once.
    """

    def __init__(self, cfg: Config, sleep: Callable[[float], None] | None = None):
        self.attempts = max(cfg.catalog_max_attempts, 1)
        self.backoff = cfg.catalog_retry_backoff_seconds
        self.budget = 2 * sum(self.backoff * 2**i for i in range(self.attempts - 1))
        self.slept = 0.0
        self._sleep = time.sleep if sleep is None else sleep

    def call(self, what: str, fn: Callable, *args, **kwargs):
        for attempt in range(1, self.attempts + 1):
            try:
                return fn(*args, **kwargs)
            except _UNAVAILABLE_CATALOG as exc:
                delay = self.backoff * 2 ** (attempt - 1)
                if attempt == self.attempts or self.slept + delay > self.budget:
                    raise
                log.warning(
                    "%s: catalog unavailable on attempt %d/%d (%s: %s) — retrying in %.0fs",
                    what,
                    attempt,
                    self.attempts,
                    type(exc).__name__,
                    exc,
                    delay,
                )
                self.slept += delay
                self._sleep(delay)
        raise AssertionError("unreachable")  # pragma: no cover


def open_catalog(cfg: Config, patience: CatalogPatience):
    """Open the box's catalog, waiting out one that is merely unavailable.

    Its start is two requests to the token endpoint and one to the catalog's
    config, each bounded by `CATALOG_HTTP_TIMEOUT_SECONDS` (catalog.py) and
    retried under `patience` like any other read.
    """
    return patience.call("catalog", load_catalog, "box", **catalog_properties(cfg))


def _swap_already_landed(table, data_files) -> bool:
    """Is the table's live file set exactly the one this rewrite wrote?

    The question a lost response leaves behind. If the answer is yes, the
    commit we never heard back from was applied and there is nothing to redo;
    retrying it would only mint a second, identical snapshot.

    Path equality, not a snapshot-id or row count: the data files are the swap,
    and comparing them is the only check that cannot be fooled by a concurrent
    writer that happens to have produced the same number of rows.
    """
    written = {data_file.file_path for data_file in data_files}
    live = {task.file.file_path for task in table.scan().plan_files()}
    return live == written


def _refresh(table) -> None:
    """`table.refresh()` that keeps the direct-credential IO.

    PyIceberg's own also swaps in the catalog's FileIO, which under Lakekeeper
    is one this image cannot load (see `direct_s3_io`).
    """
    io = table.io
    try:
        table.refresh()
    finally:
        table.io = io


def _without_inner_retry(table) -> None:
    """Make PyIceberg offer the next commit once, in this process only.

    Since 0.12.0 a transaction answers `CommitFailedException` by refreshing and
    rebasing onto the new head, if its own validation sees no conflict. For the
    swap that validation is not enough: it looks for new delete files only in
    snapshots labelled `delete` or `overwrite`, so one committed under any other
    label is rebased over and its rows come back. The refresh also replaces
    `table.io`, which turned an ordinary lost race into a `failed` run.

    The knob is a table property, so it is set on the metadata in memory. A
    commit sends its own updates and nothing else: the property never reaches
    the catalog.
    """
    table.metadata = table.metadata.model_copy(
        update={
            "properties": {
                **table.metadata.properties,
                TableProperties.COMMIT_NUM_RETRIES: "0",
            }
        }
    )


# Marks the snapshot a rewrite ends with, in its summary.
_COMPACTED = {"iceberg-maintenance.compacted": "true"}


def _just_compacted(snapshot) -> bool:
    """Whether nothing was written since this job last rewrote the table."""
    summary = snapshot.summary
    return summary is not None and all(
        summary.additional_properties.get(key) == value
        for key, value in _COMPACTED.items()
    )


def _by_partition(table, tasks) -> list[list]:
    """The tasks, with those of one partition together, in scan order otherwise.

    Files written under an older partition spec are one group: which partitions
    of the current spec their rows belong to is unknown before they are read.
    """
    current = table.spec().spec_id
    groups: dict[object, list] = {}
    for task in tasks:
        key = task.file.partition if task.file.spec_id == current else None
        groups.setdefault(key, []).append(task)
    return list(groups.values())


def _small_files_saved(groups, cfg: Config) -> int:
    """At most how many files a rewrite could save by merging small ones.

    A data file holds one partition, so each partition with small files keeps at
    least one, and more if they don't fit into one rewrite chunk. For files of an
    older spec this is too hopeful, which can cost one rewrite: after it, every
    file is under the current spec.
    """
    saved = 0
    for group in groups:
        sizes = [
            task.file.file_size_in_bytes
            for task in group
            if task.file.file_size_in_bytes < cfg.small_file_max_bytes
        ]
        saved += len(sizes) - math.ceil(sum(sizes) / cfg.rewrite_chunk_bytes)
    return saved


class _ReplaceEverything(_DeleteFiles):
    """The swap: one `replace` snapshot that trades every live file for ours.

    Iceberg's `replace` is the compaction operation: data and delete files
    removed, data files added, the rows unchanged. One snapshot, so there is
    no intermediate state to time-travel to (the 0.15.0 swap committed a
    `delete` that left the table empty, then an `append`), and readers that
    follow a table incrementally by its appends skip it, as they must: no row
    is new. PyIceberg 0.12.0 has no rewrite producer, so this is its delete
    producer (it plans and counts what `delete(ALWAYS_TRUE)` would remove:
    every live data file) with our files added to the same snapshot.

    PyIceberg's delete carries every non-DATA manifest forward, which is right
    for a delete that leaves rows behind and wrong for the swap: once every
    data file is gone, no delete has anything left to name. It also carries
    forward DATA manifests that hold only DELETED entries from an earlier
    snapshot. So the snapshot this commits lists only the manifest of our
    files. A file a snapshot's manifest
    list does not reach is not in that snapshot; that is all removing one is
    in the spec. Java also writes the removed files as DELETED entries, for
    changelog readers; this writes none, for data files either. Changelog
    readers skip a `replace`, nothing on a workspace reads one, and the orphan
    sweep counts DELETED entries as references (orphans.py), so with them the
    old generation would stay in storage for as long as this snapshot is the
    newest, which on a table nobody writes again is forever. The summary still
    counts every removed file, so `total-data-files` and `total-delete-files`
    are the parent's less these: right where the parent's were, absent where
    that would go negative.

    Safe because of what surrounds it, not by itself: the rewrite applied
    every delete that applies (plan_deletes) and wrote exactly the surviving
    rows, and the commit asserts the branch is still at the snapshot the
    rewrite read, so the files this removes are exactly those it read, and
    the deletes it drops those it applied, and dead ones. A write committed in
    between loses the race for us.
    """

    _dropped_deletes: tuple = ()

    def _commit(self):
        # `_DeleteFiles` commits nothing when no data file matched, which here
        # would throw away the files we add. The rewrite read rows from live
        # data files, so none matching means the plan is not this table's.
        if not self._compute_deletes[1]:
            raise RuntimeError("the swap found no live data file to replace")
        return _SnapshotProducer._commit(self)

    def _deleted_entries(self) -> list:
        # Planned (and counted in `_deleted_data_files`) by `_compute_deletes`,
        # never written: see the class docstring.
        self._compute_deletes  # noqa: B018 -- plans the removal
        return []

    def _existing_manifests(self) -> list:
        dropped = []
        for manifest in super()._existing_manifests():
            if manifest.content == ManifestContent.DATA:
                # Under ALWAYS_TRUE every live data entry is planned for
                # removal, so what comes back holds DELETED entries only, and
                # carrying it would keep the files they name referenced (see
                # above). A live entry here would be a plan this swap does not
                # understand: refuse it rather than keep or drop its rows.
                if manifest.fetch_manifest_entry(io=self._io, discard_deleted=True):
                    raise RuntimeError(
                        "the swap would keep a live data manifest "
                        f"({manifest.manifest_path.rsplit('/', 1)[-1]})"
                    )
            else:
                dropped += [
                    entry.data_file
                    for entry in manifest.fetch_manifest_entry(
                        io=self._io, discard_deleted=True
                    )
                ]
        self._dropped_deletes = tuple(dropped)
        return []

    def _summary(self, snapshot_properties: dict[str, str] = EMPTY_DICT) -> Summary:
        # PyIceberg's summary arithmetic refuses `replace` (it implements
        # append, overwrite and delete only), though the totals it keeps do
        # not depend on the operation. So count as an overwrite, which adds
        # and removes files like this does, and label the result `replace`.
        removed = self._deleted_data_files
        self._deleted_data_files = removed | set(self._dropped_deletes)
        self._operation = Operation.OVERWRITE
        try:
            summary = super()._summary(snapshot_properties)
        finally:
            self._deleted_data_files = removed
            self._operation = Operation.REPLACE
        return Summary(Operation.REPLACE, **summary.additional_properties)


def commit_swap(table, data_files, base_snapshot_id: int, cfg: Config) -> int:
    """Commit the rewrite; retry a catalog that is merely unavailable.

    Returns the attempt number that succeeded, so the caller can say so.

    The asymmetry this exists for: the rewrite above is the expensive half
    (minutes of streaming, gigabytes through object storage) and the commit is
    one HTTP call. On 2026-08-27 a box lost a completed 1.4 GiB rewrite of
    `nyc_taxi.yellow_trips` — all 107 chunks written — to a single
    `Connection refused` while Lakekeeper was crashlooping, and turned the
    whole thing into 1.4 GiB of orphans that no OSS tool can sweep. Redoing
    that tomorrow costs strictly more than waiting a couple of minutes today.

    Two things it refuses to do, both of which would be worse than the loss it
    prevents:

    - **It does not retry a lost race.** `_LOST_RACE` means a concurrent dlt
      load advanced the branch; the rewrite is stale by definition and
      yielding is correct (the caller reports `conflict` and the next night
      retries). PyIceberg's own retry would rebase instead of yielding, so it
      is switched off — see `_without_inner_retry`.
    - **It does not re-aim the swap at a table that moved.** The swap
      replaces every live file with ours, dropping every delete file with the
      data (`_ReplaceEverything`), which is only safe against the
      snapshot it was planned on. Refreshing onto a snapshot a *concurrent*
      writer produced would make that delete succeed — and silently drop their
      rows. So a refresh that finds an unfamiliar snapshot ends the attempt as
      a conflict, exactly as the un-retried commit would have.

    (If our own swap landed and a concurrent write followed it, the file sets
    no longer match and this reports a conflict for work that in fact
    succeeded. Harmless — the table is correct, and the next run sees it.)
    """
    last: Exception | None = None
    for attempt in range(1, max(cfg.commit_max_attempts, 1) + 1):
        _without_inner_retry(table)
        try:
            # What `tx.delete(AlwaysTrue())` plans, short of a rewrite it never
            # needs (every file matches), plus the delete files and our files,
            # in one snapshot.
            with (
                table.transaction() as tx,
                _ReplaceEverything(
                    operation=Operation.REPLACE,
                    transaction=tx,
                    io=tx._table.io,
                    snapshot_properties=_COMPACTED,
                ) as swap,
            ):
                swap.delete_by_predicate(AlwaysTrue())
                for data_file in data_files:
                    swap.append_data_file(data_file)
            return attempt
        except _LOST_RACE:
            raise
        except _UNAVAILABLE_CATALOG as exc:
            last = exc
            if attempt >= max(cfg.commit_max_attempts, 1):
                break
            delay = cfg.commit_retry_backoff_seconds * 2 ** (attempt - 1)
            log.warning(
                "%s: commit attempt %d/%d failed (%s: %s) — retrying in %.0fs",
                ".".join(table.name()),
                attempt,
                cfg.commit_max_attempts,
                type(exc).__name__,
                exc,
                delay,
            )
            time.sleep(delay)
            try:
                _refresh(table)
            except _UNAVAILABLE_CATALOG as refresh_exc:
                # Still down. Nothing to learn from the table yet — go straight
                # to the next attempt, which will fail the same way and sleep
                # longer.
                log.info(
                    "%s: refresh after attempt %d also failed (%s) — retrying anyway",
                    ".".join(table.name()),
                    attempt,
                    type(refresh_exc).__name__,
                )
                continue
            current = table.current_snapshot()
            if current is not None and current.snapshot_id != base_snapshot_id:
                if _swap_already_landed(table, data_files):
                    log.info(
                        "%s: commit had landed after all (attempt %d) — "
                        "the response was lost, not the write",
                        ".".join(table.name()),
                        attempt,
                    )
                    return attempt
                raise CommitFailedException(
                    "table advanced to snapshot "
                    f"{current.snapshot_id} while the commit was being retried "
                    "— the rewrite is stale, yielding to the concurrent writer"
                ) from exc
    if last is None:  # unreachable: the loop runs at least once
        raise RuntimeError("commit_swap made no attempt")
    raise last


def _small_file_gates(
    span: Span, table, snapshot, tasks, sizes, cfg: Config, carrying: str
) -> Outcome | None:
    """Whether the small files alone are worth a rewrite tonight; None if they are."""
    total = sum(sizes)
    small = sum(1 for s in sizes if s < cfg.small_file_max_bytes)
    small_bytes = sum(s for s in sizes if s < cfg.small_file_max_bytes)
    if small < cfg.min_input_files:
        return Outcome(
            "healthy",
            f"healthy ({len(sizes)} files, {small} small, {total / MIB:.1f} MiB{carrying})",
        )

    # Many small files are not a problem a rewrite can always solve: a table with
    # one small file in each of 400 partitions comes out exactly as it went in, and
    # would be back the next night. Both questions are about that. The estimate
    # cannot answer alone, because how small a full chunk gets on disk is only
    # known once it is written.
    if _just_compacted(snapshot):
        return Outcome(
            "healthy",
            f"healthy (nothing written since the last compaction; {len(sizes)} files, "
            f"{small} small, {total / MIB:.1f} MiB)",
        )
    groups = _by_partition(table, tasks)
    saved = _small_files_saved(groups, cfg)
    span.set_attribute("iceberg.compaction.small.mergeable", saved)
    # N small files in one partition merge into one, so this asks of an
    # unpartitioned table nothing that MIN_INPUT_FILES didn't already.
    if saved < max(cfg.min_input_files - 1, 1):
        return Outcome(
            "healthy",
            f"healthy ({len(sizes)} files, {small} small, {total / MIB:.1f} MiB, in "
            f"{len(groups)} partition(s); a rewrite would save {saved} at most{carrying})",
        )

    # Write-amplification gate (NOT a memory gate — the rewrite below is O(1) in
    # table size). Whole-table overwrite rewrites *every* file, so skip when the
    # small files are only a sliver of a big, already-compacted table: rewriting
    # gigabytes to fold in a few small files isn't worth the object-storage
    # churn. When a per-file swap primitive exists we'll bin-pack just the small
    # files instead.
    fraction = small_bytes / total if total else 0.0
    span.set_attribute("iceberg.compaction.small.fraction", fraction)
    if fraction < cfg.rewrite_min_small_fraction:
        return Outcome(
            "skipped",
            f"skipped: {small} small files are only {fraction:.0%} of {total / MIB:.1f} MiB "
            f"(< {cfg.rewrite_min_small_fraction:.0%}) — not worth a whole-table rewrite; "
            f"waiting on per-file bin-packing{carrying}",
        )

    return None


def compact_table(table, s3_io, cfg: Config) -> Outcome:
    """Compact one table if it needs it; returns a structured outcome.

    The span wrapper lives out here so that *every* return path below — each
    gate, each skip — lands its `iceberg.outcome` on the span without the body
    having to remember to.
    """
    with tracer.start_as_current_span(
        "iceberg.compact", attributes={"iceberg.table": ".".join(table.name())}
    ) as span:
        outcome = _compact_table(span, table, s3_io, cfg)
        span.set_attribute("iceberg.outcome", outcome.kind)
        return outcome


def _compact_table(span: Span, table, s3_io, cfg: Config) -> Outcome:
    snapshot = table.current_snapshot()
    if snapshot is None:
        return Outcome("empty", "empty (no snapshot)")

    table.io = s3_io

    # Merge-on-read delete files (DuckDB DELETE/UPDATE/MERGE, dbt's
    # delete+insert and merge models): the rewrite applies them itself, by
    # path, and the swap drops them. Where that cannot be done the same way
    # every reader would, skip and say so.
    with tracer.start_as_current_span("iceberg.compact.check_deletes"):
        plan = plan_deletes(table, snapshot)
    if isinstance(plan, str):
        return Outcome(
            "unsupported",
            f"SKIPPED: {plan} — table left untouched",
        )

    # One scan object for both the plan and the read below — planning twice
    # would re-fetch the manifests for nothing.
    with tracer.start_as_current_span("iceberg.compact.plan"):
        scan = table.scan()
        tasks = list(scan.plan_files())

    sizes = [task.file.file_size_in_bytes for task in tasks]
    total = sum(sizes)
    small = sum(1 for s in sizes if s < cfg.small_file_max_bytes)
    small_bytes = sum(s for s in sizes if s < cfg.small_file_max_bytes)

    # The shape of the table as the gates below see it — recorded whether or
    # not a rewrite follows, so a table that never gets compacted still shows
    # *why* in the trace.
    span.set_attributes(
        {
            "iceberg.compaction.input.files": len(sizes),
            "iceberg.compaction.input.bytes": total,
            "iceberg.compaction.small.files": small,
            "iceberg.compaction.small.bytes": small_bytes,
            "iceberg.compaction.delete.files": len(plan.delete_files),
            "iceberg.compaction.delete.targets": len(plan.targets),
        }
    )
    deletes = len(plan.delete_files)
    # Said in every "healthy" line, so a table carrying deletes below the
    # threshold says so rather than looking clean.
    carrying = f", {deletes} delete file(s)" if deletes else ""

    # Can the swap even commit? Asked of every table, and asked *before* the
    # size gates below rather than after them.
    #
    # Whether PyIceberg can decode a table's manifests is a property of the
    # table — of which engine wrote it — not of how many small files it happens
    # to be carrying tonight. Behind the gates the question was only ever put
    # to tables that were already compaction candidates, so `unsupported`
    # quietly meant "un-compactable AND currently a candidate", and tuning a
    # gate moved a signal that has nothing to do with tuning. It did: lowering
    # SMALL_FILE_MAX_BYTES 32 MiB -> 8 MiB on 2026-08-27 took one workspace's
    # iceberg_maintenance_tables_unsupported from 2 to 0 without repairing
    # anything, because its two affected tables (~8.5 MiB/file)
    # stopped clearing min_input_files and returned "healthy" one gate earlier.
    # BoxIcebergTablesUnsupported would have resolved on a box where the
    # interop bug was untouched — the same "a skipped table counts as a clean
    # run" silence that RunSummary.unsupported exists to end.
    #
    # It costs a manifest-entry read on every table, on top of the ones
    # plan_deletes and plan_files above already did: this re-reads the same
    # avro for the entry-header halves the plan discards. The file counts ride
    # along in the message because they are what says whether this table is
    # merely un-compactable or actively rotting.
    with tracer.start_as_current_span("iceberg.compact.check_manifests"):
        reason = unrewritable_manifest_reason(table, snapshot)
    if reason:
        return Outcome(
            "unsupported",
            f"SKIPPED: {reason} — written by another engine, so a rewrite would "
            f"fail at commit ({len(sizes)} files, {small} small, "
            f"{total / MIB:.1f} MiB); snapshot expiry still runs",
        )

    # Delete files are a cost every reader pays on every query, and they only
    # grow: each DELETE adds one per data file it touches. So a table carrying
    # MIN_DELETE_FILES of them is rewritten whatever the small-file gates
    # below would say, the write-amplification one included (a big table that
    # takes a daily merge would otherwise never be compacted at all).
    deletes_due = deletes >= max(cfg.min_delete_files, 1)
    span.set_attribute("iceberg.compaction.delete.due", deletes_due)
    if not deletes_due:
        outcome = _small_file_gates(span, table, snapshot, tasks, sizes, cfg, carrying)
        if outcome is not None:
            return outcome

    # Streamed, atomic rewrite — peak memory is O(1) in table size (bounded by
    # cfg.rewrite_chunk_bytes, constant), no whole-table buffer, no size cap.
    #
    # NOT-AWAITING-UPSTREAM ANY MORE — and the answer turned out to be no.
    # This block used to carry an AWAITING-UPSTREAM note saying that when a
    # release shipped a streaming `Transaction.overwrite`, the whole thing
    # should collapse to `table.overwrite(stream_batches(...))`. 0.12.0 is
    # that release (`df: pa.Table | pa.RecordBatchReader`). Do not take it.
    #
    # The reason is the retry, which was written *after* that note. 0.12.0's
    # `overwrite` calls `_dataframe_to_data_files` INSIDE
    # `with self._append_snapshot_producer(...)` — the parquet writing happens
    # within the transaction, so rewrite and commit become one unit. That is
    # exactly the split `commit_swap` depends on: the rewrite is minutes and
    # gigabytes, the commit is one HTTP call, and re-offering the second
    # without redoing the first is the whole point (see commit_swap's
    # docstring and the 2026-08-27 loss it cites). Collapsing to the one-liner
    # would mean a `Connection refused` on the commit throws away the entire
    # rewrite again — a tidier-looking body that reinstates a known incident.
    #
    # So we keep doing by hand what `overwrite` does internally, in two
    # phases, because we need to be able to retry the cheap half alone. If a
    # future release separates writing from committing (a public way to get
    # DataFiles without an open transaction), revisit — and even then keep
    # feeding it `stream_batches`, NOT `scan.to_arrow_batch_reader()`: the
    # reader that method hands back buffers whole files behind an executor
    # (see stream_batches), so the tidy-looking version would quietly restore
    # the OOM.
    #
    # Phase 1 (heavy; NO transaction open): stream the scan, accumulate batches
    # to ~cfg.rewrite_chunk_bytes, write each chunk to fresh parquet data files
    # in object storage and keep only the DataFile metadata (KB each). Peak
    # memory = one chunk. A crash/OOM here leaves the table *completely
    # untouched* — nothing is committed; only orphan parquet lands in storage
    # (swept by the orphan-file follow-up).
    # The swap removes every live data file of the snapshot, so the rewrite
    # must have read every one: the plan's files and the manifests' must match.
    planned = {_key(table.io, task.file.file_path) for task in tasks}
    if planned != plan.live:
        raise RuntimeError(
            f"the scan planned {len(planned)} data files, the manifests hold "
            f"{len(plan.live)} live — not rewritten"
        )
    groups = _by_partition(table, tasks)
    write_uuid = uuid.uuid4()
    counter = itertools.count(0)
    data_files = []
    # The rows the rewrite must come out with, from the manifests and the
    # delete files alone: every data file's record count less the distinct
    # positions deleted from it. Checked against what was actually read and
    # written before anything is committed, so a delete the reader failed to
    # apply (or applied twice) costs orphan parquet, never rows.
    expected_rows = 0
    read_rows = 0

    def _deleted_from(task):
        nonlocal expected_rows
        positions = None
        if deletes_of := plan.targets.get(_key(table.io, task.file.file_path)):
            positions = _deleted_positions(table, task, deletes_of)
        expected_rows += task.file.record_count - (len(positions) if positions else 0)
        return positions

    pending = []
    pending_bytes = 0
    # Written since the last progress report. Partitions are flushed one by one,
    # and a table of a thousand small ones is not worth a thousand log lines.
    unreported_rows = 0
    unreported_bytes = 0

    # Progress, not decoration: the whole rewrite is one long silent stretch,
    # and when the 2026-07-31 run was OOM-killed mid-table the log did not even
    # say which table it had moved on to. The span is the same story told to a
    # collector — it is where the run's wall time actually goes — and the chunk
    # events inside it are what turns "killed mid-rewrite" into "killed after
    # chunk 7 of a 12 GiB table".
    log.info(
        "%s: rewriting %d files (%.1f MiB, %d small, %d delete file(s)) in ~%d MiB chunks",
        ".".join(table.name()),
        len(sizes),
        total / MIB,
        small,
        deletes,
        cfg.rewrite_chunk_bytes // MIB,
    )
    with tracer.start_as_current_span(
        "iceberg.compact.rewrite",
        attributes={"iceberg.compaction.chunk.bytes": cfg.rewrite_chunk_bytes},
    ) as rewrite_span:

        def _flush():
            nonlocal pending, pending_bytes, unreported_rows, unreported_bytes
            if not pending:
                return
            chunk = pyarrow.Table.from_batches(pending)
            unreported_rows += chunk.num_rows
            unreported_bytes += pending_bytes
            pending = []
            pending_bytes = 0
            data_files.extend(
                _dataframe_to_data_files(
                    table_metadata=table.metadata,
                    df=chunk,
                    io=table.io,
                    write_uuid=write_uuid,
                    counter=counter,
                )
            )
            del chunk
            if unreported_bytes >= cfg.rewrite_chunk_bytes:
                _report()

        def _report():
            nonlocal unreported_rows, unreported_bytes
            if not unreported_rows:
                return
            release_memory()
            log.info(
                "%s: %d data file(s) written", ".".join(table.name()), len(data_files)
            )
            # An event, not a span: a chunk has no interesting internal
            # structure, and a 12 GiB table would otherwise mint a hundred
            # near-identical spans.
            rewrite_span.add_event(
                "chunk written",
                {
                    "iceberg.compaction.chunk.rows": unreported_rows,
                    "iceberg.compaction.chunk.bytes": unreported_bytes,
                    "iceberg.compaction.output.files": len(data_files),
                },
            )
            unreported_rows = 0
            unreported_bytes = 0

        # One partition at a time, and never two in one chunk: a chunk boundary
        # inside a partition costs a file, and the files of one partition are
        # spread over the whole scan.
        for group in groups:
            for batch in stream_batches(scan, group, _deleted_from):
                read_rows += batch.num_rows
                pending.append(batch)
                pending_bytes += batch.nbytes
                if pending_bytes >= cfg.rewrite_chunk_bytes:
                    _flush()
            _flush()
        _report()

        written_bytes = sum(data_file.file_size_in_bytes for data_file in data_files)
        rewrite_span.set_attributes(
            {
                "iceberg.compaction.output.files": len(data_files),
                "iceberg.compaction.output.bytes": written_bytes,
            }
        )

    written_rows = sum(data_file.record_count for data_file in data_files)
    if not read_rows == written_rows == expected_rows:
        # Raised, not skipped: a reader that disagrees with the table's own
        # metadata about what it holds is a fault to look at, and `failed`
        # pages where `skipped` would not. Nothing is committed.
        raise RuntimeError(
            f"rewrite read {read_rows} rows and wrote {written_rows}, but the "
            f"manifests and delete files say {expected_rows} — not committed"
        )

    if not data_files:
        # The scan yielded no rows despite planned files — never empty the table
        # on a surprise; leave it as-is and say so.
        return Outcome(
            "skipped",
            f"skipped: scan produced no rows ({len(sizes)} files planned) — table left untouched",
        )

    # Phase 2 (fast; metadata-only): one `replace` snapshot that atomically
    # drops every old data and delete file and adds the new ones
    # (_ReplaceEverything; removing every file is a whole-file metadata
    # delete, no copy-on-write read). No intermediate snapshot exists, and —
    # since Transaction.__exit__ commits only when no exception propagates — a
    # crash here also leaves the table untouched. A concurrent dlt load that advanced
    # the branch loses the commit race (_LOST_RACE, caught by the caller and
    # retried next night), exactly as the stock overwrite would.
    #
    # An *unavailable* catalog is not that, and is retried rather than thrown
    # away with the whole rewrite behind it — see commit_swap.
    with tracer.start_as_current_span("iceberg.compact.commit") as commit_span:
        attempts = commit_swap(table, data_files, snapshot.snapshot_id, cfg)
        commit_span.set_attribute("iceberg.compaction.commit.attempts", attempts)
    span.set_attribute("iceberg.compaction.commit.attempts", attempts)

    # Counted only now: everything above this line is work that a lost commit
    # race turns into orphan parquet, and a "files rewritten" chart that
    # includes it would be measuring effort, not effect.
    span.set_attribute("iceberg.compaction.output.files", len(data_files))
    telemetry.files_rewritten.add(len(sizes))
    telemetry.files_written.add(len(data_files))
    telemetry.bytes_rewritten.add(total)

    applied = (
        f", applying and dropping {deletes} delete file(s)"
        f" ({len(plan.targets)} data file(s) deleted from)"
        if deletes
        else ""
    )
    return Outcome(
        "compacted",
        f"compacted {len(sizes)} files ({small} small, {total / MIB:.1f} MiB) into "
        f"{len(data_files)} file(s) via a streamed rewrite{applied}",
        files_in=len(sizes),
        files_out=len(data_files),
        bytes_in=total,
        bytes_out=written_bytes,
    )


def expire_snapshots(table, cfg: Config) -> Outcome:
    """Expire snapshots past the time-travel window; metadata-only.

    Never expires branch heads or tags (PyIceberg protects those too), and
    always keeps the min_snapshots_to_keep newest snapshots regardless of
    age, so a rarely-written table retains some history.

    Data/manifest files of expired snapshots are NOT deleted here — expiry is
    metadata-only, and freeing the storage is the orphan sweep's job (see
    orphans.py), which runs after this so that it sees the snapshots this pass
    just dropped.
    """
    with tracer.start_as_current_span(
        "iceberg.expire_snapshots", attributes={"iceberg.table": ".".join(table.name())}
    ) as span:
        outcome = _expire_snapshots(span, table, cfg)
        span.set_attribute("iceberg.outcome", outcome.kind)
        return outcome


def _expire_snapshots(span: Span, table, cfg: Config) -> Outcome:
    snaps = sorted(table.metadata.snapshots, key=lambda s: s.timestamp_ms, reverse=True)
    span.set_attribute("iceberg.snapshots.total", len(snaps))
    if not snaps:
        return Outcome("nothing", "nothing to expire (no snapshots)")

    protected = {ref.snapshot_id for ref in table.metadata.refs.values()}
    keep_floor = {s.snapshot_id for s in snaps[: cfg.min_snapshots_to_keep]}
    cutoff_ms = time.time() * 1000 - cfg.max_snapshot_age_ms
    expirable = [
        s.snapshot_id
        for s in snaps
        if s.timestamp_ms < cutoff_ms
        and s.snapshot_id not in protected
        and s.snapshot_id not in keep_floor
    ]
    span.set_attribute("iceberg.snapshots.expirable", len(expirable))
    if not expirable:
        return Outcome(
            "nothing",
            f"nothing to expire ({len(snaps)} snapshots, all within window/floor)",
        )

    table.maintenance.expire_snapshots().by_ids(expirable).commit()
    telemetry.snapshots_expired.add(len(expirable))
    return Outcome(
        "expired",
        f"expired {len(expirable)} of {len(snaps)} snapshots",
        snapshots_expired=len(expirable),
    )


def run_operation(
    name: str, operation: str, label: str, work: Callable[[], Outcome]
) -> Outcome:
    """Run one per-table operation: log it, time it, count it, never raise.

    The two operations fail the same two ways — a lost commit race (transient,
    retried next run, not the run's fault) and everything else (an error) — so
    the handling lives here once, and the caller is left deciding only what an
    outcome means for the exit code.
    """
    started = time.monotonic()
    try:
        outcome = work()
        log.info("%s: %s: %s", name, label, outcome)
    except _LOST_RACE as exc:
        # Concurrent write won the race — fine, next night retries.
        log.warning(
            "%s: %s commit conflict (concurrent write?), retrying next run: %s",
            name,
            label,
            exc,
        )
        outcome = Outcome("conflict", str(exc))
    except Exception as exc:
        log.exception("%s: %s failed", name, label)
        outcome = Outcome("failed", str(exc))
    telemetry.record_operation(operation, outcome.kind, time.monotonic() - started)
    return outcome


def run_sweep(
    name, table, s3_io, cfg: Config, summary: "RunSummary"
) -> tuple[Outcome, orphans.SweepResult]:
    """Sweep one table's orphans and fold its numbers into the run summary.

    A function rather than three lines in the loop for two reasons. `sweep_table`
    returns more than an `Outcome` (the found/deleted counts are the whole
    output in dry-run mode) while `run_operation` — which owns the logging, the
    timing, the metric and the never-raise contract — takes something that
    returns exactly one; the closure that bridges the two belongs somewhere it
    cannot outlive the call, because `maintain_warehouse` deletes `table` at the
    end of every iteration to keep the run's RSS high-water at one table.

    The sweep runs on **every** table, including the ones compaction refuses:
    whether PyIceberg can *rewrite* a table's manifests and whether it can *read
    the file paths out of them* are different questions, and only the second one
    matters here — it is the same read the scan does on those tables every day.
    """
    result = orphans.SweepResult(Outcome("disabled", ""))

    def work() -> Outcome:
        nonlocal result
        result = orphans.sweep_table(table, s3_io, cfg)
        return result.outcome

    outcome = run_operation(name, "sweep_orphans", "orphan sweep", work)
    summary.orphan_files += result.files
    summary.orphan_bytes += result.bytes
    summary.orphan_deleted += result.deleted
    summary.orphan_unexamined += result.unexamined
    # A refused table is the sweep's own silent-failure shape. It is not an
    # error (refusing is the correct, conservative answer to a manifest that
    # will not parse or a location that looks like a bucket root), and the run
    # goes on — but it reports *zero* orphans for that table, which makes the
    # backlog metric go DOWN when the sweep stops working. Counting it is what
    # keeps `iceberg_maintenance_orphan_bytes` honest; the same lesson as the
    # un-compactable count, one module over.
    if outcome.kind == "skipped":
        summary.orphan_refused_tables.append(name)
    return outcome, result


@dataclass
class TableResult:
    """What one run did to one table, for the run report (report.py).

    The three outcomes are `Outcome.kind`s; "" is an operation that did not
    run (the table did not load). `error` is the first failure's message,
    unscrubbed: report.py scrubs it before it leaves the process.
    """

    name: str
    compaction: str = ""
    expiry: str = ""
    orphan_sweep: str = ""
    files_in: int = 0
    files_out: int = 0
    bytes_in: int = 0
    bytes_out: int = 0
    snapshots_expired: int = 0
    orphan_files: int = 0
    orphan_bytes: int = 0
    orphan_files_deleted: int = 0
    error: str = ""


@dataclass
class RunSummary:
    """What the whole run did, in the three numbers an operator needs.

    `unsupported` is the one this class exists for. It is deliberately NOT
    folded into `errors`: an un-compactable table did not fail, and making the
    run exit non-zero would send the Job into its backoff for a condition that
    is identical on the retry. But it is not a success either — the table is
    permanently not being compacted, and until 2026-08-13 that fact appeared
    nowhere: the run logged one SKIPPED line among a hundred, reported
    "12 tables scanned, 0 errors", exited 0 and stamped the success heartbeat.
    A production box carried an un-compactable dbt staging table for weeks that
    way.

    So it gets a number of its own, and `unsupported_tables` carries the names,
    because "1 un-compactable" is only actionable if you know which one.

    The number counts a property of the tables, not of tonight's run: a table
    is un-compactable whether or not the size gates would have elected it for a
    rewrite. It did not always — until 2026-08-28 the manifest check sat behind
    those gates, so lowering a threshold could take the count to zero with
    nothing repaired.
    """

    tables: int = 0
    errors: int = 0
    unsupported_tables: list[str] = field(default_factory=list)
    # What the orphan sweep FOUND, across every table — reported whether or not
    # it was armed to delete any of it. That is the point: a box running in
    # dry-run publishes the storage it is paying for and nobody is using, which
    # is a number that did not exist anywhere before.
    orphan_files: int = 0
    orphan_bytes: int = 0
    orphan_deleted: int = 0
    # Unreferenced-looking files the sweep would not judge because their key
    # does not survive URL parsing ("?", "#", tab, CR, LF). Kept, and left
    # out of orphan_files/orphan_bytes, so they are counted on their own.
    orphan_unexamined: int = 0
    # Tables whose sweep refused to run at all (see run_sweep). Named, not
    # just counted, for the same reason `unsupported_tables` is.
    orphan_refused_tables: list[str] = field(default_factory=list)
    # What compaction and expiry did, across every table, and each table's
    # own account — the run report's content (report.py).
    files_compacted_in: int = 0
    files_compacted_out: int = 0
    snapshots_expired: int = 0
    table_results: list[TableResult] = field(default_factory=list)

    @property
    def unsupported(self) -> int:
        return len(self.unsupported_tables)

    @property
    def orphan_refused(self) -> int:
        return len(self.orphan_refused_tables)


def maintain_warehouse(
    catalog,
    s3_io,
    cfg: Config,
    summary: RunSummary | None = None,
    patience: CatalogPatience | None = None,
) -> RunSummary:
    """Compact + expire every table in the warehouse.

    `summary` is filled as the run goes, so a caller that passes its own still
    has the tables done so far when the walk itself raises (the catalog
    stops answering a listing past `patience`): that is what a failed run's
    report carries.
    """
    summary = RunSummary() if summary is None else summary
    patience = CatalogPatience(cfg) if patience is None else patience
    for ns in all_namespaces(catalog, patience):
        for ident in patience.call(
            f"list tables in {'.'.join(ns)}", catalog.list_tables, ns
        ):
            summary.tables += 1
            name = ".".join(ident)
            telemetry.tables_scanned.add(1)
            with tracer.start_as_current_span(
                "iceberg.maintenance.table",
                attributes={
                    "iceberg.table": name,
                    "iceberg.namespace": ".".join(ident[:-1]),
                },
            ) as table_span:
                started = time.monotonic()
                try:
                    with tracer.start_as_current_span("iceberg.catalog.load_table"):
                        table = patience.call(
                            f"{name}: load", catalog.load_table, ident
                        )
                except Exception as exc:
                    log.exception("%s: load failed", name)
                    summary.errors += 1
                    summary.table_results.append(
                        TableResult(name=name, error=f"load failed: {exc}")
                    )
                    table_span.set_status(StatusCode.ERROR, "load failed")
                    # Only the failures are counted here — a table that loads
                    # goes on to be counted by the two operations below, and
                    # the run's denominator is tables.scanned.
                    telemetry.record_operation(
                        "load_table", "failed", time.monotonic() - started
                    )
                    continue

                # partial, not a lambda: `table` is deleted at the end of this
                # loop body, so a late-bound closure over it would be reading a
                # name that is gone by then.
                compaction = run_operation(
                    name,
                    "compact",
                    "compaction",
                    partial(compact_table, table, s3_io, cfg),
                )
                # Expiry runs even when compaction skipped or failed — it is
                # metadata-only and safe for merge-on-read tables too.
                expiry = run_operation(
                    name,
                    "expire_snapshots",
                    "snapshot expiry",
                    partial(expire_snapshots, table, cfg),
                )
                # And the sweep runs last, so it sees the snapshots expiry
                # just dropped.
                sweep, swept = run_sweep(name, table, s3_io, cfg, summary)

                # A conflict is not an error: the next run retries it. Anything
                # that raised is, and it fails the whole job's exit code.
                failed = [o for o in (compaction, expiry, sweep) if o.kind == "failed"]
                summary.errors += len(failed)
                if failed:
                    table_span.set_status(StatusCode.ERROR)

                # Un-compactable is a standing condition, not a run failure —
                # see RunSummary. Only compaction can produce it; expiry runs
                # on these tables regardless, which is why they look fine.
                if compaction.kind == "unsupported":
                    summary.unsupported_tables.append(name)

                # Counted only for what committed: a compaction that lost
                # its race wrote nothing that stayed.
                summary.files_compacted_in += compaction.files_in
                summary.files_compacted_out += compaction.files_out
                summary.snapshots_expired += expiry.snapshots_expired
                summary.table_results.append(
                    _table_result(name, compaction, expiry, sweep, swept)
                )

                # Bound the run's RSS high-water to the single largest table,
                # not the sum across the loop, before moving on.
                del table
                release_memory()

    return summary


def _table_result(
    name: str,
    compaction: Outcome,
    expiry: Outcome,
    sweep: Outcome,
    swept: orphans.SweepResult,
) -> TableResult:
    failed = [
        f"{label}: {o.message}"
        for label, o in (
            ("compaction", compaction),
            ("snapshot expiry", expiry),
            ("orphan sweep", sweep),
        )
        if o.kind == "failed"
    ]
    return TableResult(
        name=name,
        compaction=compaction.kind,
        expiry=expiry.kind,
        orphan_sweep=sweep.kind,
        files_in=compaction.files_in,
        files_out=compaction.files_out,
        bytes_in=compaction.bytes_in,
        bytes_out=compaction.bytes_out,
        snapshots_expired=expiry.snapshots_expired,
        orphan_files=swept.files,
        orphan_bytes=swept.bytes,
        orphan_files_deleted=swept.deleted,
        error=failed[0] if failed else "",
    )


def write_textfile(path: str, summary: RunSummary, cfg: Config) -> None:
    """Publish the run's numbers as a node_exporter textfile.

    Called only after a clean run (`errors == 0`) — the timestamp means "the
    last time this box finished a maintenance pass", which is what
    `BoxIcebergMaintenanceStale` reads, so a failed run must leave the previous
    value standing rather than refresh it.

    Written to a temp file in the same directory and renamed, because the node
    exporter may scrape mid-write and a half-written file is a parse error for
    the whole scrape, not just this metric.

    This used to live in a shell wrapper in the chart, to avoid rebuilding the
    image for a heartbeat. It moved here when the un-compactable count needed
    publishing too: the wrapper could only see the exit code, and the whole
    point of that count is that it is invisible in the exit code. The orphan
    figures are the same shape of fact — a warehouse can be maintained
    perfectly and still be paying for gigabytes nothing references.

    Three of these describe the *sweep* rather than the warehouse, and they
    exist because a backlog number alone cannot be alerted on. Whether the box
    is armed separates "not draining" from "not armed" (which is a decision,
    not a fault); what the run deleted separates "capped, still working" from
    "working on nothing"; and refusals are the one way the backlog figure can
    fall while the storage does not. See BoxIcebergOrphanBacklogStuck in the
    platform repo's infra/platform/observability.tf.
    """
    directory = os.path.dirname(path) or "."
    tmp = f"{path}.tmp"
    body = (
        "# HELP iceberg_maintenance_last_success_timestamp_seconds Unix time of "
        "the last maintenance run that completed with no errors.\n"
        "# TYPE iceberg_maintenance_last_success_timestamp_seconds gauge\n"
        f"iceberg_maintenance_last_success_timestamp_seconds {int(time.time())}\n"
        "# HELP iceberg_maintenance_tables_scanned Tables visited by the last "
        "clean run.\n"
        "# TYPE iceberg_maintenance_tables_scanned gauge\n"
        f"iceberg_maintenance_tables_scanned {summary.tables}\n"
        "# HELP iceberg_maintenance_tables_unsupported Tables the last clean run "
        "could not compact at all (delete files its readers would not all apply "
        "alike, or manifests PyIceberg cannot decode). Snapshot expiry still runs on them.\n"
        "# TYPE iceberg_maintenance_tables_unsupported gauge\n"
        f"iceberg_maintenance_tables_unsupported {summary.unsupported}\n"
        "# HELP iceberg_maintenance_orphan_files Files under the warehouse's "
        "table locations that no retained snapshot can reach. Reported whether "
        "or not the sweep is armed to delete them.\n"
        "# TYPE iceberg_maintenance_orphan_files gauge\n"
        f"iceberg_maintenance_orphan_files {summary.orphan_files}\n"
        "# HELP iceberg_maintenance_orphan_bytes Object storage held by those "
        "unreachable files — what the warehouse pays for and nothing reads.\n"
        "# TYPE iceberg_maintenance_orphan_bytes gauge\n"
        f"iceberg_maintenance_orphan_bytes {summary.orphan_bytes}\n"
        "# HELP iceberg_maintenance_orphan_files_deleted Unreachable files the "
        "last clean run actually removed. Zero in dry-run mode by design.\n"
        "# TYPE iceberg_maintenance_orphan_files_deleted gauge\n"
        f"iceberg_maintenance_orphan_files_deleted {summary.orphan_deleted}\n"
        "# HELP iceberg_maintenance_orphan_files_unexamined Unreferenced-looking "
        "files the sweep kept unjudged because their key holds a character a URL "
        "parser drops or cuts at ('?', '#', tab, CR, LF). Never deleted.\n"
        "# TYPE iceberg_maintenance_orphan_files_unexamined gauge\n"
        f"iceberg_maintenance_orphan_files_unexamined {summary.orphan_unexamined}\n"
        "# HELP iceberg_maintenance_orphan_sweep_armed 1 when the sweep is armed "
        "to delete on this box, 0 when it only reports. Arming is a per-box "
        "decision taken after a live-set proof.\n"
        "# TYPE iceberg_maintenance_orphan_sweep_armed gauge\n"
        f"iceberg_maintenance_orphan_sweep_armed "
        f"{int(cfg.orphan_sweep_mode == orphans.MODE_DELETE)}\n"
        "# HELP iceberg_maintenance_orphan_sweep_refused Tables whose orphan "
        "sweep refused to run (unreadable manifest, empty reference set, "
        "suspicious location). They report zero orphans, so the backlog figure "
        "understates by however much they hold.\n"
        "# TYPE iceberg_maintenance_orphan_sweep_refused gauge\n"
        f"iceberg_maintenance_orphan_sweep_refused {summary.orphan_refused}\n"
    )
    os.makedirs(directory, exist_ok=True)
    with open(tmp, "w") as fh:
        fh.write(body)
    os.chmod(tmp, 0o644)
    os.replace(tmp, path)
    log.info("wrote %s", path)


def main() -> int:
    cfg = load_config()
    # Set up before anything else worth tracing, torn down in the finally: a
    # CronJob exits long before batched spans and periodic metrics would flush
    # on their own, so an unflushed run reports nothing at all.
    shutdown_telemetry = telemetry.setup(cfg)
    started = time.monotonic()
    run_outcome = "failed"
    # The run report (report.py) is sent from the finally below whatever
    # happens in between, so a run that dies on the catalog still says so.
    run = report.RunInfo(run_id=str(uuid.uuid4()), started_at=report.utcnow())
    summary = RunSummary()
    try:
        with tracer.start_as_current_span("iceberg.maintenance.run") as run_span:
            patience = CatalogPatience(cfg)
            catalog = open_catalog(cfg, patience)
            s3_io = direct_s3_io(cfg)

            maintain_warehouse(catalog, s3_io, cfg, summary, patience)
            run.walked = True
            run_outcome = "errors" if summary.errors else "ok"
            run_span.set_attributes(
                {
                    "iceberg.tables.scanned": summary.tables,
                    "iceberg.tables.failed": summary.errors,
                    "iceberg.tables.unsupported": summary.unsupported,
                    "iceberg.orphans.files": summary.orphan_files,
                    "iceberg.orphans.bytes": summary.orphan_bytes,
                    "iceberg.orphans.deleted": summary.orphan_deleted,
                    "iceberg.orphans.unexamined": summary.orphan_unexamined,
                    "iceberg.orphans.refused": summary.orphan_refused,
                    "iceberg.outcome": run_outcome,
                }
            )
            log.info(
                "done: %d tables scanned, %d errors, %d un-compactable%s, "
                "%d orphan file(s) / %.1f MiB unreachable (%d deleted, mode=%s), "
                "%d kept unexamined%s",
                summary.tables,
                summary.errors,
                summary.unsupported,
                f" ({', '.join(summary.unsupported_tables)})"
                if summary.unsupported_tables
                else "",
                summary.orphan_files,
                summary.orphan_bytes / MIB,
                summary.orphan_deleted,
                cfg.orphan_sweep_mode,
                summary.orphan_unexamined,
                f", sweep REFUSED on {', '.join(summary.orphan_refused_tables)}"
                if summary.orphan_refused_tables
                else "",
            )
            if summary.errors:
                return 1
            if cfg.textfile_path:
                # Best-effort: a warehouse that was maintained correctly must
                # not be reported as a failed run because a hostPath was not
                # mounted. The staleness alert covers a heartbeat that stops.
                try:
                    write_textfile(cfg.textfile_path, summary, cfg)
                except Exception:
                    log.exception("could not write %s", cfg.textfile_path)
            return 0
    except Exception as exc:
        run.error = f"{type(exc).__name__}: {exc}"
        raise
    finally:
        telemetry.run_duration.record(
            time.monotonic() - started, {"iceberg.outcome": run_outcome}
        )
        # Never raises, and bounded in time: a workspace API that is down
        # costs the run a minute or two and a report kept for the next one.
        report.deliver(cfg, run, summary)
        shutdown_telemetry()
