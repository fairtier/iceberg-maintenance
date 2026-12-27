"""Compaction tests against a real (local, on-disk) Iceberg warehouse.

These exercise the properties that have actually broken in production: the
rewrite must produce the same rows in fewer files, it must read the scan
lazily (one data file at a time) instead of buffering the table, and a table
whose manifests can't be rewritten must be skipped before anything is written
rather than after a full rewrite.

The warehouse fixture and the config factory live in conftest.py.
"""

import datetime as dt
import os
from functools import partial
from types import SimpleNamespace
from typing import Any, cast

import pyarrow
import pyarrow.parquet as pq
import pytest
import requests
from conftest import (
    FILES,
    ROWS_PER_FILE,
    append_rows,
    commit_delete_file,
    garble_partition_names,
    replace_rows,
    rewrite_files,
)
from pyiceberg.exceptions import (
    CommitFailedException,
    CommitStateUnknownException,
)
from pyiceberg.expressions import AlwaysTrue
from pyiceberg.io.pyarrow import PyArrowFileIO
from pyiceberg.manifest import (
    DataFileContent,
    ManifestContent,
    ManifestFile,
)
from pyiceberg.table.snapshots import Operation
from pyiceberg.transforms import (
    BucketTransform,
    DayTransform,
    HourTransform,
    IdentityTransform,
    MonthTransform,
    TruncateTransform,
    YearTransform,
)
from pyiceberg.typedef import Record

from iceberg_maintenance import maintenance
from iceberg_maintenance.maintenance import (
    compact_table,
    delete_files_reason,
    maintain_warehouse,
    run_operation,
    stream_batches,
    unrewritable_manifest_reason,
)


def _data_files(tbl) -> list[str]:
    return [task.file.file_path for task in tbl.scan().plan_files()]


def _files_on_disk(tbl) -> set[str]:
    return {
        os.path.join(root, name)
        for root, _, names in os.walk(tbl.location())
        for name in names
    }


def _rows(tbl) -> dict:
    """Row values, order- and Arrow-string-flavour-independent.

    Compared as pydicts rather than pa.Tables on purpose: the rewrite reads
    through the scan's projected schema, so a `string` column comes back as
    `large_string` (both are Iceberg `string`, and this predates the streaming
    rewrite — PyIceberg's own reader casts the same way). The Iceberg schema
    and the values are what must not move.
    """
    return tbl.scan().to_arrow().sort_by("id").to_pydict()


def test_compaction_preserves_rows_and_shrinks_file_count(table, cfg):
    before = _rows(table)
    schema_before = table.schema()
    assert len(_data_files(table)) == FILES

    outcome = compact_table(table, table.io, cfg())

    assert outcome.kind == "compacted", outcome
    assert outcome.message.startswith("compacted"), outcome
    table.refresh()
    assert len(_data_files(table)) < FILES
    assert _rows(table) == before
    assert table.schema() == schema_before


def test_compaction_is_a_no_op_below_the_small_file_threshold(table, cfg):
    outcome = compact_table(table, table.io, cfg(min_input_files=FILES + 1))

    assert outcome.kind == "healthy", outcome
    assert len(_data_files(table)) == FILES


def test_compaction_writes_several_chunks_when_they_are_small(table, cfg):
    """A chunk cap below the table size must flush repeatedly, not once."""
    before = _rows(table)

    outcome = compact_table(table, table.io, cfg(rewrite_chunk_bytes=4096))

    assert outcome.kind == "compacted", outcome
    table.refresh()
    assert len(_data_files(table)) > 1
    assert _rows(table) == before


def test_stream_batches_reads_one_file_at_a_time(table, monkeypatch):
    """The regression guard for the 2026-07-31 OOM.

    PyIceberg's own `scan.to_arrow_batch_reader()` submits every data file to
    an executor up front and holds each finished file's batches in memory
    until the consumer catches up — O(table size), which OOM-killed the box.
    Pulling a single batch must therefore open exactly ONE data file.
    """
    import pyiceberg.io.pyarrow as pyarrow_io

    opened = []
    original = pyarrow_io._task_to_record_batches

    def counting(io, task, *args, **kwargs):
        opened.append(task.file.file_path)
        return original(io, task, *args, **kwargs)

    monkeypatch.setattr(pyarrow_io, "_task_to_record_batches", counting)

    scan = table.scan()
    tasks = list(scan.plan_files())
    assert len(tasks) == FILES

    batches = stream_batches(scan, tasks)
    first = next(batches)
    assert len(opened) == 1

    # ...and the rest still arrive: laziness must not lose data.
    rows = first.num_rows + sum(batch.num_rows for batch in batches)
    assert rows == FILES * ROWS_PER_FILE
    assert opened == [task.file.file_path for task in tasks]


def _shift_manifest_entry_headers(monkeypatch):
    """Make PyIceberg mis-decode this warehouse's manifests, as DuckDB's do.

    Tables written by DuckDB's Iceberg writer come back with the entry header
    shifted (`status` holding the snapshot id, `sequence_number` None), so the
    swap's delete manifest is rejected at commit — after the whole table has
    already been streamed into fresh parquet. Simulated by mangling the decoded
    entries the same way.
    """
    from pyiceberg.manifest import ManifestFile

    original = ManifestFile.fetch_manifest_entry

    def shifted(self, io, discard_deleted=True):
        entries = original(self, io, discard_deleted)
        for entry in entries:
            # setattr, not attribute syntax: these assignments are deliberately
            # ill-typed — that is the whole point of the fixture (PyIceberg
            # hands back a `status` that is not a status).
            setattr(entry, "status", 7366955187931005335)  # noqa: B010 — a snapshot id
            setattr(entry, "snapshot_id", None)  # noqa: B010
            setattr(entry, "sequence_number", None)  # noqa: B010
        return entries

    monkeypatch.setattr(ManifestFile, "fetch_manifest_entry", shifted)


def test_unrewritable_manifest_is_skipped_before_anything_is_written(
    table, cfg, monkeypatch
):
    """A manifest PyIceberg can't decode must cost nothing, not a full rewrite."""
    _shift_manifest_entry_headers(monkeypatch)

    before = _data_files(table)
    outcome = compact_table(table, table.io, cfg())

    assert outcome.kind == "unsupported", outcome
    assert outcome.message.startswith("SKIPPED: manifest entry status is"), outcome
    table.refresh()
    assert _data_files(table) == before


@pytest.mark.parametrize(
    "not_a_candidate",
    [
        # Every file is above the small-file threshold, so none of them counts
        # toward min_input_files: one workspace's two affected tables after
        # SMALL_FILE_MAX_BYTES dropped to 8 MiB on 2026-08-27.
        pytest.param({"small_file_max_bytes": 1}, id="below-min-input-files"),
        # Small files are a sliver of a big table — the write-amplification gate.
        pytest.param({"rewrite_min_small_fraction": 1.1}, id="below-small-fraction"),
    ],
)
def test_unrewritable_manifest_is_reported_even_when_not_a_candidate(
    table, cfg, monkeypatch, not_a_candidate
):
    """The regression guard for the 2026-08-27 silence.

    `unsupported` counts tables compaction can never run on — a property of who
    wrote the table, not of whether tonight's size gates happen to elect it. So
    a table nobody would compact anyway must still be *reported*, or tuning a
    threshold silently resolves BoxIcebergTablesUnsupported on a box where the
    interop bug is exactly where it was.
    """
    _shift_manifest_entry_headers(monkeypatch)

    outcome = compact_table(table, table.io, cfg(**not_a_candidate))

    assert outcome.kind == "unsupported", outcome


def test_healthy_manifests_are_not_reported_unrewritable(table):
    assert unrewritable_manifest_reason(table, table.current_snapshot()) is None


def _flaky_commit(
    monkeypatch, fail_times, *, apply_anyway=False, exc=None, before=None
):
    """Make the catalog fail the first `fail_times` commits of the swap.

    `apply_anyway` applies the commit before raising — the ambiguous case a
    5xx on the commit endpoint leaves behind (the write landed, the response
    did not). `before` runs just before the raise, to let another writer in.
    """
    from pyiceberg.catalog.memory import InMemoryCatalog

    original = InMemoryCatalog.commit_table
    state = {"calls": 0, "armed": False}

    def flaky(self, table, requirements, updates):
        if not state["armed"] or state["calls"] >= fail_times:
            return original(self, table, requirements, updates)
        state["calls"] += 1
        if apply_anyway:
            original(self, table, requirements, updates)
        if before is not None:
            before()
        raise (exc or requests.exceptions.ConnectionError("catalog gone"))

    monkeypatch.setattr(InMemoryCatalog, "commit_table", flaky)
    return state


def test_commit_is_retried_when_the_catalog_is_unavailable(table, cfg, monkeypatch):
    """The regression guard for the 2026-08-27 loss.

    A completed rewrite is minutes of streaming and gigabytes through object
    storage; the commit is one HTTP call. Throwing the first away because the
    second was refused turns a blip into a night of orphans.
    """
    before = _rows(table)
    state = _flaky_commit(monkeypatch, fail_times=2)
    state["armed"] = True

    outcome = compact_table(table, table.io, cfg(commit_max_attempts=5))

    assert outcome.kind == "compacted", outcome
    assert state["calls"] == 2
    table.refresh()
    assert len(_data_files(table)) < FILES
    assert _rows(table) == before


def test_commit_gives_up_after_the_attempt_budget(table, cfg, monkeypatch):
    """Bounded, not infinite: concurrencyPolicy is Forbid, so a pinned run
    would eat the following nights too."""
    state = _flaky_commit(monkeypatch, fail_times=99)
    state["armed"] = True

    with pytest.raises(requests.exceptions.ConnectionError):
        compact_table(table, table.io, cfg(commit_max_attempts=3))

    assert state["calls"] == 3
    table.refresh()
    assert len(_data_files(table)) == FILES  # untouched


def test_a_lost_commit_race_is_not_retried(table, cfg, monkeypatch):
    """A concurrent writer advanced the branch: the rewrite is stale by
    definition, so yield rather than insist.

    One catalog call in all: neither `commit_swap` nor the retry inside
    PyIceberg's `commit_transaction` may offer it again.
    """
    state = _flaky_commit(
        monkeypatch, fail_times=99, exc=CommitFailedException("someone else won")
    )
    state["armed"] = True

    with pytest.raises(CommitFailedException):
        compact_table(table, table.io, cfg(commit_max_attempts=5))

    assert state["calls"] == 1


def test_the_inner_retry_does_not_clobber_a_concurrent_writer(
    table, cfg, warehouse, monkeypatch
):
    """The same hazard as the test below, on pyiceberg's own retry path.

    `test_a_concurrent_write_during_the_retry_is_not_clobbered` guards the
    retry *we* wrote. Since 0.12.0 there is a second one underneath it: on
    `CommitFailedException` the transaction refreshes and rebuilds the swap
    against whatever the branch head is now, which is the rebase `commit_swap`
    refuses to do. With `delete(ALWAYS_TRUE)` it would drop the concurrent
    writer's rows. `_without_inner_retry` turns it off; if a future bump moves
    that knob, this test and the next are what notice.
    """
    import pyarrow

    def concurrent_append():
        other = warehouse.load_table("ns.small_files")
        other.append(
            pyarrow.table(
                {"id": [999_999], "payload": ["written-by-someone-else"]},
                schema=other.schema().as_arrow(),
            )
        )

    state = _flaky_commit(
        monkeypatch,
        fail_times=1,
        exc=CommitFailedException("someone else won"),
        before=concurrent_append,
    )
    state["armed"] = True

    with pytest.raises(CommitFailedException):
        compact_table(table, table.io, cfg(commit_max_attempts=1))

    # The rewrite yielded before the rebase: one call, and their row is live.
    assert state["calls"] == 1
    table.refresh()
    assert 999_999 in _rows(table)["id"]
    assert len(_rows(table)["id"]) == FILES * ROWS_PER_FILE + 1


@pytest.mark.parametrize("operation", list(Operation))
def test_a_racing_delete_is_not_undone_whatever_its_label(
    evolved, cfg, warehouse, monkeypatch, operation
):
    """A delete committed while the rewrite streams makes the rewrite stale.

    PyIceberg's retry looks for such deletes only in snapshots labelled
    `delete` or `overwrite`, and rebases the swap over any other.
    """
    real = maintenance._dataframe_to_data_files
    raced = []

    def racing(*args, **kwargs):
        if not raced:
            raced.append(warehouse.load_table("ns.evolved"))
            commit_delete_file(raced[0], operation=operation)
        return real(*args, **kwargs)

    monkeypatch.setattr(maintenance, "_dataframe_to_data_files", racing)

    with pytest.raises(CommitFailedException):
        compact_table(evolved, evolved.io, cfg())

    evolved.refresh()
    assert evolved.current_snapshot() == raced[0].current_snapshot()


class _ForeignIO(PyArrowFileIO):
    """What a catalog that forces `py-io-impl` hands out: an IO we cannot use."""

    def new_input(self, location):
        raise ModuleNotFoundError("No module named 's3fs'")

    new_output = delete = new_input


def _catalog_hands_out_a_foreign_io(monkeypatch):
    from pyiceberg.catalog.sql import SqlCatalog

    original = SqlCatalog.load_table

    def load_table(self, identifier):
        loaded = original(self, identifier)
        loaded.io = _ForeignIO()
        return loaded

    monkeypatch.setattr(SqlCatalog, "load_table", load_table)


def test_a_lost_race_is_a_conflict_whatever_io_the_catalog_hands_out(
    table, cfg, monkeypatch
):
    """A refresh on the way to the verdict must not turn it into `failed`."""
    table.io = PyArrowFileIO()

    def concurrent_append():
        other = table.catalog.load_table(table.name())
        other.io = PyArrowFileIO()
        other.append(other.scan(limit=1).to_arrow())

    state = _flaky_commit(
        monkeypatch,
        fail_times=1,
        exc=CommitFailedException("someone else won"),
        before=concurrent_append,
    )
    state["armed"] = True
    _catalog_hands_out_a_foreign_io(monkeypatch)

    outcome = run_operation(
        "ns.small_files",
        "compact",
        "compaction",
        partial(compact_table, table, table.io, cfg()),
    )

    assert outcome.kind == "conflict", outcome


def test_a_landed_commit_is_recognised_whatever_io_the_catalog_hands_out(
    table, cfg, monkeypatch
):
    """`_swap_already_landed` reads manifests, right after a refresh."""
    state = _flaky_commit(
        monkeypatch,
        fail_times=1,
        apply_anyway=True,
        exc=CommitStateUnknownException("504 from the catalog"),
    )
    state["armed"] = True
    _catalog_hands_out_a_foreign_io(monkeypatch)

    outcome = compact_table(table, PyArrowFileIO(), cfg(commit_max_attempts=5))

    assert outcome.kind == "compacted", outcome
    assert state["calls"] == 1


def test_turning_off_the_inner_retry_never_reaches_the_catalog(table, cfg, warehouse):
    assert compact_table(table, table.io, cfg()).kind == "compacted"
    assert warehouse.load_table("ns.small_files").properties == {}
    assert table.properties == {}


def test_a_manifest_pyiceberg_cannot_parse_is_unsupported_not_failed(
    evolved, cfg, warehouse
):
    """DuckDB's delete manifest on a table whose partitioning changed twice.

    As `failed` it ended every nightly run non-zero and stopped the heartbeat
    for the whole warehouse, for as long as the table existed.
    """
    commit_delete_file(evolved)
    garble_partition_names(evolved)
    files = _files_on_disk(evolved)

    summary = maintain_warehouse(
        warehouse, PyArrowFileIO(), cfg(orphan_sweep_mode="delete")
    )

    assert summary.errors == 0
    assert summary.unsupported_tables == ["ns.evolved"]
    assert summary.orphan_refused_tables == ["ns.evolved"]
    assert _files_on_disk(evolved) == files


def test_a_landed_commit_is_not_committed_twice(table, cfg, monkeypatch):
    """500/502/504 on the commit endpoint says "state unknown", not "failed".

    The write may have been applied and only the response lost, so the retry
    re-reads the table instead of taking the exception at its word — otherwise
    it mints a second, identical snapshot for nothing.
    """
    before = _rows(table)
    state = _flaky_commit(
        monkeypatch,
        fail_times=1,
        apply_anyway=True,
        exc=CommitStateUnknownException("504 from the catalog"),
    )
    state["armed"] = True

    outcome = compact_table(table, table.io, cfg(commit_max_attempts=5))

    assert outcome.kind == "compacted", outcome
    assert state["calls"] == 1
    table.refresh()
    snapshots_after_the_swap = [
        s
        for s in table.metadata.snapshots
        if s.snapshot_id == table.metadata.current_snapshot_id
    ]
    assert len(snapshots_after_the_swap) == 1
    assert len(_data_files(table)) < FILES
    assert _rows(table) == before


def test_a_concurrent_write_during_the_retry_is_not_clobbered(table, cfg, monkeypatch):
    """The hazard the retry introduces, and must not fall into.

    The swap is `delete(ALWAYS_TRUE) + append(our files)` — safe only against
    the snapshot it was planned on. Refreshing onto a snapshot somebody *else*
    produced would make that delete succeed and silently drop their rows.
    """
    import pyarrow

    def concurrent_append():
        other = table.catalog.load_table(table.name())
        other.append(
            pyarrow.table(
                {"id": [999_999], "payload": ["written-by-someone-else"]},
                schema=other.schema().as_arrow(),
            )
        )

    state = _flaky_commit(monkeypatch, fail_times=1, before=concurrent_append)
    state["armed"] = True

    with pytest.raises(CommitFailedException, match="stale"):
        compact_table(table, table.io, cfg(commit_max_attempts=5))

    table.refresh()
    assert 999_999 in _rows(table)["id"]


def _assert_left_untouched(tbl, cfg):
    head = tbl.current_snapshot().snapshot_id
    files = _data_files(tbl)

    outcome = compact_table(tbl, tbl.io, cfg())

    assert outcome.kind == "unsupported", outcome
    assert outcome.message.startswith("SKIPPED: has delete files"), outcome
    tbl.refresh()
    assert tbl.current_snapshot().snapshot_id == head
    assert _data_files(tbl) == files


@pytest.mark.parametrize(
    "summary",
    [
        # DuckDB 1.5.3/1.5.4: the key is simply not there.
        pytest.param(None, id="summary-silent"),
        # A later writer counting on from a summary that had no total.
        pytest.param({"total-delete-files": "0"}, id="summary-says-zero"),
    ],
)
def test_unmatched_delete_files_are_skipped(evolved, cfg, summary):
    """The regression guard for compaction bringing deleted rows back.

    Both signals the job used to rely on say "no deletes" here: the summary
    carries no count and PyIceberg's scan matches the delete file to nothing.
    The rewrite then read the data files without the deletes and committed
    them, while still reporting "compacted".
    """
    commit_delete_file(evolved, summary=summary)
    assert not any(task.delete_files for task in evolved.scan().plan_files())

    _assert_left_untouched(evolved, cfg)


def test_delete_files_are_reported_even_when_not_a_candidate(evolved, cfg):
    """`unsupported` is a property of the table, not of tonight's size gates."""
    commit_delete_file(evolved)

    outcome = compact_table(evolved, evolved.io, cfg(min_input_files=FILES + 1))

    assert outcome.kind == "unsupported", outcome


def test_a_delete_manifest_whose_every_entry_was_removed_does_not_block(evolved, cfg):
    """A removed delete applies to nothing, whatever it names: it is not read."""
    commit_delete_file(evolved, removed=True)
    before = _rows(evolved)

    outcome = compact_table(evolved, evolved.io, cfg())

    assert outcome.kind == "compacted", outcome
    evolved.refresh()
    assert _rows(evolved) == before


def test_a_data_typed_entry_in_a_delete_manifest_counts(evolved, cfg):
    """The manifest's label is evidence by itself, whatever its entries claim."""
    commit_delete_file(evolved, entry_content=DataFileContent.DATA)

    _assert_left_untouched(evolved, cfg)


def test_a_delete_entry_in_a_data_manifest_counts(evolved, cfg):
    """A DATA label on the manifest does not vouch for its entries."""
    commit_delete_file(evolved, manifest_content=ManifestContent.DATA)

    _assert_left_untouched(evolved, cfg)


def test_a_removed_delete_entry_in_a_data_manifest_is_seen_and_does_not_block(evolved):
    """Only reading removed entries too can see this one; removed, it applies to nothing."""
    commit_delete_file(evolved, manifest_content=ManifestContent.DATA, removed=True)

    assert delete_files_reason(evolved, evolved.current_snapshot()) is None


def test_dead_deletes_do_not_block_compaction_and_rows_survive_it(evolved, cfg):
    """After a truncate or replace, deletes carried forward can reach nothing.

    Counts the rows through a real rewrite: nothing is lost, and the deletes
    (aimed at files long gone) take nothing from the rows the replace wrote.
    """
    commit_delete_file(evolved, 3, summary={"total-delete-files": "1"})
    replace_rows(evolved, list(range(1000, 1007)))
    for k in range(5):
        append_rows(evolved, [2000 + k])
    expected = sorted([*range(1000, 1007), *range(2000, 2005)])
    # The truncate left the summary's count standing. It is stale, not evidence.
    assert int(evolved.current_snapshot().summary["total-delete-files"]) > 0

    outcome = compact_table(evolved, evolved.io, cfg())

    assert outcome.kind == "compacted", outcome
    evolved.refresh()
    assert sorted(evolved.scan().to_arrow().column("id").to_pylist()) == expected
    assert sum(task.file.record_count for task in evolved.scan().plan_files()) == 12


def test_one_data_file_older_than_the_deletes_still_blocks(evolved, cfg):
    """A partial drop: the older files the deletes apply to are still live."""
    commit_delete_file(evolved)
    evolved.delete(delete_filter="id == 0")
    evolved.refresh()

    _assert_left_untouched(evolved, cfg)


def _with_sequence(monkeypatch, sequence_of):
    """Rewrite the data sequence number PyIceberg resolved for each entry."""
    original = ManifestFile.fetch_manifest_entry

    def patched(self, io, discard_deleted=True):
        entries = original(self, io, discard_deleted)
        for entry in entries:
            entry.sequence_number = sequence_of(entry)
        return entries

    monkeypatch.setattr(ManifestFile, "fetch_manifest_entry", patched)


def test_dead_deletes_do_not_block_whatever_the_sequence_numbers(
    evolved, cfg, monkeypatch
):
    """A position delete applies by path; at a path no live file has, to nothing.

    Here every data file sits at the same sequence number as the delete, which
    the spec would let it reach, but none of them is a file it names.
    """
    commit_delete_file(evolved)
    replace_rows(evolved, [1, 2, 3])
    newest_data = max(
        entry.sequence_number
        for manifest in evolved.current_snapshot().manifests(evolved.io)
        if manifest.content == ManifestContent.DATA
        for entry in manifest.fetch_manifest_entry(evolved.io)
    )
    _with_sequence(monkeypatch, lambda entry: newest_data)

    assert delete_files_reason(evolved, evolved.current_snapshot()) is None


@pytest.mark.parametrize("unresolved", ["data", "delete"])
def test_an_unresolved_sequence_number_does_not_decide(
    evolved, monkeypatch, unresolved
):
    """Sequence numbers play no part in the exemption, resolved or not."""
    commit_delete_file(evolved)
    replace_rows(evolved, [1, 2, 3])
    data = unresolved == "data"
    _with_sequence(
        monkeypatch,
        lambda entry: (
            None
            if (entry.data_file.content == DataFileContent.DATA) == data
            else entry.sequence_number
        ),
    )

    assert delete_files_reason(evolved, evolved.current_snapshot()) is None


def test_a_data_entry_pyiceberg_cannot_decode_blocks(evolved, monkeypatch):
    """Its status may say live, so its path may be one a dead-looking delete names."""
    commit_delete_file(evolved)
    replace_rows(evolved, [1, 2, 3])
    original = ManifestFile.fetch_manifest_entry

    def garbled(self, io, discard_deleted=True):
        entries = original(self, io, discard_deleted)
        for entry in entries:
            if entry.data_file.content == DataFileContent.DATA:
                cast(Any, entry).status = 7351982743  # DuckDB's shape: a snapshot id
        return entries

    monkeypatch.setattr(ManifestFile, "fetch_manifest_entry", garbled)

    assert delete_files_reason(evolved, evolved.current_snapshot())


def test_a_live_path_named_by_an_old_delete_still_blocks(evolved, cfg):
    """DELETE, truncate, then the same files re-added under a new sequence number.

    Every data file is newer than the delete, so the spec says it cannot apply.
    DuckDB applies it by path anyway, so a rewrite would move DuckDB's row count.
    """
    paths = _data_files(evolved)
    commit_delete_file(evolved, 3)
    evolved.delete(delete_filter=AlwaysTrue())
    evolved.refresh()
    evolved.add_files(paths)
    evolved.refresh()

    _assert_left_untouched(evolved, cfg)


def test_a_live_path_spelled_differently_by_an_old_delete_still_blocks(evolved, cfg):
    """The path check compares objects, not strings: a scheme is not a new file."""
    paths = _data_files(evolved)
    commit_delete_file(
        evolved,
        3,
        spell=lambda path: path if path.startswith("file:") else f"file://{path}",
    )
    evolved.delete(delete_filter=AlwaysTrue())
    evolved.refresh()
    evolved.add_files(paths)
    evolved.refresh()

    _assert_left_untouched(evolved, cfg)


def test_an_unreadable_delete_file_fails_rather_than_exempts(evolved, cfg):
    commit_delete_file(evolved)
    deletes = [
        entry.data_file.file_path
        for manifest in evolved.current_snapshot().manifests(evolved.io)
        if manifest.content == ManifestContent.DELETES
        for entry in manifest.fetch_manifest_entry(evolved.io)
    ]
    replace_rows(evolved, [1, 2, 3])
    evolved.io.delete(deletes[0])
    head = evolved.current_snapshot().snapshot_id

    outcome = run_operation(
        "t", "compact", "compaction", partial(compact_table, evolved, evolved.io, cfg())
    )

    assert outcome.kind == "failed", outcome
    evolved.refresh()
    assert evolved.current_snapshot().snapshot_id == head


def test_dead_equality_deletes_still_block(evolved, cfg):
    """PyIceberg's plan raises on them, so exempting one is a nightly `failed`."""
    commit_delete_file(evolved, content=DataFileContent.EQUALITY_DELETES)
    replace_rows(evolved, [1, 2, 3])

    assert delete_files_reason(evolved, evolved.current_snapshot())


def test_dead_deletes_on_a_v3_table_still_block(evolved):
    """The swap cannot commit v3, so exempting one is a rewrite that always fails."""
    commit_delete_file(evolved)
    replace_rows(evolved, [1, 2, 3])
    v3 = SimpleNamespace(
        metadata=SimpleNamespace(format_version=3), io=evolved.io, name=evolved.name
    )

    assert delete_files_reason(v3, evolved.current_snapshot())


def test_an_emptied_table_with_dead_deletes_has_no_delete_reason(evolved):
    commit_delete_file(evolved)
    evolved.delete(delete_filter=AlwaysTrue())
    evolved.refresh()

    assert delete_files_reason(evolved, evolved.current_snapshot()) is None


DELETED_PER_FILE = 7


def _duckdb_deletes(tbl, paths, *, bounds=True):
    """DuckDB 2.0.1's DELETE: one position-delete file per data file it touches,
    its `file_path` bounds both equal to that file's path."""
    for path in paths:
        commit_delete_file(
            tbl,
            DELETED_PER_FILE,
            partition=Record(),
            aimed_at=lambda candidate, path=path: candidate == path,
            bounds=bounds,
        )


def _checksum(tbl) -> tuple[int, int]:
    """Row count and an order-independent sum of per-row hashes, deletes applied."""
    rows = tbl.scan().to_arrow()
    pairs = zip(
        rows.column("id").to_pylist(), rows.column("payload").to_pylist(), strict=True
    )
    return rows.num_rows, sum(hash(pair) for pair in pairs)


def _expected_after_deletes(paths, deleted_from) -> tuple[int, int]:
    """What the table holds once the first rows of `deleted_from` are deleted.

    Read from the raw parquet, positions dropped by hand, so it is no Iceberg
    reader's opinion of the deletes.
    """
    pairs = []
    for path in paths:
        rows = pq.read_table(path).to_pydict()
        skip = DELETED_PER_FILE if path in deleted_from else 0
        pairs += list(zip(rows["id"], rows["payload"], strict=True))[skip:]
    return len(pairs), sum(hash(pair) for pair in pairs)


@pytest.mark.parametrize(
    "bounds", [pytest.param(True, id="from-bounds"), pytest.param(False, id="read")]
)
def test_deletes_a_rewrite_left_behind_do_not_block_and_rows_survive(
    table, cfg, bounds
):
    """The spike's case: DuckDB DELETE, the files it named rewritten, then compaction.

    The merge rewrites the files DuckDB deleted from with the deletes applied and
    leaves the delete files in the metadata, aimed at paths that are now gone.
    The files it did not touch are older than those deletes, which is what kept
    the old, sequence-number exemption from ever passing again.
    """
    paths = _data_files(table)
    touched = [paths[f] for f in (1, 4, 7)]
    _duckdb_deletes(table, touched, bounds=bounds)
    expected = _expected_after_deletes(paths, touched)
    assert _checksum(table) == expected
    assert delete_files_reason(table, table.current_snapshot())

    rewrite_files(table, touched)
    assert _checksum(table) == expected
    untouched = set(_data_files(table)) & set(paths)
    assert len(untouched) == FILES - len(touched)

    outcome = compact_table(table, table.io, cfg())

    assert outcome.kind == "compacted", outcome
    table.refresh()
    assert _checksum(table) == expected
    assert not set(_data_files(table)) & set(paths)
    # Dead, and dropped with the rest by the swap.
    assert _delete_files(table) == []


def test_bounds_decide_without_reading_the_delete_file(table, cfg):
    """DuckDB's equal bounds pin a delete file to one path; its contents are not read.

    The delete files are removed from storage after the rewrite, so a read
    would fail the table: compacting shows that none happened.
    """
    paths = _data_files(table)
    _duckdb_deletes(table, paths[:2])
    deletes = [
        entry.data_file.file_path
        for manifest in table.current_snapshot().manifests(table.io)
        if manifest.content == ManifestContent.DELETES
        for entry in manifest.fetch_manifest_entry(table.io)
    ]
    rewrite_files(table, paths[:2])
    for path in deletes:
        table.io.delete(path)

    outcome = compact_table(table, table.io, cfg())

    assert outcome.kind == "compacted", outcome


def test_equal_bounds_that_may_be_truncated_are_not_trusted(table, monkeypatch):
    """A 16-character bound is a prefix of many paths; the file is read instead."""
    paths = _data_files(table)
    commit_delete_file(
        table,
        3,
        partition=Record(),
        aimed_at=lambda path: path == paths[0],
        path_bound=paths[0][:16].encode(),
    )
    rewrite_files(table, paths[:1])
    read = []
    real = maintenance.pq.ParquetFile

    def recording(source, *args, **kwargs):
        read.append(source)
        return real(source, *args, **kwargs)

    monkeypatch.setattr(maintenance.pq, "ParquetFile", recording)

    assert delete_files_reason(table, table.current_snapshot()) is None
    assert read, "a bound that may be truncated decided without reading the file"


def _delete_files(tbl) -> list[str]:
    """Every live delete file of the current snapshot, read from its manifests."""
    return [
        entry.data_file.file_path
        for manifest in tbl.current_snapshot().manifests(tbl.io)
        for entry in manifest.fetch_manifest_entry(tbl.io, discard_deleted=True)
        if manifest.content != ManifestContent.DATA
        or entry.data_file.content != DataFileContent.DATA
    ]


def _assert_deletes_applied_and_dropped(tbl, cfg, expected, **overrides):
    """Compaction applies the live deletes, rows as `expected`, and leaves none."""
    assert _checksum(tbl) == expected
    assert _delete_files(tbl)

    outcome = compact_table(tbl, tbl.io, cfg(**overrides))

    assert outcome.kind == "compacted", outcome
    assert "applying and dropping" in outcome.message, outcome
    tbl.refresh()
    assert _checksum(tbl) == expected
    assert _delete_files(tbl) == []
    assert delete_files_reason(tbl, tbl.current_snapshot()) is None
    assert maintenance._just_compacted(tbl.current_snapshot())
    return outcome


@pytest.mark.parametrize(
    "bounds", [pytest.param(True, id="from-bounds"), pytest.param(False, id="read")]
)
def test_live_deletes_are_applied_and_dropped(table, cfg, bounds):
    """DuckDB 2.0.1's DELETE on live files: the rewrite drops the rows they name.

    The expectation comes from the raw parquet, positions dropped by hand, so it
    is no Iceberg reader's opinion of the deletes.
    """
    paths = _data_files(table)
    touched = [paths[f] for f in (0, 5, 11)]
    _duckdb_deletes(table, touched, bounds=bounds)

    _assert_deletes_applied_and_dropped(
        table, cfg, _expected_after_deletes(paths, touched)
    )


def test_overlapping_deletes_remove_each_row_once(table, cfg):
    """Two delete files naming the same positions: DuckDB DELETE, then UPDATE."""
    paths = _data_files(table)
    commit_delete_file(
        table,
        3,
        partition=Record(),
        aimed_at=lambda path: path == paths[2],
        bounds=True,
    )
    _duckdb_deletes(table, paths[2:3])

    _assert_deletes_applied_and_dropped(
        table, cfg, _expected_after_deletes(paths, paths[2:3])
    )


def test_a_delete_file_naming_one_rewritten_and_one_live_file_is_applied(table, cfg):
    """Unequal bounds say nothing, so the file is read and its live rows dropped."""
    paths = _data_files(table)
    commit_delete_file(
        table,
        DELETED_PER_FILE,
        partition=Record(),
        aimed_at=lambda path: path in paths[:2],
        bounds=True,
    )
    rewrite_files(table, paths[:1])
    live = _data_files(table)

    _assert_deletes_applied_and_dropped(
        table, cfg, _expected_after_deletes(live, paths[1:2])
    )


def test_deletes_on_a_partitioned_table_are_applied(evolved, cfg):
    """Filed under the partition of the file they name, as the spec has it."""
    append_rows(evolved, list(range(500, 520)))
    new = [
        path for path in _data_files(evolved) if path not in _data_files_before(evolved)
    ]
    commit_delete_file(
        evolved,
        5,
        partition=Record(0),
        aimed_at=lambda path: path in new,
        bounds=True,
    )
    before = sorted(evolved.scan().to_arrow().column("id").to_pylist())
    assert len(before) == FILES * 10 + 20 - 5

    outcome = compact_table(evolved, evolved.io, cfg())

    assert outcome.kind == "compacted", outcome
    evolved.refresh()
    assert sorted(evolved.scan().to_arrow().column("id").to_pylist()) == before
    assert _delete_files(evolved) == []


def _data_files_before(tbl) -> list[str]:
    """The data files of the snapshot before the current one."""
    parent = tbl.metadata.snapshot_by_id(tbl.current_snapshot().parent_snapshot_id)
    return [
        task.file.file_path
        for task in tbl.scan(snapshot_id=parent.snapshot_id).plan_files()
    ]


def test_deletes_make_a_table_due_whatever_the_small_file_gates_say(table, cfg):
    paths = _data_files(table)
    _duckdb_deletes(table, paths[:1])

    _assert_deletes_applied_and_dropped(
        table,
        cfg,
        _expected_after_deletes(paths, paths[:1]),
        min_input_files=FILES + 1,
        rewrite_min_small_fraction=1.1,
    )


def test_fewer_deletes_than_the_threshold_wait_for_the_gates(table, cfg):
    paths = _data_files(table)
    _duckdb_deletes(table, paths[:2])
    head = table.current_snapshot().snapshot_id

    outcome = compact_table(
        table, table.io, cfg(min_input_files=FILES + 1, min_delete_files=3)
    )

    assert outcome.kind == "healthy", outcome
    assert "2 delete file(s)" in outcome.message, outcome
    table.refresh()
    assert table.current_snapshot().snapshot_id == head


def test_a_reader_that_misses_a_delete_commits_nothing(table, cfg, monkeypatch):
    """The row check: the manifests and delete files say how many rows survive.

    Here the reader ignores the positions it is handed, as PyIceberg's own
    matching does on some DuckDB 1.5 tables. The rewrite holds every row, the
    deleted ones too, and must not be committed.
    """
    paths = _data_files(table)
    _duckdb_deletes(table, paths[:1])
    head = table.current_snapshot().snapshot_id
    real = maintenance.ArrowScan._record_batches_from_scan_tasks_and_deletes

    def deaf(self, tasks, deletes_per_file):
        return real(self, tasks, {})

    monkeypatch.setattr(
        maintenance.ArrowScan, "_record_batches_from_scan_tasks_and_deletes", deaf
    )

    outcome = run_operation(
        "t", "compact", "compaction", partial(compact_table, table, table.io, cfg())
    )

    assert outcome.kind == "failed", outcome
    assert "not committed" in outcome.message, outcome
    table.refresh()
    assert table.current_snapshot().snapshot_id == head


def test_a_delete_committed_during_the_rewrite_survives(
    table, cfg, warehouse, monkeypatch
):
    """The swap drops every delete file: only those of the snapshot it read.

    A DuckDB DELETE that lands while the rewrite streams is not in the rewrite,
    so the swap must lose the race rather than drop it.
    """
    paths = _data_files(table)
    _duckdb_deletes(table, paths[:1])
    real = maintenance._dataframe_to_data_files
    raced = []

    def racing(*args, **kwargs):
        if not raced:
            raced.append(warehouse.load_table("ns.small_files"))
            _duckdb_deletes(raced[0], paths[1:2])
        return real(*args, **kwargs)

    monkeypatch.setattr(maintenance, "_dataframe_to_data_files", racing)

    outcome = run_operation(
        "t", "compact", "compaction", partial(compact_table, table, table.io, cfg())
    )

    assert outcome.kind == "conflict", outcome
    table.refresh()
    assert table.current_snapshot() == raced[0].current_snapshot()
    assert _checksum(table) == _expected_after_deletes(paths, paths[:2])


def test_the_swap_counts_the_dropped_deletes_in_its_summary(table, cfg):
    """`total-delete-files` comes out at zero, where the parent counted them."""
    paths = _data_files(table)
    for count, path in enumerate(paths[:2], start=1):
        commit_delete_file(
            table,
            DELETED_PER_FILE,
            partition=Record(),
            aimed_at=lambda candidate, path=path: candidate == path,
            bounds=True,
            summary={
                "total-data-files": str(FILES),
                "total-delete-files": str(count),
                "total-position-deletes": str(count * DELETED_PER_FILE),
            },
        )

    assert compact_table(table, table.io, cfg()).kind == "compacted"

    table.refresh()
    swap = table.current_snapshot().summary
    assert swap["removed-delete-files"] == "2"
    assert swap["total-delete-files"] == "0"
    assert swap["total-position-deletes"] == "0"


def test_the_swap_is_one_replace_snapshot(table, cfg):
    """Compaction is one `replace` snapshot on top of the one it read.

    Two snapshots (a `delete` emptying the table, then an `append`) left a
    state to time-travel to with no rows, and readers that follow a table by
    its appends took the compaction for new data.
    """
    paths = _data_files(table)
    _duckdb_deletes(table, paths[:2])
    table.refresh()
    read = table.current_snapshot()
    rows = table.scan().to_arrow().num_rows

    assert compact_table(table, table.io, cfg(min_delete_files=1)).kind == "compacted"

    table.refresh()
    swap = table.current_snapshot()
    assert swap.parent_snapshot_id == read.snapshot_id
    assert swap.summary.operation == Operation.REPLACE
    assert swap.summary["iceberg-maintenance.compacted"] == "true"
    assert swap.summary["added-records"] == str(rows)
    assert swap.summary["deleted-data-files"] == str(len(paths))
    assert swap.summary["removed-delete-files"] == "2"
    assert [s.snapshot_id for s in table.metadata.snapshots][-2:] == [
        read.snapshot_id,
        swap.snapshot_id,
    ]
    # The manifest list is the rewrite's manifest and nothing else.
    manifests = swap.manifests(table.io)
    assert len(manifests) == 1
    assert manifests[0].added_snapshot_id == swap.snapshot_id
    # No snapshot of the table's history holds an empty table.
    for snapshot in table.metadata.snapshots:
        assert table.scan(snapshot_id=snapshot.snapshot_id).to_arrow().num_rows
    assert table.scan().to_arrow().num_rows == rows


def test_a_later_delete_on_a_compacted_table_blocks_again(table, cfg):
    paths = _data_files(table)
    _duckdb_deletes(table, paths[:1])
    rewrite_files(table, paths[:1])
    assert compact_table(table, table.io, cfg()).kind == "compacted"
    table.refresh()

    _duckdb_deletes(table, _data_files(table))

    assert delete_files_reason(table, table.current_snapshot())


def test_unreadable_manifests_fail_and_write_nothing(table, cfg, monkeypatch):
    """A read error is a fault, not a property of the table: never a skip."""

    def unreadable(self, io, discard_deleted=True):
        raise OSError("connection reset")

    monkeypatch.setattr(ManifestFile, "fetch_manifest_entry", unreadable)

    head = table.current_snapshot().snapshot_id
    outcome = run_operation(
        "t", "compact", "compaction", partial(compact_table, table, table.io, cfg())
    )

    assert outcome.kind == "failed", outcome
    table.refresh()
    assert table.current_snapshot().snapshot_id == head


def test_delete_files_are_counted_as_unsupported_and_named(evolved, cfg, warehouse):
    commit_delete_file(evolved)

    summary = maintain_warehouse(warehouse, evolved.io, cfg())

    assert (summary.errors, summary.unsupported_tables) == (0, ["ns.evolved"])


def test_a_table_without_delete_files_has_no_delete_reason(table):
    assert delete_files_reason(table, table.current_snapshot()) is None


def test_an_evolved_table_without_delete_files_still_compacts(evolved, cfg):
    """The guard is about deletes, not about partition evolution."""
    before = _rows(evolved)

    outcome = compact_table(evolved, evolved.io, cfg())

    assert outcome.kind == "compacted", outcome
    evolved.refresh()
    assert _rows(evolved) == before


@pytest.mark.parametrize(
    ("column", "transform"),
    [
        ("date", YearTransform()),
        ("date", MonthTransform()),
        ("date", DayTransform()),
        ("timestamp", YearTransform()),
        ("timestamp", MonthTransform()),
        ("timestamp", DayTransform()),
        ("timestamp", HourTransform()),
        ("id", BucketTransform(4)),
        ("text", BucketTransform(4)),
        ("date", BucketTransform(4)),
        ("timestamp", BucketTransform(4)),
        ("id", TruncateTransform(10)),
        ("text", TruncateTransform(1)),
    ],
    ids=str,
)
def test_a_table_partitioned_by_a_transform_is_compacted(
    warehouse, cfg, column, transform
):
    """Writing one needs `pyiceberg_core`, which only the extra installs.

    Without it every night failed on such a table with NotInstalledError. The
    data is written before the table is partitioned, so the compaction is the
    first to compute a partition.
    """
    start = dt.datetime(2024, 11, 30, 22)
    moments = [start + dt.timedelta(hours=7 * i) for i in range(40)]
    rows = pyarrow.table(
        {
            "id": pyarrow.array(range(40), pyarrow.int64()),
            "text": [f"{i % 3}-{i}" for i in range(40)],
            "date": pyarrow.array(
                [None, *(m.date() for m in moments[1:])], pyarrow.date32()
            ),
            "timestamp": pyarrow.array([None, *moments[1:]], pyarrow.timestamp("us")),
        }
    )
    tbl = warehouse.create_table("ns.transformed", schema=rows.schema)
    for offset in range(0, 40, 4):
        tbl.append(rows.slice(offset, 4))
    with tbl.update_spec() as update:
        update.add_field(column, transform, "part")
    before = _rows(tbl)

    outcome = compact_table(tbl, tbl.io, cfg())

    assert outcome.kind == "compacted", outcome
    tbl.refresh()
    assert _rows(tbl) == before
    to_partition = transform.transform(tbl.schema().find_type(column))
    to_internal = {
        "date": lambda v: (v - dt.date(1970, 1, 1)).days,
        "timestamp": lambda v: (
            (v - dt.datetime(1970, 1, 1)) // dt.timedelta(microseconds=1)
        ),
    }.get(column, lambda v: v)
    for task in tbl.scan().plan_files():
        values = pq.read_table(task.file.file_path)[column].to_pylist()
        partitions = {
            None if v is None else to_partition(to_internal(v)) for v in values
        }
        assert partitions == {task.file.partition[0]}


def _partitioned(warehouse, files_per_partition, column="g", transform=None):
    """A table of 12 partitions, written by `files_per_partition` appends."""
    rows = pyarrow.table(
        {
            "id": pyarrow.array(range(24), pyarrow.int64()),
            "g": pyarrow.array([i % 12 for i in range(24)], pyarrow.int32()),
            "day": pyarrow.array(
                [dt.date(2024, 1 + i % 12, 1 + i % 2) for i in range(24)]
            ),
        }
    )
    tbl = warehouse.create_table("ns.partitioned", schema=rows.schema)
    with tbl.update_spec() as update:
        update.add_field(column, transform or IdentityTransform(), "part")
    for _ in range(files_per_partition):
        tbl.append(rows)
    return tbl, rows


def _head(tbl):
    tbl.refresh()
    return tbl.current_snapshot().snapshot_id


@pytest.mark.parametrize(
    ("column", "transform"),
    [("g", IdentityTransform()), ("day", MonthTransform())],
    ids=["plain-column", "month"],
)
def test_one_small_file_per_partition_is_healthy(warehouse, cfg, column, transform):
    """A rewrite would write the same 12 files again, every night."""
    tbl, _ = _partitioned(warehouse, 1, column, transform)
    head = _head(tbl)
    files = _files_on_disk(tbl)

    outcome = compact_table(tbl, tbl.io, cfg())

    assert outcome.kind == "healthy", outcome
    assert _head(tbl) == head
    assert _files_on_disk(tbl) == files


@pytest.mark.parametrize(
    ("column", "transform"),
    [("g", IdentityTransform()), ("day", MonthTransform())],
    ids=["plain-column", "month"],
)
def test_the_second_run_writes_nothing_to_a_partitioned_table(
    warehouse, cfg, column, transform
):
    tbl, _ = _partitioned(warehouse, 3, column, transform)
    before = _rows(tbl)
    assert len(_data_files(tbl)) == 36

    assert compact_table(tbl, tbl.io, cfg()).kind == "compacted"
    head = _head(tbl)
    files = _files_on_disk(tbl)
    assert len(_data_files(tbl)) == 12
    assert _rows(tbl)["id"] == before["id"]

    # A fresh load, as the next night does it.
    again = warehouse.load_table("ns.partitioned")
    assert compact_table(again, again.io, cfg()).kind == "healthy"
    assert _head(again) == head
    assert _files_on_disk(again) == files


def test_the_second_run_writes_nothing_when_full_chunks_stay_small(table, cfg):
    """Data that compresses well: every output file is born small."""
    on_disk = sum(t.file.file_size_in_bytes for t in table.scan().plan_files())
    small_chunks = cfg(rewrite_chunk_bytes=on_disk // 7)
    assert compact_table(table, table.io, small_chunks).kind == "compacted"
    head = _head(table)
    assert len(_data_files(table)) >= small_chunks.min_input_files

    outcome = compact_table(table, table.io, cfg())

    assert outcome.kind == "healthy", outcome
    assert "nothing written since" in outcome.message
    assert _head(table) == head


def test_a_compacted_table_is_compacted_again_once_it_was_written_to(warehouse, cfg):
    tbl, rows = _partitioned(warehouse, 2)
    assert compact_table(tbl, tbl.io, cfg()).kind == "compacted"
    tbl.refresh()
    tbl.append(rows)

    assert compact_table(tbl, tbl.io, cfg()).kind == "compacted"

    tbl.refresh()
    assert len(_data_files(tbl)) == 12
    assert tbl.scan().to_arrow().num_rows == 72


def test_a_chunk_does_not_split_a_partition_it_could_hold(warehouse, cfg):
    """The files of a partition are spread over the scan; its rows must not be."""
    partitions, rows_each = 4, 20_000
    rows = pyarrow.table(
        {
            "id": pyarrow.array([0] * partitions * rows_each, pyarrow.int64()),
            "g": pyarrow.array(
                [g for g in range(partitions) for _ in range(rows_each)],
                pyarrow.int32(),
            ),
        }
    )
    tbl = warehouse.create_table("ns.spread", schema=rows.schema)
    with tbl.update_spec() as update:
        update.add_identity("g")
    for _ in range(4):
        tbl.append(rows)
    one_partition = 4 * rows.nbytes // partitions

    outcome = compact_table(
        tbl, tbl.io, cfg(rewrite_chunk_bytes=one_partition * 5 // 4)
    )

    assert outcome.kind == "compacted", outcome
    tbl.refresh()
    assert len(_data_files(tbl)) == partitions
    assert tbl.scan().to_arrow().num_rows == 4 * partitions * rows_each


def test_files_from_before_a_coarser_partitioning_are_merged(warehouse, cfg):
    """By day, then by month: the days of one month belong in one file."""
    days = [dt.date(2024, 1, 1) + dt.timedelta(days=i) for i in range(60)]
    rows = pyarrow.table({"id": range(60), "day": days})
    tbl = warehouse.create_table("ns.coarser", schema=rows.schema)
    with tbl.update_spec() as update:
        update.add_field("day", DayTransform(), "by_day")
    tbl.append(rows)
    with tbl.update_spec() as update:
        update.remove_field("by_day")
        update.add_field("day", MonthTransform(), "by_month")

    assert compact_table(tbl, tbl.io, cfg()).kind == "compacted"

    tbl.refresh()
    assert len(_data_files(tbl)) == 2
    assert _rows(tbl)["id"] == list(range(60))


def test_a_delete_that_spells_a_live_path_differently_is_not_applied(table, cfg):
    """The spec, Java and PyIceberg match a position delete's path exactly.

    `file://<path>` reaches the same object but no reader applies it; DuckDB
    might. Applying it would delete rows every reader shows, so it is a skip.
    """
    commit_delete_file(
        table, 3, partition=Record(), spell=lambda path: f"file://{path}"
    )

    _assert_left_untouched(table, cfg)


def test_a_scan_that_misses_a_live_file_rewrites_nothing(table, cfg, monkeypatch):
    """The swap removes every live data file, so the rewrite must read them all."""
    from pyiceberg.table import DataScan

    original = DataScan.plan_files

    def short(self):
        return list(original(self))[1:]

    monkeypatch.setattr(DataScan, "plan_files", short)
    head = table.current_snapshot().snapshot_id

    outcome = run_operation(
        "t", "compact", "compaction", partial(compact_table, table, table.io, cfg())
    )

    assert outcome.kind == "failed", outcome
    assert "not rewritten" in outcome.message, outcome
    table.refresh()
    assert table.current_snapshot().snapshot_id == head


def test_a_live_empty_data_file_does_not_stop_compaction(table, cfg):
    """PyIceberg's plan skips a file with no rows; the live-set check must too."""
    empty = f"{table.metadata.location}/data/empty.parquet"
    pq.write_table(table.schema().as_arrow().empty_table(), empty)
    table.add_files([empty])
    table.refresh()
    before = _rows(table)

    outcome = compact_table(table, table.io, cfg())

    assert outcome.kind == "compacted", outcome
    table.refresh()
    assert _rows(table) == before
    assert empty not in _data_files(table)


def test_bounds_that_spell_a_live_path_differently_are_not_applied(table, cfg):
    paths = _data_files(table)
    commit_delete_file(
        table,
        3,
        partition=Record(),
        aimed_at=lambda path: path == paths[0],
        spell=lambda path: f"file://{path}",
        path_bound=f"file://{paths[0]}".encode(),
    )

    _assert_left_untouched(table, cfg)
