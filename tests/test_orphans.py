"""Orphan-sweep tests against a real (local, on-disk) Iceberg warehouse.

This is the one part of the job that deletes files, so the tests are written
around what must *not* happen. In order of how much they would cost:

  * a file the current snapshot reads is never an orphan;
  * a file only an older, still-retained snapshot reads is never an orphan
    either — that is the time-travel window, and it is a product promise;
  * a file young enough to be someone's in-flight upload is never an orphan,
    however unreachable it looks;
  * nothing at all is deleted unless the sweep is explicitly armed.

Only then: the files that genuinely are garbage — the previous generation a
compaction replaced, and parquet a lost commit left behind — do get found, and
do get removed once expiry has let go of them.

The warehouse fixture and the config factory live in conftest.py.
"""

import os
import time

import pyarrow.parquet as pq
import pytest
from conftest import FILES, commit_delete_file, garble_partition_names
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import CommitStateUnknownException, ServiceUnavailableError
from pyiceberg.io.pyarrow import PyArrowFileIO

from iceberg_maintenance import orphans
from iceberg_maintenance.maintenance import compact_table, expire_snapshots
from iceberg_maintenance.orphans import (
    SweepRefused,
    find_orphans,
    referenced_files,
    sweep_table,
)

# Far enough past every file the fixtures write that the age floor never
# silently explains a result. Tests that are about the floor set it themselves.
LATER = time.time() + 3650 * 86400


def _io() -> PyArrowFileIO:
    """The same FileIO the job builds — connection properties are never dialled."""
    return PyArrowFileIO()


def _stray(table, name: str = "leftover.parquet") -> str:
    """A file under the table's location that no snapshot knows about.

    This is exactly what a lost commit leaves: real parquet in the data
    directory, referenced by nothing, invisible to snapshot expiry.
    """
    path = os.path.join(table.location(), "data", name)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as fh:
        fh.write(b"PAR1" + b"\0" * 1020)
    return path


def _rows(tbl) -> dict:
    return tbl.scan().to_arrow().sort_by("id").to_pydict()


def test_a_live_table_has_no_orphans(table, cfg):
    """Every file under an untouched table's location is reachable."""
    _, found, listed, _ = find_orphans(table, _io(), cfg(), now=LATER)

    assert found == []
    assert listed > FILES  # data files + manifests + manifest lists + metadata


def test_referenced_files_covers_every_data_file_the_scan_plans(table):
    refs = referenced_files(table, _io())
    io = _io()

    planned = {
        orphans.normalize(io, task.file.file_path) for task in table.scan().plan_files()
    }
    assert planned <= refs


def test_an_unreferenced_file_is_found_but_not_deleted_in_dry_run(table, cfg):
    stray = _stray(table)

    result = sweep_table(table, _io(), cfg(orphan_sweep_mode="dry-run"), now=LATER)

    assert result.outcome.kind == "orphans", result.outcome
    assert result.files == 1
    assert result.deleted == 0
    assert "DRY RUN" in result.outcome.message
    assert os.path.exists(stray)


def test_a_young_unreferenced_file_is_left_alone(table, cfg):
    """The age floor, which is what protects a concurrent writer mid-upload."""
    stray = _stray(table)

    # `now` is the moment the file was written, so it is zero seconds old.
    result = sweep_table(table, _io(), cfg(orphan_sweep_mode="delete"), now=time.time())

    assert result.outcome.kind == "clean", result.outcome
    assert os.path.exists(stray)


def test_arming_the_sweep_removes_it_and_leaves_the_table_readable(table, cfg):
    stray = _stray(table)
    before = _rows(table)

    result = sweep_table(table, _io(), cfg(orphan_sweep_mode="delete"), now=LATER)

    assert result.outcome.kind == "swept", result.outcome
    assert (result.files, result.deleted) == (1, 1)
    assert not os.path.exists(stray)
    table.refresh()
    assert _rows(table) == before


def test_off_mode_does_not_even_look(table, cfg):
    stray = _stray(table)

    result = sweep_table(table, _io(), cfg(orphan_sweep_mode="off"), now=LATER)

    assert result.outcome.kind == "disabled", result.outcome
    assert (result.files, result.deleted) == (0, 0)
    assert os.path.exists(stray)


def test_a_retained_snapshots_files_survive_a_compaction(table, cfg):
    """The time-travel window, pinned.

    After a rewrite the previous generation of data files is unreferenced by
    the *current* snapshot and referenced by an older one that is still inside
    the window. Deleting it would break time travel — and reads of any client
    holding that snapshot id.
    """
    before = {task.file.file_path for task in table.scan().plan_files()}
    assert compact_table(table, table.io, cfg()).kind == "compacted"
    table.refresh()

    _, found, _, _ = find_orphans(table, _io(), cfg(), now=LATER)

    io = _io()
    orphaned = {orphan.path for orphan in found}
    for path in before:
        assert orphans.normalize(io, path) not in {
            orphans.normalize(io, candidate) for candidate in orphaned
        }


def test_expiry_is_what_releases_the_old_generation(table, cfg):
    """...and once it has, the sweep is what actually frees the storage.

    This is the whole point of the module: compaction on its own *adds* to the
    bill, because the generation it replaced stays in object storage forever.
    """
    before = {task.file.file_path for task in table.scan().plan_files()}
    assert compact_table(table, table.io, cfg()).kind == "compacted"
    table.refresh()

    # Let go of every snapshot but the current one.
    expiring = cfg(max_snapshot_age_ms=0, min_snapshots_to_keep=1)
    assert expire_snapshots(table, expiring).kind == "expired"
    table.refresh()

    result = sweep_table(table, _io(), cfg(orphan_sweep_mode="delete"), now=LATER)

    assert result.outcome.kind == "swept", result.outcome
    assert result.deleted >= len(before)
    for path in before:
        assert not os.path.exists(path)
    # The table itself is untouched by all of it.
    assert len(_rows(table)["id"]) == FILES * 500


def test_the_cap_truncates_loudly_rather_than_deleting_everything(table, cfg, caplog):
    for n in range(4):
        _stray(table, f"leftover-{n}.parquet")

    result = sweep_table(
        table, _io(), cfg(orphan_sweep_mode="delete", orphan_max_deletes=2), now=LATER
    )

    assert (result.files, result.deleted) == (4, 2)
    assert "capped at 2 of 4" in caplog.text


def test_a_shallow_location_is_refused(cfg):
    io = _io()
    for location in ("s3://bucket", "s3://bucket/warehouse"):
        with pytest.raises(SweepRefused, match="path component"):
            orphans._guard_location(io, location)
    # One level deeper is a real Lakekeeper table location.
    orphans._guard_location(io, "s3://bucket/warehouse/tbl-uuid")


def test_an_unreadable_manifest_deletes_nothing(table, cfg, monkeypatch):
    """Partial knowledge is not knowledge. It must not become a delete list."""
    stray = _stray(table)

    def boom(*args, **kwargs):
        raise OSError("manifest unreadable")

    monkeypatch.setattr(
        "pyiceberg.manifest.ManifestFile.fetch_manifest_entry", boom, raising=True
    )

    with pytest.raises(OSError):
        find_orphans(table, _io(), cfg(orphan_sweep_mode="delete"), now=LATER)
    assert os.path.exists(stray)


def _catalog_goes_away(monkeypatch, exc=None):
    """From here on the catalog answers nothing, though object storage still does."""

    def unavailable(*args, **kwargs):
        raise exc or ServiceUnavailableError("AuthorizationBackendError")

    monkeypatch.setattr(SqlCatalog, "load_table", unavailable)
    monkeypatch.setattr(SqlCatalog, "commit_table", unavailable)


def _recommit_old_file(warehouse, path):
    """Another writer adds a file that has been lying around for longer than the floor."""
    other = warehouse.load_table("ns.small_files")
    io = _io()
    with io.new_output(path).create(overwrite=True) as stream:
        pq.write_table(other.scan(limit=5).to_arrow(), stream)
    other.add_files([path])


def test_a_catalog_lost_after_the_load_deletes_nothing(table, cfg, monkeypatch):
    """The sweep's picture of the table is as old as the load.

    The manifests come straight from object storage, so nothing on the way to a
    delete used to notice that the catalog had stopped answering.
    """
    stray = _stray(table)
    _catalog_goes_away(monkeypatch)

    with pytest.raises(ServiceUnavailableError):
        sweep_table(table, _io(), cfg(orphan_sweep_mode="delete"), now=LATER)

    assert os.path.exists(stray)


def test_a_file_committed_since_the_load_is_not_deleted(table, cfg, warehouse):
    """Old by mtime, unreferenced when the table was loaded, live now."""
    adopted = _stray(table, "adopted.parquet")
    stray = _stray(table)
    _recommit_old_file(warehouse, adopted)

    result = sweep_table(table, _io(), cfg(orphan_sweep_mode="delete"), now=LATER)

    assert os.path.exists(adopted)
    assert not os.path.exists(stray)
    assert (result.files, result.deleted) == (1, 1)
    table.refresh()
    assert len(_rows(table)["id"]) == FILES * 500 + 5


@pytest.mark.parametrize("gone", ["dropped", "replaced"])
def test_a_table_that_is_no_longer_the_one_loaded_is_refused(
    table, cfg, warehouse, gone
):
    """A dropped table can still be undropped; a new one may share the location."""
    stray = _stray(table)
    warehouse.drop_table("ns.small_files")
    if gone == "replaced":
        warehouse.create_table(
            "ns.small_files", schema=table.schema(), location=table.location()
        )

    result = sweep_table(table, _io(), cfg(orphan_sweep_mode="delete"), now=LATER)

    assert result.outcome.kind == "skipped", result.outcome
    assert os.path.exists(stray)


@pytest.mark.parametrize("landed", [False, True])
def test_an_expiry_the_catalog_never_confirmed_releases_nothing(
    table, cfg, warehouse, monkeypatch, landed
):
    """The catalog fails halfway through a table, at the expiry commit.

    Whether the commit was applied or not, the sweep in the same run must not
    act on it: a file only an expired snapshot reads is garbage only once the
    catalog has said the snapshot is gone.
    """
    from iceberg_maintenance.maintenance import maintain_warehouse

    assert compact_table(table, table.io, cfg()).kind == "compacted"
    real_commit = SqlCatalog.commit_table

    def lost_response(self, *args, **kwargs):
        if landed:
            real_commit(self, *args, **kwargs)
        _catalog_goes_away(monkeypatch)
        raise CommitStateUnknownException("504 from the catalog")

    monkeypatch.setattr(SqlCatalog, "commit_table", lost_response)
    before = {
        os.path.join(root, name)
        for root, _, names in os.walk(table.location())
        for name in names
    }

    summary = maintain_warehouse(
        warehouse,
        _io(),
        cfg(
            min_input_files=99,
            max_snapshot_age_ms=0,
            min_snapshots_to_keep=1,
            orphan_sweep_mode="delete",
            orphan_min_age_seconds=-3600,
        ),
    )

    assert summary.orphan_deleted == 0
    assert summary.errors >= 1
    assert all(os.path.exists(path) for path in before)


def test_a_manifest_pyiceberg_cannot_parse_refuses_the_sweep(evolved, cfg):
    """Its entries are unknown, so nothing under the location is known garbage."""
    commit_delete_file(evolved)
    garble_partition_names(evolved)
    stray = _stray(evolved)

    result = sweep_table(evolved, _io(), cfg(orphan_sweep_mode="delete"), now=LATER)

    assert result.outcome.kind == "skipped", result.outcome
    assert os.path.exists(stray)


def test_the_loop_reports_orphans_in_the_run_summary(table, cfg, warehouse, spans):
    from iceberg_maintenance.maintenance import maintain_warehouse

    _stray(table)
    # Nothing here may compact — this test is about the sweep's numbers
    # reaching the summary, not about a rewrite happening first.
    summary = maintain_warehouse(
        warehouse,
        table.io,
        cfg(min_input_files=FILES + 1, orphan_sweep_mode="dry-run"),
    )

    assert summary.errors == 0
    assert summary.orphan_files == 0  # the stray is seconds old — age floor
    assert "iceberg.sweep_orphans" in spans()


# --- Keys that are not URLs ---------------------------------------------------
#
# PyIceberg reads a location as a URL: `file:///w/t/data/x#1.parquet` parses to
# the path `/w/t/data/x`. Before, the reference set held that reading and the
# listing held the literal key, so the live file looked unreferenced and an
# armed sweep deleted it. The fixtures spell the reference with a scheme, which
# is what sends it through the URL parser (a bare local path is not parsed).


def _commit_literal(table, name: str) -> str:
    """Commit a data file whose key holds `name` literally; return its key.

    Its statistics are read from the file under its plain path, which PyIceberg
    does not parse as a URL, and the reference committed is the `file://` URL
    of the same key: what a writer that stores keys verbatim produces.
    """
    import pyarrow
    from pyiceberg.io.pyarrow import parquet_file_to_data_file

    path = os.path.join(table.location(), "data", name)
    pq.write_table(
        pyarrow.table(
            {"id": pyarrow.array([10_000], pyarrow.int64()), "payload": ["literal"]},
            schema=table.schema().as_arrow(),
        ),
        path,
    )
    data_file = parquet_file_to_data_file(_io(), table.metadata, path)
    # `file_path` has no setter; position 1 is the field it reads.
    data_file[1] = "file://" + path
    assert data_file.file_path == "file://" + path
    with table.transaction() as tx, tx.update_snapshot().fast_append() as append:
        append.append_data_file(data_file)
    return path


@pytest.mark.parametrize("name", ["part#1.parquet", "part?x=1.parquet"])
def test_a_live_file_whose_key_is_not_a_url_survives_an_armed_sweep(table, cfg, name):
    live = _commit_literal(table, name)
    stray = _stray(table)

    result = sweep_table(table, _io(), cfg(orphan_sweep_mode="delete"), now=LATER)

    assert os.path.exists(live), result.outcome
    assert result.outcome.kind == "swept", result.outcome
    assert result.deleted == 1  # the plain stray: the sweep was armed
    assert result.unexamined == 0  # referenced literally, so not in doubt
    assert not os.path.exists(stray)


@pytest.mark.parametrize(
    "name", ["stray#2.parquet", "stray?v=2.parquet", "a\tb.parquet"]
)
def test_an_unreferenced_key_that_is_not_a_url_is_kept_and_reported(
    table, cfg, name, caplog
):
    """It can be compared with no reference exactly, so it is not judged."""
    kept = _stray(table, name)
    stray = _stray(table)

    result = sweep_table(table, _io(), cfg(orphan_sweep_mode="delete"), now=LATER)

    assert os.path.exists(kept)
    assert not os.path.exists(stray)
    assert result.deleted == 1
    assert result.unexamined == 1
    assert "cannot be compared exactly" in result.outcome.message
    assert name.split("\t")[0] in caplog.text


def test_the_truncated_reading_of_a_reference_is_kept_too(table, cfg):
    """`x#1` may name `x` to an engine that cuts at `#`, as Java's S3FileIO does."""
    _commit_literal(table, "part#1.parquet")
    truncated = _stray(table, "part")

    result = sweep_table(table, _io(), cfg(orphan_sweep_mode="delete"), now=LATER)

    assert os.path.exists(truncated), result.outcome


@pytest.mark.parametrize(
    "location",
    [
        "s3://b/wh/ns/t#2",
        "s3://b/wh/ns/t?x",
        "s3://b/wh/ns/t\n2",
        "file:/w/wh/ns/t#2",
        "s3:/b/wh/ns/t#2",
    ],
)
def test_a_location_that_is_not_a_url_is_refused(location):
    """Its listing would start from `b/wh/ns/t`: another table's directory."""
    with pytest.raises(SweepRefused, match="part of a URL"):
        orphans._guard_location(_io(), location)


def test_spellings_and_round_trips():
    io = _io()
    assert orphans.spellings(io, "s3://b/t/x#1.parquet") == {"b/t/x", "b/t/x#1.parquet"}
    assert orphans.spellings(io, "s3a://b/t//x.parquet") == {"b/t/x.parquet"}
    assert orphans.spellings(io, "/w/t/x#1.parquet") == {"w/t/x#1.parquet"}
    assert orphans.round_trips(io, "s3", "b/t/x.parquet")
    assert orphans.round_trips(io, "s3", "b/t/ts=2024-01-01%3A00/x.parquet")
    for key in ("b/t/x#1.parquet", "b/t/x?1.parquet", "b/t/x\t1.parquet"):
        assert not orphans.round_trips(io, "s3", key), key


def test_files_an_earlier_delete_removed_are_released_after_a_compaction(table, cfg):
    """A whole-file delete leaves a manifest of DELETED entries behind.

    The swap must not carry it into its snapshot: the sweep counts DELETED
    entries as references, so the file they name would never be freed.
    """
    before = {task.file.file_path for task in table.scan().plan_files()}
    table.delete("payload == 'row-0'")
    table.refresh()
    removed = before - {task.file.file_path for task in table.scan().plan_files()}
    assert removed
    assert compact_table(table, table.io, cfg()).kind == "compacted"
    table.refresh()
    expiring = cfg(max_snapshot_age_ms=0, min_snapshots_to_keep=1)
    assert expire_snapshots(table, expiring).kind == "expired"
    table.refresh()

    result = sweep_table(table, _io(), cfg(orphan_sweep_mode="delete"), now=LATER)

    assert result.outcome.kind == "swept", result.outcome
    for path in before:
        assert not os.path.exists(path)
