"""Shared fixtures: a real (local, on-disk) Iceberg warehouse, config, and an
in-memory OpenTelemetry SDK to assert against."""

import dataclasses
import os
from typing import Any

import pyarrow
import pyarrow.parquet as pq
import pytest
from opentelemetry import metrics, trace
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from pyiceberg.catalog.memory import InMemoryCatalog
from pyiceberg.expressions import AlwaysTrue
from pyiceberg.io.pyarrow import _dataframe_to_data_files
from pyiceberg.manifest import (
    DataFile,
    DataFileContent,
    FileFormat,
    ManifestContent,
    ManifestEntry,
    ManifestEntryStatus,
    ManifestWriterV2,
    write_manifest_list,
)
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.table.snapshots import Operation, Snapshot, Summary
from pyiceberg.table.update import AddSnapshotUpdate, SetSnapshotRefUpdate
from pyiceberg.transforms import IdentityTransform
from pyiceberg.typedef import Record

from iceberg_maintenance.config import MIB, Config

FILES = 12
ROWS_PER_FILE = 500
# The reserved field id of a position-delete file's `file_path` column.
DELETE_FILE_PATH_ID = 2147483546


# Connection fields are never dialled (the tests run against a local
# warehouse), so they are placeholders. The knobs are what matter: everything
# counts as "small" and the whole table is small files, so the size/fraction
# gates never stand between a test and the rewrite it wants to exercise.
_BASE = Config(
    catalog_uri="http://lakekeeper:8181/catalog",
    warehouse="default",
    oidc_client_id="client",
    oidc_client_secret="secret",
    oidc_token_url="https://auth.example/token",
    aws_endpoint_url="https://s3.example",
    aws_access_key_id="ak",
    aws_secret_access_key="sk",
    aws_region="auto",
    small_file_max_bytes=32 * MIB,
    min_input_files=4,
    min_delete_files=1,
    rewrite_min_small_fraction=0.0,
    rewrite_chunk_bytes=32 * MIB,
    commit_max_attempts=1,
    # 0: the retry tests bend attempts up and must not actually wait.
    commit_retry_backoff_seconds=0.0,
    catalog_max_attempts=1,
    catalog_retry_backoff_seconds=0.0,
    catalog_http_timeout_seconds=60.0,
    max_snapshot_age_ms=7 * 24 * 3600 * 1000,
    min_snapshots_to_keep=5,
    # The sweep is the one operation that deletes, so the shared base has it
    # OFF: a test that wants it says so (`cfg(orphan_sweep_mode="delete")`),
    # and no test acquires the power to delete by accident.
    orphan_sweep_mode="off",
    orphan_min_age_seconds=7 * 24 * 3600,
    orphan_max_deletes=1000,
)


@pytest.fixture
def cfg():
    """Factory: `cfg()` for the defaults above, `cfg(min_input_files=99)` to bend one."""

    def make(**overrides) -> Config:
        return dataclasses.replace(_BASE, **overrides)

    return make


@pytest.fixture
def warehouse(tmp_path):
    """An empty local warehouse with one namespace."""
    catalog = InMemoryCatalog("test", warehouse=str(tmp_path))
    catalog.create_namespace("ns")
    return catalog


@pytest.fixture
def table(warehouse):
    """A table of FILES small data files, one per append."""
    catalog = warehouse
    schema = pyarrow.schema(
        [
            pyarrow.field("id", pyarrow.int64(), nullable=False),
            pyarrow.field("payload", pyarrow.string(), nullable=False),
        ]
    )
    tbl = catalog.create_table("ns.small_files", schema=schema)
    for f in range(FILES):
        tbl.append(
            pyarrow.table(
                {
                    "id": list(range(f * ROWS_PER_FILE, (f + 1) * ROWS_PER_FILE)),
                    "payload": [f"row-{f}"] * ROWS_PER_FILE,
                },
                schema=schema,
            )
        )
    return tbl


EVOLVED_ROWS_PER_FILE = 10


@pytest.fixture
def evolved(warehouse):
    """A table repartitioned after its data was written (ALTER ... SET PARTITIONED BY)."""
    schema = pyarrow.schema(
        [
            pyarrow.field("id", pyarrow.int64(), nullable=False),
            pyarrow.field("g", pyarrow.int32(), nullable=False),
            pyarrow.field("h", pyarrow.int32(), nullable=False),
        ]
    )
    tbl = warehouse.create_table("ns.evolved", schema=schema)
    with tbl.update_spec() as update:
        update.add_identity("g")
    for f in range(FILES):
        ids = range(f * EVOLVED_ROWS_PER_FILE, (f + 1) * EVOLVED_ROWS_PER_FILE)
        tbl.append(
            pyarrow.table(
                {
                    "id": list(ids),
                    "g": [0] * EVOLVED_ROWS_PER_FILE,
                    "h": [0] * EVOLVED_ROWS_PER_FILE,
                },
                schema=schema,
            )
        )
    with tbl.update_spec() as update:
        update.remove_field("g")
        update.add_identity("h")
    return tbl


def commit_delete_file(
    tbl,
    rows_per_data_file=1,
    *,
    partition=None,
    content=DataFileContent.POSITION_DELETES,
    file_format=FileFormat.PARQUET,
    entry_content=None,
    manifest_content=ManifestContent.DELETES,
    removed=False,
    operation=Operation.DELETE,
    summary=None,
    spell=lambda path: path,
    aimed_at=None,
    bounds=False,
    path_bound=None,
):
    """Commit a snapshot adding one real delete file, as DuckDB does.

    PyIceberg cannot write delete files, so the parquet, manifest and manifest
    list are written by hand. It deletes the first rows of every live data file,
    or of those `aimed_at` keeps (a predicate on the path).

    `bounds` records the `file_path` column's lower and upper bounds, as DuckDB
    2.0 does: equal when the file names one data file, which is what it writes
    (one delete file per data file per statement). `path_bound` sets both to
    that value instead, as a writer that truncates them would.

    `spell` rewrites how the delete file names each target, e.g. with a scheme
    the manifests don't use: readers resolve both to the same object.

    By default it has the shape DuckDB 1.5.4 gives a table repartitioned after
    its data was written: filed under the current spec with the same partition
    value as its data files (Record[0] under spec 2 beside Record[0] under spec
    1), so PyIceberg's scan matches it to no data file, and with no
    `total-delete-files` in the summary. (With data under the new spec as well,
    DuckDB writes Record[0, None] instead; that matches nothing either.)
    """

    class _Writer(ManifestWriterV2):
        def content(self):
            return manifest_content

    spec = tbl.spec()
    snapshot_id = tbl.metadata.new_snapshot_id()
    sequence_number = tbl.metadata.next_sequence_number()
    parent = tbl.current_snapshot()
    location = f"{tbl.metadata.location}/metadata/{snapshot_id}"

    path = f"{tbl.metadata.location}/data/{snapshot_id}-deletes.parquet"
    targets = [
        (spell(task.file.file_path), position)
        for task in tbl.scan().plan_files()
        if aimed_at is None or aimed_at(task.file.file_path)
        for position in range(rows_per_data_file)
    ]
    written = pyarrow.table(
        {
            "file_path": pyarrow.array([t[0] for t in targets], pyarrow.string()),
            "pos": pyarrow.array([t[1] for t in targets], pyarrow.int64()),
        }
    )
    with tbl.io.new_output(path).create() as stream:
        pq.write_table(written, stream)

    path_bounds: dict[str, Any] = {}
    if path_bound is not None:
        path_bounds = {
            "lower_bounds": {DELETE_FILE_PATH_ID: path_bound},
            "upper_bounds": {DELETE_FILE_PATH_ID: path_bound},
        }
    elif bounds:
        named = sorted(t[0].encode() for t in targets)
        path_bounds = {
            "lower_bounds": {DELETE_FILE_PATH_ID: named[0]},
            "upper_bounds": {DELETE_FILE_PATH_ID: named[-1]},
        }
    delete_file = DataFile.from_args(
        content=content if entry_content is None else entry_content,
        file_path=path,
        file_format=file_format,
        partition=Record(0) if partition is None else partition,
        record_count=written.num_rows,
        file_size_in_bytes=tbl.io.new_input(path).__len__(),
        **path_bounds,
    )
    delete_file.spec_id = spec.spec_id
    with _Writer(
        spec,
        tbl.schema(),
        tbl.io.new_output(f"{location}-m0.avro"),
        snapshot_id,
        "null",
    ) as writer:
        writer.add_entry(
            ManifestEntry.from_args(
                status=ManifestEntryStatus.DELETED
                if removed
                else ManifestEntryStatus.ADDED,
                snapshot_id=snapshot_id,
                sequence_number=sequence_number,
                file_sequence_number=sequence_number,
                data_file=delete_file,
            )
        )
    manifest = writer.to_manifest_file()
    with write_manifest_list(
        2,
        tbl.io.new_output(f"{location}.avro"),
        snapshot_id,
        parent.snapshot_id,
        sequence_number,
        "null",
    ) as manifest_list:
        manifest_list.add_manifests([*parent.manifests(tbl.io), manifest])
    tbl.catalog.commit_table(
        tbl,
        (),
        (
            AddSnapshotUpdate(
                snapshot=Snapshot(
                    snapshot_id=snapshot_id,
                    parent_snapshot_id=parent.snapshot_id,
                    sequence_number=sequence_number,
                    timestamp_ms=parent.timestamp_ms + 1,
                    manifest_list=f"{location}.avro",
                    summary=Summary(operation, **(summary or {})),
                    schema_id=tbl.schema().schema_id,
                )
            ),
            SetSnapshotRefUpdate(
                ref_name="main",
                type="branch",
                snapshot_id=snapshot_id,
            ),
        ),
    )
    tbl.refresh()


def rewrite_files(tbl, paths):
    """A copy-on-write rewrite of these data files, as the dlt merge does it.

    Each file is read with every live position delete aimed at it applied, and
    replaced in one overwrite by a new file of the rows that are left. The
    delete files stay in the table untouched, so they now name dead paths.
    """
    deleted: dict[str, set[int]] = {}
    data = {}
    for manifest in tbl.current_snapshot().manifests(tbl.io):
        for entry in manifest.fetch_manifest_entry(tbl.io, discard_deleted=True):
            data_file = entry.data_file
            if data_file.content == DataFileContent.DATA:
                data[data_file.file_path] = data_file
                continue
            with tbl.io.new_input(data_file.file_path).open() as stream:
                named = pq.read_table(stream)
            for path, pos in zip(
                named.column("file_path").to_pylist(),
                named.column("pos").to_pylist(),
                strict=True,
            ):
                deleted.setdefault(path, set()).add(pos)
    kept = []
    for path in paths:
        with tbl.io.new_input(path).open() as stream:
            rows = pq.read_table(stream)
        gone = deleted.get(path, set())
        kept.append(rows.filter([i not in gone for i in range(rows.num_rows)]))
    with tbl.transaction() as tx:
        new_files = list(
            _dataframe_to_data_files(
                table_metadata=tx.table_metadata,
                df=pyarrow.concat_tables(kept).cast(tbl.schema().as_arrow()),
                io=tbl.io,
            )
        )
        with tx.update_snapshot().overwrite() as overwrite:
            for path in paths:
                overwrite.delete_data_file(data[path])
            for data_file in new_files:
                overwrite.append_data_file(data_file)
    tbl.refresh()


def garble_partition_names(tbl):
    """Make the current snapshot's delete manifest one PyIceberg cannot parse.

    DuckDB 1.5.4 writes this on a table partitioned by (g), then by (g, h), with
    data under both: the delete manifest's partition struct names one field
    twice. PyIceberg cannot write that, so the second name is overwritten with
    the first, of the same length, in the finished file.
    """
    manifest = next(
        m
        for m in tbl.current_snapshot().manifests(tbl.io)
        if m.content == ManifestContent.DELETES
    )
    spec = PartitionSpec(
        PartitionField(2, 1000, IdentityTransform(), "identity_g_2"),
        PartitionField(3, 1001, IdentityTransform(), "identity_h_3"),
        spec_id=tbl.spec().spec_id,
    )

    class _Writer(ManifestWriterV2):
        def content(self):
            return ManifestContent.DELETES

    (entry,) = manifest.fetch_manifest_entry(tbl.io)
    data_file = DataFile.from_args(
        content=entry.data_file.content,
        file_path=entry.data_file.file_path,
        file_format=entry.data_file.file_format,
        partition=Record(0, 0),
        record_count=entry.data_file.record_count,
        file_size_in_bytes=entry.data_file.file_size_in_bytes,
    )
    data_file.spec_id = spec.spec_id
    os.remove(manifest.manifest_path)
    with _Writer(
        spec,
        tbl.schema(),
        tbl.io.new_output(manifest.manifest_path),
        manifest.added_snapshot_id,
        "null",
    ) as writer:
        writer.add_entry(
            ManifestEntry.from_args(
                status=ManifestEntryStatus.ADDED,
                snapshot_id=manifest.added_snapshot_id,
                sequence_number=manifest.sequence_number,
                file_sequence_number=manifest.sequence_number,
                data_file=data_file,
            )
        )
    with open(manifest.manifest_path, "r+b") as file:
        garbled = file.read().replace(b"identity_h_3", b"identity_g_2")
        file.seek(0)
        file.write(garbled)


def append_rows(tbl, ids):
    tbl.append(
        pyarrow.table(
            {"id": ids, "g": [1] * len(ids), "h": [0] * len(ids)},
            schema=tbl.schema().as_arrow(),
        )
    )
    tbl.refresh()


def replace_rows(tbl, ids):
    """What dlt's `replace` does: a truncate, committed alone, then appends."""
    tbl.delete(delete_filter=AlwaysTrue())
    tbl.refresh()
    append_rows(tbl, ids)


@pytest.fixture(scope="session")
def _sdk():
    """An in-memory OpenTelemetry SDK, installed once.

    Session-scoped because the global providers can only be set once per
    process — a second `set_tracer_provider` is ignored with a warning — so
    per-test isolation comes from draining the exporter, not from reinstalling.
    Note this also proves the lazily-bound instruments in `telemetry` work:
    they are created at import, long before this provider exists.
    """
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    trace.set_tracer_provider(provider)

    reader = InMemoryMetricReader()
    metrics.set_meter_provider(MeterProvider(metric_readers=[reader]))
    return exporter, reader


@pytest.fixture
def spans(_sdk):
    """The spans finished during this test, by name — drained beforehand."""
    exporter, _ = _sdk
    exporter.clear()

    def finished() -> dict:
        return {span.name: span for span in exporter.get_finished_spans()}

    return finished


@pytest.fixture
def counter(_sdk):
    """Reads one counter's running total — the SDK's sums are cumulative."""
    _, reader = _sdk

    def total(name: str) -> float:
        collected = reader.get_metrics_data()
        return sum(
            point.value
            for resource_metric in collected.resource_metrics
            for scope_metric in resource_metric.scope_metrics
            for metric in scope_metric.metrics
            if metric.name == name
            for point in metric.data.data_points
        )

    return total
