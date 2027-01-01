"""The run's catalog reads wait out a catalog that is merely unavailable.

On a stalled box the authorizer behind the catalog stops answering (503) and
the token endpoint flaps (502) for a few minutes. The wait-for-catalog gate only
proves the catalog answered before the run, so the walk itself has to be
patient, and bounded: a catalog that is really gone must cost one round of
patience, not one per table.
"""

import pytest
import requests
from pyiceberg.exceptions import (
    ForbiddenError,
    ServerError,
    ServiceUnavailableError,
)

from iceberg_maintenance import maintenance
from iceberg_maintenance.maintenance import CatalogPatience, maintain_warehouse


class Flapping:
    """A catalog whose named reads fail `failures[name]` times, then answer."""

    def __init__(self, catalog, **failures):
        self._catalog = catalog
        self.failures = dict(failures)
        self.calls: dict[str, int] = {}

    def _maybe_fail(self, name):
        self.calls[name] = self.calls.get(name, 0) + 1
        left = self.failures.get(name, 0)
        if left:
            if left > 0:
                self.failures[name] = left - 1
            raise ServiceUnavailableError(
                "AuthorizationBackendError: Authorization service is unavailable"
            )

    def list_namespaces(self, *args):
        self._maybe_fail("list_namespaces")
        return self._catalog.list_namespaces(*args)

    def list_tables(self, ns):
        self._maybe_fail("list_tables")
        return self._catalog.list_tables(ns)

    def load_table(self, ident):
        self._maybe_fail("load_table")
        return self._catalog.load_table(ident)


def patience(cfg, attempts=5):
    slept: list[float] = []
    return CatalogPatience(
        cfg(catalog_max_attempts=attempts, catalog_retry_backoff_seconds=15),
        sleep=slept.append,
    ), slept


def test_a_table_load_waits_out_an_unavailable_catalog(table, cfg, warehouse):
    catalog = Flapping(warehouse, load_table=2)
    wait, slept = patience(cfg)

    summary = maintain_warehouse(catalog, table.io, cfg(), patience=wait)

    assert (summary.tables, summary.errors) == (1, 0)
    assert summary.table_results[0].compaction == "compacted"
    assert catalog.calls["load_table"] == 3
    assert slept == [15, 30]


def test_the_listings_wait_out_an_unavailable_catalog(table, cfg, warehouse):
    """The 2026-12-31 run ended on a table listing: the walk itself raised."""
    catalog = Flapping(warehouse, list_namespaces=1, list_tables=1)
    wait, slept = patience(cfg)

    summary = maintain_warehouse(catalog, table.io, cfg(), patience=wait)

    assert (summary.tables, summary.errors) == (1, 0)
    assert slept == [15, 15]


def test_patience_is_bounded_and_spent_once_per_run(table, cfg, warehouse):
    """A catalog that is really gone: the run's budget of waits, then one ask a table."""
    warehouse.create_table("ns.second", schema=table.schema())
    warehouse.create_table("ns.third", schema=table.schema())
    catalog = Flapping(warehouse, load_table=-1)  # never answers
    wait, slept = patience(cfg, attempts=3)  # budget: 2 x (15 + 30) s

    summary = maintain_warehouse(catalog, table.io, cfg(), patience=wait)

    assert (summary.tables, summary.errors) == (3, 3)
    assert all(r.error.startswith("load failed") for r in summary.table_results)
    assert catalog.calls["load_table"] == 3 + 3 + 1
    assert slept == [15, 30, 15, 30]


def test_the_sleep_budget_is_per_run_not_per_read(cfg):
    """A catalog that flaps on every read must not cost a round per table."""
    wait, slept = patience(cfg, attempts=3)  # budget: 2 x (15 + 30) s
    flaps = {"n": 0}

    def flapping():
        flaps["n"] += 1
        if flaps["n"] % 2:
            raise ServiceUnavailableError("down")
        return "up"

    for _ in range(6):
        assert wait.call("read", flapping) == "up"
    assert slept == [15] * 6
    # 90 s spent: the next read that fails is asked once.
    with pytest.raises(ServiceUnavailableError):
        wait.call("read", flapping)
    assert slept == [15] * 6


@pytest.mark.parametrize(
    "error",
    [
        ServiceUnavailableError("503"),
        ServerError("RESTError 502: Received unexpected JSON Payload: Bad Gateway"),
        requests.exceptions.ConnectionError("Network is unreachable"),
        requests.exceptions.Timeout("read timed out"),
    ],
)
def test_what_counts_as_unavailable_is_retried(cfg, error):
    wait, slept = patience(cfg)
    calls = []

    def flaky():
        calls.append(1)
        if len(calls) == 1:
            raise error
        return "ok"

    assert wait.call("read", flaky) == "ok"
    assert slept == [15]


def test_a_refusal_is_not_retried(cfg):
    """A 4xx is an answer: asking again changes nothing."""
    wait, slept = patience(cfg)
    calls = []

    def forbidden():
        calls.append(1)
        raise ForbiddenError("not allowed")

    with pytest.raises(ForbiddenError):
        wait.call("read", forbidden)
    assert (len(calls), slept) == (1, [])


def test_the_catalog_start_waits_out_a_flapping_token_endpoint(
    table, cfg, warehouse, monkeypatch
):
    """The second 2026-12-31 attempt died in `load_catalog` on a 502 token fetch."""
    calls = []

    def load_catalog(*args, **kwargs):
        calls.append(1)
        if len(calls) < 3:
            raise ServerError("RESTError 502: Received unexpected JSON Payload")
        return warehouse

    monkeypatch.setattr(maintenance, "load_catalog", load_catalog)
    monkeypatch.setattr(maintenance, "direct_s3_io", lambda c: table.io)
    monkeypatch.setattr(
        maintenance,
        "load_config",
        lambda: cfg(catalog_max_attempts=5, catalog_retry_backoff_seconds=0.0),
    )

    assert maintenance.main() == 0
    assert len(calls) == 3
