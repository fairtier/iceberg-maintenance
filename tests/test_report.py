"""The run report: built from what the run did, scrubbed, kept, and sent.

The HTTP tests run a real local server playing both the OIDC token endpoint
and workspace-api's Connect endpoint, so what goes over the wire (the token
grant, the bearer header, the JSON body) is what a box would see.
"""

import json
import os
import threading
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from iceberg_maintenance import maintenance, report
from iceberg_maintenance.maintenance import RunSummary, TableResult, maintain_warehouse


class FakeAPI:
    """Token endpoint + ReportMaintenanceRun, answering `status` per call."""

    def __init__(self):
        self.statuses: list[int] = []
        self.reports: list[dict] = []
        self.auth: list[str] = []
        self.tokens = 0
        api = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format, *args):
                pass

            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                if self.path == "/token":
                    api.tokens += 1
                    assert b"grant_type=client_credentials" in body
                    out = json.dumps({"access_token": f"tok{api.tokens}"}).encode()
                    self.send_response(200)
                else:
                    assert self.path == report.PROCEDURE
                    api.auth.append(self.headers["Authorization"])
                    status = api.statuses.pop(0) if api.statuses else 200
                    if status == 200:
                        api.reports.append(json.loads(body))
                    out = b"{}"
                    self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


@pytest.fixture
def api():
    a = FakeAPI()
    yield a
    a.server.shutdown()


@pytest.fixture
def rcfg(cfg, api, tmp_path):
    def make(**overrides):
        base = {
            "report_url": api.url,
            "report_outbox_dir": str(tmp_path / "outbox"),
            "oidc_token_url": api.url + "/token",
        }
        base.update(overrides)
        return cfg(**base)

    return make


def run_info(**kw):
    return report.RunInfo(run_id=str(uuid.uuid4()), started_at=report.utcnow(), **kw)


def no_sleep(_):
    pass


def test_the_status_follows_the_walk_and_the_errors(cfg):
    assert report.status_of(run_info(walked=True), RunSummary()) == "success"
    assert report.status_of(run_info(walked=True), RunSummary(errors=2)) == "partial"
    assert report.status_of(run_info(), RunSummary(errors=0)) == "failed"
    # Walked, but something raised after: the exit code says failed, so does
    # the report.
    assert report.status_of(run_info(walked=True, error="x"), RunSummary()) == "failed"


def test_scrub_removes_the_runs_credentials_and_credential_shapes(cfg):
    c = cfg(
        oidc_client_secret="s3cr3t-value",
        aws_secret_access_key="AKsecret/with+chars",
        aws_access_key_id="AKIAEXAMPLE",
    )
    text = (
        "boom s3cr3t-value AKsecret%2Fwith%2Bchars AKIAEXAMPLE\n"
        "https://user:pw@host.example/x Bearer abc.def.ghi "
        "https://b.example/k?X-Amz-Signature=deadbeef&X-Amz-Credential=AK/2026"
    )
    out = report.scrub(text, c)
    for leaked in ("s3cr3t", "AKsecret", "AKIAEXAMPLE", "pw@", "abc.def", "deadbeef"):
        assert leaked not in out, out
    assert "\n" not in out
    assert "\x00" not in report.scrub("a\x00b\x1bc", c)
    assert len(report.scrub("x" * 5000, c)) == report.ERROR_MAX_LEN


def test_the_report_carries_what_the_loop_did(table, cfg, warehouse):
    c = cfg(orphan_sweep_mode="dry-run")
    summary = maintain_warehouse(warehouse, table.io, c)
    body = report.build(c, run_info(walked=True), summary)

    run = body["run"]
    assert run["status"] == "success"
    assert run["orphan_sweep_mode"] == "dry-run"
    assert run["tables_scanned"] == 1
    assert run["files_compacted_in"] == 12 and run["files_compacted_out"] == 1
    assert run["version"]
    [t] = body["tables"]
    assert t["name"] == "ns.small_files"
    assert (t["compaction"], t["files_in"], t["files_out"]) == ("compacted", 12, 1)
    assert t["bytes_in"] > 0 and t["bytes_out"] > 0
    assert t["orphan_sweep"] in ("clean", "orphans")
    assert t["error_message"] == ""


def test_a_failed_table_is_named_with_its_scrubbed_error(
    table, cfg, warehouse, monkeypatch
):
    def boom(*a, **k):
        raise RuntimeError("cannot reach https://u:hunter2@s3.example/b")

    monkeypatch.setattr(maintenance, "compact_table", boom)
    c = cfg()
    summary = maintain_warehouse(warehouse, table.io, c)
    body = report.build(c, run_info(walked=True), summary)

    assert body["run"]["status"] == "partial"
    assert body["run"]["operations_failed"] == 1
    [t] = body["tables"]
    assert t["compaction"] == "failed"
    assert t["error_message"].startswith("compaction: cannot reach")
    assert "hunter2" not in t["error_message"]


def test_a_huge_warehouse_is_cut_and_counted(cfg):
    summary = RunSummary(
        tables=1200, table_results=[TableResult(name=f"ns.t{i}") for i in range(1200)]
    )
    body = report.build(cfg(), run_info(walked=True), summary)
    assert len(body["tables"]) == report.MAX_TABLES
    assert body["run"]["tables_omitted"] == 200


def test_delivered_with_a_bearer_token_and_removed_from_the_outbox(api, rcfg):
    c = rcfg()
    run = run_info(walked=True)
    report.deliver(c, run, RunSummary(tables=3), sleep=no_sleep)

    assert [r["run"]["run_id"] for r in api.reports] == [run.run_id]
    assert api.auth == ["Bearer tok1"]
    assert os.listdir(c.report_outbox_dir) == []


def test_a_401_fetches_a_fresh_token_once(api, rcfg):
    api.statuses = [401]
    report.deliver(rcfg(), run_info(walked=True), RunSummary(), sleep=no_sleep)
    assert api.auth == ["Bearer tok1", "Bearer tok2"]
    assert len(api.reports) == 1


def test_an_api_that_is_down_keeps_the_report_for_the_next_run(api, rcfg):
    c = rcfg()
    first = run_info()
    api.statuses = [503, 503, 503]
    slept = []
    report.deliver(c, first, RunSummary(), sleep=slept.append)

    # Three tries with the bounded pauses between, then kept, readable only
    # by the job's own user.
    assert slept == list(report.RETRY_DELAYS_SECONDS)
    [kept] = os.listdir(c.report_outbox_dir)
    assert kept == f"{first.run_id}.json"
    assert os.stat(os.path.join(c.report_outbox_dir, kept)).st_mode & 0o777 == 0o600
    assert api.reports == []

    # Next night the API is back: tonight's report first, then last night's.
    second = run_info(walked=True)
    report.deliver(c, second, RunSummary(), sleep=no_sleep)
    assert [r["run"]["run_id"] for r in api.reports] == [second.run_id, first.run_id]
    assert api.reports[1]["run"]["status"] == "failed"
    assert os.listdir(c.report_outbox_dir) == []


def test_an_older_api_without_the_service_keeps_the_report(api, rcfg):
    """404 (unimplemented) is a workspace API not upgraded yet, not a refusal."""
    c = rcfg()
    api.statuses = [404, 404, 404]
    report.deliver(c, run_info(), RunSummary(), sleep=no_sleep)
    assert len(os.listdir(c.report_outbox_dir)) == 1


def test_a_refused_report_is_dropped_and_does_not_block_the_rest(api, rcfg):
    c = rcfg()
    api.statuses = [503, 503, 503]
    old = run_info()
    report.deliver(c, old, RunSummary(), sleep=no_sleep)

    api.statuses = [400]  # tonight's is refused for good
    report.deliver(c, run_info(), RunSummary(), sleep=no_sleep)
    assert [r["run"]["run_id"] for r in api.reports] == [old.run_id]
    assert os.listdir(c.report_outbox_dir) == []


def test_no_url_sends_nothing_and_keeps_nothing(api, rcfg, tmp_path):
    c = rcfg(report_url="")
    report.deliver(c, run_info(), RunSummary(), sleep=no_sleep)
    assert api.reports == [] and not (tmp_path / "outbox").exists()


def test_an_unreachable_api_never_raises(rcfg):
    c = rcfg(report_url="http://127.0.0.1:9", oidc_token_url="http://127.0.0.1:9/t")
    report.deliver(c, run_info(), RunSummary(), sleep=no_sleep)
    assert len(os.listdir(c.report_outbox_dir)) == 1


def test_the_outbox_is_bounded_and_skips_unreadable_files(tmp_path):
    box = report.Outbox(str(tmp_path))
    ids = [str(uuid.uuid4()) for _ in range(report.MAX_ENTRIES + 5)]
    for i, run_id in enumerate(ids):
        box.put({"run": {"run_id": run_id, "n": i}})
    (tmp_path / "garbage.json").write_text("{not json")
    (tmp_path / f"{uuid.uuid4()}.json.tmp").write_text("half")

    fresh = report.Outbox(str(tmp_path))
    kept = [r["run"]["run_id"] for r in fresh.entries()]
    assert kept == ids[5:]
    assert sorted(os.listdir(tmp_path)) == sorted(f"{i}.json" for i in ids[5:])


def test_main_reports_a_run_that_died_on_the_catalog(cfg, monkeypatch, api, tmp_path):
    def unreachable(*a, **k):
        raise ConnectionError("catalog https://svc:hunter2@lakekeeper.example down")

    c = cfg(
        report_url=api.url,
        oidc_token_url=api.url + "/token",
        report_outbox_dir=str(tmp_path / "o"),
    )
    monkeypatch.setattr(maintenance, "load_config", lambda: c)
    monkeypatch.setattr(maintenance, "load_catalog", unreachable)

    with pytest.raises(ConnectionError):
        maintenance.main()

    [sent] = api.reports
    assert sent["run"]["status"] == "failed"
    assert sent["run"]["error_message"].startswith("ConnectionError: catalog")
    assert "hunter2" not in sent["run"]["error_message"]


def test_main_reports_a_clean_run(table, cfg, warehouse, monkeypatch, api, tmp_path):
    c = cfg(
        report_url=api.url,
        oidc_token_url=api.url + "/token",
        report_outbox_dir=str(tmp_path / "o"),
    )
    monkeypatch.setattr(maintenance, "load_config", lambda: c)
    monkeypatch.setattr(maintenance, "load_catalog", lambda *a, **k: warehouse)
    monkeypatch.setattr(maintenance, "direct_s3_io", lambda _: table.io)

    assert maintenance.main() == 0
    [sent] = api.reports
    assert sent["run"]["status"] == "success"
    assert sent["run"]["completed_at"] >= sent["run"]["started_at"]
    assert [t["name"] for t in sent["tables"]] == ["ns.small_files"]


def test_tonights_report_is_never_evicted_and_old_ones_age_out(tmp_path, monkeypatch):
    box = report.Outbox(str(tmp_path))
    old = str(uuid.uuid4())
    monkeypatch.setattr(report.time, "time", lambda: 1_000.0)
    box.put({"run": {"run_id": old}})
    # A clock that stepped back: tonight's report looks older than all of them.
    tonight = str(uuid.uuid4())
    monkeypatch.setattr(report.time, "time", lambda: 500.0)
    box.put({"run": {"run_id": tonight}})
    for _ in range(report.MAX_ENTRIES):
        monkeypatch.setattr(report.time, "time", lambda: 2_000.0)
        box.put({"run": {"run_id": str(uuid.uuid4())}})
    kept = [
        r["run"]["run_id"] for r in report.Outbox(str(tmp_path)).entries(keep=tonight)
    ]
    assert tonight in kept and old not in kept and len(kept) == report.MAX_ENTRIES

    monkeypatch.setattr(
        report.time, "time", lambda: 2_000.0 + report.MAX_AGE_SECONDS + 1
    )
    assert report.Outbox(str(tmp_path)).entries(keep=tonight) == [
        {"run": {"run_id": tonight}}
    ]


def test_delivery_never_raises_when_building_fails(rcfg, monkeypatch):
    def broken(*a, **k):
        raise RuntimeError("bug")

    monkeypatch.setattr(report, "build", broken)
    report.deliver(rcfg(), run_info(), RunSummary(), sleep=no_sleep)
