"""The run report: what one run did, sent to the box's own workspace API.

At the end of every run — success, partial or failed — `deliver` sends one
summary to `machine.v1.MaintenanceReportService/ReportMaintenanceRun` on the
workspace API's internal port (`WORKSPACE_API_URL`), with a client-credentials
token of the OIDC client the run already uses for the catalog. The machine
status shows it, so what the run did is readable without its logs. It is
box-local: the URL is the box's own service, and nothing here talks to
anything else.

A report the API does not take is kept, the way the dlt-worker keeps its run
reports (dlt-worker's `report_outbox`): each report is written to the outbox
(`REPORT_OUTBOX_DIR`, one JSON file per run on a volume that outlives the pod)
*before* it is sent, and removed once the API took it or refused it for good.
Every run sends what is waiting, oldest first, so a workspace API that was
down at 01:17 gets last night's report with tonight's. The API stores a report
by its run id, so sending one twice is harmless.

Bounded everywhere, because this is the tail of a nightly job and must never
become its problem:
  - `deliver` never raises; a report that cannot be built, kept or sent is
    logged and the run's exit code is what it would have been;
  - the current report gets `SEND_ATTEMPTS` tries, a waiting one a single
    try, the first transient failure ends the turn (the rest would fail the
    same way), and no attempt starts after `DELIVER_BUDGET_SECONDS`;
  - the outbox holds at most `MAX_ENTRIES` reports, none older than
    `MAX_AGE_SECONDS`, oldest dropped first.

What a report carries: ids, times, counts, outcome labels, table names and
error messages. Error text is scrubbed of the run's own credentials and
anything credential-shaped, put on one line and cut (`scrub`), here, before it
is kept or sent; the API cuts and redacts once more.
"""

from __future__ import annotations

import json
import logging
import math
import os
import re
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any
from urllib.parse import quote

import requests

from . import __version__

if TYPE_CHECKING:
    from .config import Config
    from .maintenance import RunSummary

log = logging.getLogger("maintenance.report")

PROCEDURE = "/machine.v1.MaintenanceReportService/ReportMaintenanceRun"

SUCCESS = "success"
PARTIAL = "partial"
FAILED = "failed"

# The API lists at most this many tables per report; the rest are counted.
MAX_TABLES = 1000
ERROR_MAX_LEN = 500
# A month of nightly runs: the API keeps the newest 100, so older ones would
# be pruned there anyway, and a report that old describes a stale backlog.
MAX_ENTRIES = 30
MAX_AGE_SECONDS = 30 * 24 * 3600
# The current report: three tries, 10s then 30s apart. A workspace API that
# is restarting is back within that; one that is down for longer gets the
# report with the next run.
SEND_ATTEMPTS = 3
RETRY_DELAYS_SECONDS = (10.0, 30.0)
# (connect, read) per request. A request that hangs costs at most this.
HTTP_TIMEOUT_SECONDS = (5.0, 15.0)
# No new attempt starts after this long into delivery, so a workspace API that
# accepts connections and never answers cannot hold the CronJob for long.
DELIVER_BUDGET_SECONDS = 180.0

_SAFE_ID = re.compile(r"^[0-9a-f-]{36}$")
_TMP_SUFFIX = ".tmp"

# Credential-shaped text an exception may carry: URL userinfo, a bearer
# token, and the signature parts of a presigned S3 URL.
_URL_USERINFO = re.compile(r"([A-Za-z][A-Za-z0-9+.-]*://)[^/@\s]+@")
_BEARER = re.compile(r"(?i)\b(bearer)\s+[A-Za-z0-9._~+/=-]+")
_PRESIGNED = re.compile(
    r"(?i)\b(X-Amz-(?:Signature|Credential|Security-Token)|Signature|AWSAccessKeyId)=[^&\s\"']+"
)
_CONTROL = re.compile(r"[\x00-\x1f\x7f]")
# A secret shorter than this is not replaced: it would mangle ordinary words.
_MIN_SECRET_LEN = 4


def utcnow() -> datetime:
    return datetime.now(UTC)


@dataclass
class RunInfo:
    """What `main` knows about the run besides its summary."""

    run_id: str
    started_at: datetime
    # True once the walk over every table finished (with or without errors).
    walked: bool = False
    # Why the run stopped early, unscrubbed.
    error: str = ""


def status_of(run: RunInfo, summary: RunSummary) -> str:
    """success: every table maintained cleanly. partial: the walk finished
    with failed operations. failed: the walk did not finish."""
    if not run.walked or run.error:
        return FAILED
    return PARTIAL if summary.errors else SUCCESS


def scrub(text: str, cfg: Config) -> str:
    """The run's credentials and anything credential-shaped out, one line,
    at most ERROR_MAX_LEN characters."""
    secrets = sorted(
        {
            s
            for s in (
                cfg.oidc_client_secret,
                cfg.aws_secret_access_key,
                cfg.aws_access_key_id,
            )
            if s and len(s) >= _MIN_SECRET_LEN
        },
        key=len,
        reverse=True,
    )
    for secret in secrets:
        for variant in (secret, quote(secret, safe="")):
            text = text.replace(variant, "***")
    text = _URL_USERINFO.sub(r"\1***@", text)
    text = _BEARER.sub(r"\1 ***", text)
    text = _PRESIGNED.sub(r"\1=***", text)
    # Control characters out (a NUL is refused by the API's JSONB column,
    # which would make the report fail every night until it ages out).
    text = _CONTROL.sub(" ", text)
    text = " ".join(text.split())
    if len(text) > ERROR_MAX_LEN:
        text = text[: ERROR_MAX_LEN - 1] + "…"
    return text


def build(cfg: Config, run: RunInfo, summary: RunSummary) -> dict[str, Any]:
    """The ReportMaintenanceRunRequest, as Connect's JSON."""
    completed = utcnow()
    tables = summary.table_results[:MAX_TABLES]
    return {
        "run": {
            "run_id": run.run_id,
            "status": status_of(run, summary),
            "started_at": run.started_at.isoformat(),
            "completed_at": completed.isoformat(),
            "version": __version__,
            "orphan_sweep_mode": cfg.orphan_sweep_mode,
            "tables_scanned": summary.tables,
            "operations_failed": summary.errors,
            "tables_unsupported": summary.unsupported,
            "files_compacted_in": summary.files_compacted_in,
            "files_compacted_out": summary.files_compacted_out,
            "snapshots_expired": summary.snapshots_expired,
            "orphan_files_found": summary.orphan_files,
            "orphan_bytes_found": summary.orphan_bytes,
            "orphan_files_deleted": summary.orphan_deleted,
            "orphan_files_unexamined": summary.orphan_unexamined,
            "orphan_sweep_refused": summary.orphan_refused,
            "error_message": scrub(run.error, cfg),
            "tables_omitted": max(0, len(summary.table_results) - MAX_TABLES),
        },
        "tables": [
            {
                "name": t.name,
                "compaction": t.compaction,
                "expiry": t.expiry,
                "orphan_sweep": t.orphan_sweep,
                "files_in": t.files_in,
                "files_out": t.files_out,
                "bytes_in": t.bytes_in,
                "bytes_out": t.bytes_out,
                "snapshots_expired": t.snapshots_expired,
                "orphan_files": t.orphan_files,
                "orphan_bytes": t.orphan_bytes,
                "orphan_files_deleted": t.orphan_files_deleted,
                "error_message": scrub(t.error, cfg),
            }
            for t in tables
        ],
    }


class Outbox:
    """Reports not delivered yet, one JSON file per run id, oldest first.

    `directory` "" keeps them in memory only (no volume configured, or one
    that cannot be written): the run still tries to send its own report, and
    a report it could not send is lost with the pod, as before reports
    existed.
    """

    def __init__(self, directory: str) -> None:
        self._dir = directory
        self._memory: dict[str, tuple[float, dict[str, Any]]] = {}

    def put(self, report: dict[str, Any]) -> None:
        run_id = report["run"]["run_id"]
        saved_at = time.time()
        self._memory[run_id] = (saved_at, report)
        if not self._dir:
            return
        if not _SAFE_ID.match(run_id):
            log.warning(
                "run id %r is not file-safe; its report is kept in memory", run_id
            )
            return
        path = os.path.join(self._dir, run_id + ".json")
        tmp = path + _TMP_SUFFIX
        payload = json.dumps(
            {"format": 1, "saved_at": saved_at, "report": report}, sort_keys=True
        ).encode()
        try:
            os.makedirs(self._dir, mode=0o700, exist_ok=True)
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                os.write(fd, payload)
                os.fsync(fd)
            finally:
                os.close(fd)
            os.replace(tmp, path)
        except OSError:
            log.exception(
                "could not keep the run report in %s; it is kept in memory only",
                self._dir,
            )

    def remove(self, run_id: str) -> None:
        self._memory.pop(run_id, None)
        if not self._dir or not _SAFE_ID.match(run_id):
            return
        try:
            os.unlink(os.path.join(self._dir, run_id + ".json"))
        except FileNotFoundError:
            pass
        except OSError:
            log.warning("could not remove the delivered report of run %s", run_id)

    def entries(self, keep: str = "") -> list[dict[str, Any]]:
        """Every kept report, oldest first, after dropping what is past the
        bounds. Unreadable files are removed: one bad file must not block the
        rest forever."""
        found = dict(self._memory)
        if self._dir:
            found.update(self._load())
        kept = sorted(found.items(), key=lambda kv: kv[1][0])
        now = time.time()
        for run_id, (saved_at, _) in list(kept):
            if run_id != keep and now - saved_at > MAX_AGE_SECONDS:
                log.error("dropping the undelivered report of run %s: too old", run_id)
                self.remove(run_id)
                kept.remove((run_id, found[run_id]))
        while len(kept) > MAX_ENTRIES:
            # The oldest other than `keep` (tonight's, whatever the clock says).
            i = next(i for i, (rid, _) in enumerate(kept) if rid != keep)
            run_id, _ = kept.pop(i)
            log.error("dropping the undelivered report of run %s: outbox full", run_id)
            self.remove(run_id)
        return [report for _, (_, report) in kept]

    def _load(self) -> dict[str, tuple[float, dict[str, Any]]]:
        try:
            names = sorted(os.listdir(self._dir))
        except FileNotFoundError:
            return {}
        except OSError:
            log.exception("could not read the report outbox %s", self._dir)
            return {}
        out: dict[str, tuple[float, dict[str, Any]]] = {}
        for name in names:
            path = os.path.join(self._dir, name)
            if name.endswith(_TMP_SUFFIX):
                # A write a previous run did not finish; its rename never
                # happened, so there is nothing to recover.
                _unlink_quietly(path)
                continue
            if not name.endswith(".json"):
                continue
            try:
                with open(path, "rb") as fh:
                    data = json.loads(fh.read())
                if data.get("format") != 1:
                    raise ValueError(f"unknown format {data.get('format')!r}")
                report = data["report"]
                run_id = report["run"]["run_id"]
                if name != f"{run_id}.json":
                    raise ValueError("file name does not match its run id")
                saved_at = float(data["saved_at"])
                if not math.isfinite(saved_at):
                    raise ValueError("saved_at is not a time")
                out[run_id] = (saved_at, report)
            except Exception:
                log.exception("unreadable report %s in the outbox; removing it", name)
                _unlink_quietly(path)
        return out


def _unlink_quietly(path: str) -> None:
    try:
        os.unlink(path)
    except OSError:
        pass


# What a send ended as.
DELIVERED = "delivered"
REJECTED = "rejected"
TRANSIENT = "transient"


class Sender:
    """POSTs reports to the workspace API with a client-credentials token."""

    def __init__(self, cfg: Config, session: requests.Session | None = None) -> None:
        self._cfg = cfg
        self._session = session or requests.Session()
        self._token = ""

    def _get_token(self) -> str:
        if self._token:
            return self._token
        resp = self._session.post(
            self._cfg.oidc_token_url,
            data={
                "grant_type": "client_credentials",
                "client_id": self._cfg.oidc_client_id,
                "client_secret": self._cfg.oidc_client_secret,
            },
            timeout=HTTP_TIMEOUT_SECONDS,
        )
        resp.raise_for_status()
        self._token = resp.json()["access_token"]
        return self._token

    def send(self, report: dict[str, Any]) -> str:
        """One attempt (two with a fresh token after a 401)."""
        url = self._cfg.report_url + PROCEDURE
        try:
            for _ in range(2):
                resp = self._session.post(
                    url,
                    json=report,
                    headers={
                        "Authorization": f"Bearer {self._get_token()}",
                        "Connect-Protocol-Version": "1",
                    },
                    timeout=HTTP_TIMEOUT_SECONDS,
                )
                if resp.status_code != 401:
                    break
                self._token = ""
        except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
            # requests keeps neither headers nor the form body in its
            # messages; scrubbed all the same, it is about to be logged.
            log.warning("run report not sent: %s", scrub(str(exc), self._cfg))
            return TRANSIENT
        if resp.status_code == 200:
            return DELIVERED
        # 400 is Connect's invalid_argument (and failed_precondition,
        # out_of_range, which this handler does not answer): this report will never be taken,
        # so keeping it would only block nothing and fill the outbox. Every
        # other answer — unimplemented (404) from a workspace API older than
        # the reports, a 5xx, a refused token — may change, so it is kept.
        detail = scrub(resp.text[:300], self._cfg)
        if resp.status_code in (400, 413):
            log.error("run report refused (%d): %s", resp.status_code, detail)
            return REJECTED
        log.warning("run report not taken (%d): %s", resp.status_code, detail)
        return TRANSIENT


def deliver(
    cfg: Config,
    run: RunInfo,
    summary: RunSummary,
    sender: Sender | None = None,
    sleep=time.sleep,
) -> None:
    """Keep this run's report, send it, then send what earlier runs kept.

    This run's report goes first and gets SEND_ATTEMPTS tries: it is the one
    the machine status is waiting for, and the API orders runs by their start
    time, not by arrival. The kept ones follow, oldest first, one try each.
    The first transient failure ends the turn. Never raises.
    """
    if not cfg.report_url:
        return
    try:
        outbox = Outbox(cfg.report_outbox_dir)
        current = build(cfg, run, summary)
        outbox.put(current)
        sender = sender or Sender(cfg)
        deadline = time.monotonic() + DELIVER_BUDGET_SECONDS
        waiting = outbox.entries(keep=run.run_id)
        queue = [r for r in waiting if r["run"]["run_id"] == run.run_id]
        queue += [r for r in waiting if r["run"]["run_id"] != run.run_id]
        for report in queue:
            run_id = report["run"]["run_id"]
            attempts = SEND_ATTEMPTS if run_id == run.run_id else 1
            result = TRANSIENT
            for attempt in range(attempts):
                if time.monotonic() >= deadline:
                    break
                if attempt:
                    sleep(
                        RETRY_DELAYS_SECONDS[
                            min(attempt, len(RETRY_DELAYS_SECONDS)) - 1
                        ]
                    )
                result = sender.send(report)
                if result != TRANSIENT:
                    break
            if result == TRANSIENT:
                log.warning(
                    "run report of %s not delivered; %d report(s) kept for the next run",
                    run_id,
                    len(queue) - queue.index(report),
                )
                return
            outbox.remove(run_id)
            if result == DELIVERED:
                log.info(
                    "run report of %s delivered (%s)", run_id, report["run"]["status"]
                )
    except Exception:
        log.exception("could not deliver the run report")
