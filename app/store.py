"""SQLite-backed store implementing the Job/ConfigMap deletion drill.

State machine
-------------
Job     : active --(delete requested)--> deleting --(no live config references
          it)--> deleted (tombstone retained for UID bookkeeping)
ConfigMap: active --(last owner entering deletion, or explicit delete)-->
          deleting --(no finalizers remain)--> deleted (tombstone)

Ownership is a row in ``owner_refs`` keyed by (config_uid, job_uid).  All
decisions use UIDs, never bare names, so a same-name recreation can never
inherit a previous object's garbage collection.

CronJob shift change
--------------------
A row in ``cron_schedules`` models a periodic batch schedule with
``concurrencyPolicy: Forbid`` semantics: the next round starts only after
the previous round's Job has fully exited.  A shift request registers the
latest schedule time (older ones are dropped, never backfilled), starts a
UID-targeted foreground deletion of the previous Job, and the reconciler
creates the next Job once that deletion completes.  If the pending Job
name is held by an unrelated Job the pending record is kept and reported
as a name conflict until the occupant goes away.

Reconciliation is idempotent and is executed inside every mutating request
as well as on startup, which is what makes cleanup resumable after a crash.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    uid                  TEXT PRIMARY KEY,
    name                 TEXT NOT NULL,
    labels               TEXT NOT NULL DEFAULT '{}',
    created_at           TEXT NOT NULL,
    deletion_started_at  TEXT,
    deleted_at           TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS jobs_live_name
    ON jobs(name) WHERE deleted_at IS NULL;

CREATE TABLE IF NOT EXISTS configmaps (
    uid                  TEXT PRIMARY KEY,
    name                 TEXT NOT NULL,
    data                 TEXT NOT NULL DEFAULT '{}',
    created_at           TEXT NOT NULL,
    deletion_started_at  TEXT,
    deleted_at           TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS configmaps_live_name
    ON configmaps(name) WHERE deleted_at IS NULL;

CREATE TABLE IF NOT EXISTS finalizers (
    config_uid  TEXT NOT NULL REFERENCES configmaps(uid),
    name        TEXT NOT NULL,
    added_at    TEXT NOT NULL,
    PRIMARY KEY (config_uid, name)
);

CREATE TABLE IF NOT EXISTS owner_refs (
    config_uid  TEXT NOT NULL REFERENCES configmaps(uid),
    job_uid     TEXT NOT NULL REFERENCES jobs(uid),
    job_name    TEXT NOT NULL,
    added_at    TEXT NOT NULL,
    PRIMARY KEY (config_uid, job_uid)
);
CREATE INDEX IF NOT EXISTS owner_refs_job ON owner_refs(job_uid);
CREATE INDEX IF NOT EXISTS owner_refs_config ON owner_refs(config_uid);

CREATE TABLE IF NOT EXISTS cron_schedules (
    uid                  TEXT PRIMARY KEY,
    name                 TEXT NOT NULL UNIQUE,
    created_at           TEXT NOT NULL,
    -- UID of the Job of the latest started round; tombstones are kept, so
    -- this pointer always resolves and can never be confused with a
    -- same-name recreation.
    current_job_uid      TEXT,
    -- Unix seconds of the latest round whose Job was created.  At most one
    -- Job is ever built per (schedule, schedule time).
    last_started_at      INTEGER,
    -- The single pending start: only the latest schedule time is kept,
    -- late times are dropped without backfill.  The job name is the one
    -- registered the first time this schedule time was reported.
    pending_scheduled_at INTEGER,
    pending_job_name     TEXT,
    pending_registered_at TEXT
);

CREATE TABLE IF NOT EXISTS events (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    ts            TEXT NOT NULL,
    kind          TEXT NOT NULL,
    subject_type  TEXT NOT NULL,
    subject_uid   TEXT NOT NULL,
    subject_name  TEXT NOT NULL,
    message       TEXT NOT NULL,
    detail        TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS events_subject ON events(subject_uid);
"""


class StoreError(Exception):
    status_code = 500
    code = "INTERNAL"

    def __init__(self, message: str, *, code: str | None = None):
        super().__init__(message)
        self.message = message
        if code:
            self.code = code


class NotFound(StoreError):
    status_code = 404


class Conflict(StoreError):
    status_code = 409


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def _job_state(row: sqlite3.Row) -> str:
    if row["deleted_at"]:
        return "deleted"
    if row["deletion_started_at"]:
        return "deleting"
    return "active"


def _config_state(row: sqlite3.Row) -> str:
    if row["deleted_at"]:
        return "deleted"
    if row["deletion_started_at"]:
        return "deleting"
    return "active"


class Store:
    """Thread-safe store; every public method is one IMMEDIATE transaction."""

    def __init__(self, db_path: str, namespace: str = "drill"):
        self.db_path = db_path
        self.namespace = namespace
        self._lock = threading.RLock()
        parent = os.path.dirname(os.path.abspath(db_path))
        os.makedirs(parent, exist_ok=True)
        with self._lock:
            conn = self._connect()
            try:
                conn.execute("PRAGMA journal_mode=WAL")
                conn.executescript(SCHEMA)
            finally:
                conn.close()

    # ------------------------------------------------------------------ util
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=30000")
        return conn

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        finally:
            conn.close()

    @staticmethod
    def _event(
        conn: sqlite3.Connection,
        ts: str,
        kind: str,
        subject_type: str,
        uid: str,
        name: str,
        message: str,
        detail: dict[str, Any] | None = None,
    ) -> None:
        conn.execute(
            "INSERT INTO events(ts, kind, subject_type, subject_uid, subject_name,"
            " message, detail) VALUES (?,?,?,?,?,?,?)",
            (ts, kind, subject_type, uid, name, message, json.dumps(detail or {})),
        )

    @staticmethod
    def _live_job_by_name(conn: sqlite3.Connection, name: str) -> sqlite3.Row | None:
        return conn.execute(
            "SELECT * FROM jobs WHERE name=? AND deleted_at IS NULL", (name,)
        ).fetchone()

    @staticmethod
    def _job_by_uid(conn: sqlite3.Connection, uid: str) -> sqlite3.Row | None:
        return conn.execute("SELECT * FROM jobs WHERE uid=?", (uid,)).fetchone()

    @staticmethod
    def _config_by_uid(
        conn: sqlite3.Connection, uid: str
    ) -> sqlite3.Row | None:
        return conn.execute(
            "SELECT * FROM configmaps WHERE uid=?", (uid,)
        ).fetchone()

    @staticmethod
    def _live_config_by_name(conn: sqlite3.Connection, name: str) -> sqlite3.Row | None:
        return conn.execute(
            "SELECT * FROM configmaps WHERE name=? AND deleted_at IS NULL", (name,)
        ).fetchone()

    @staticmethod
    def _finalizers(conn: sqlite3.Connection, config_uid: str) -> list[str]:
        return [
            r["name"]
            for r in conn.execute(
                "SELECT name FROM finalizers WHERE config_uid=? ORDER BY name",
                (config_uid,),
            )
        ]

    # ------------------------------------------------------------------ views
    def _job_view(self, conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
        state = _job_state(row)
        references = []
        for ref in conn.execute(
            """
            SELECT c.uid, c.name, c.deletion_started_at, c.deleted_at
            FROM owner_refs o
            JOIN configmaps c ON c.uid = o.config_uid
            WHERE o.job_uid = ? AND c.deleted_at IS NULL
            ORDER BY c.name
            """,
            (row["uid"],),
        ):
            references.append(
                {
                    "configmap_name": ref["name"],
                    "configmap_uid": ref["uid"],
                    "state": _config_state(ref),
                    "pending_finalizers": self._finalizers(conn, ref["uid"]),
                }
            )
        return {
            "namespace": self.namespace,
            "uid": row["uid"],
            "name": row["name"],
            "labels": json.loads(row["labels"]),
            "state": state,
            "created_at": row["created_at"],
            "deletion_started_at": row["deletion_started_at"],
            # While a Job is deleting, every remaining live reference waits on
            # that ConfigMap and is therefore a deletion blocker.
            "blockers": references if state == "deleting" else [],
            "references": references,
        }

    def _config_view(
        self, conn: sqlite3.Connection, row: sqlite3.Row
    ) -> dict[str, Any]:
        owners = []
        for ref in conn.execute(
            """
            SELECT o.job_uid, o.job_name, j.deleted_at, j.deletion_started_at
            FROM owner_refs o
            JOIN jobs j ON j.uid = o.job_uid
            WHERE o.config_uid = ?
            ORDER BY o.job_name, o.job_uid
            """,
            (row["uid"],),
        ):
            owners.append(
                {
                    "job_name": ref["job_name"],
                    "job_uid": ref["job_uid"],
                    "job_state": _job_state(ref),
                }
            )
        finalizers = self._finalizers(conn, row["uid"])
        state = _config_state(row)
        return {
            "namespace": self.namespace,
            "uid": row["uid"],
            "name": row["name"],
            "data": json.loads(row["data"]),
            "state": state,
            "finalizers": finalizers,
            "pending_finalizers": finalizers if state == "deleting" else [],
            "owners": owners,
            "created_at": row["created_at"],
            "deletion_started_at": row["deletion_started_at"],
        }

    # ------------------------------------------------------------ reconciler
    def _reconcile(self, conn: sqlite3.Connection, ts: str) -> dict[str, int]:
        """Drive every in-progress deletion toward a fixpoint.

        Order within each pass:
          1. deleting ConfigMaps that no longer hold finalizers are tombstoned;
          2. for every deleting Job, each live ConfigMap still referencing it
             either drops that single reference (another active owner survives)
             or enters deletion (no active owner survives);
          3. deleting Jobs that are no longer referenced are tombstoned;
          4. cron schedules with a pending start: the previous round's Job
             is put into foreground deletion (by UID) if it is still live,
             and once it is gone the pending Job is created — unless its
             name is held by an unrelated Job, which keeps the pending
             record waiting.
        Repeats until a pass makes no change.
        """
        counts = {
            "configmaps_deleted": 0,
            "configmaps_deletion_started": 0,
            "owner_refs_released": 0,
            "jobs_deleted": 0,
            "cronjobs_started": 0,
            "passes": 0,
        }

        for _ in range(100):
            changed = False
            counts["passes"] += 1

            # 0. Defensive: references to tombstoned Jobs can never be valid.
            stale = conn.execute(
                "DELETE FROM owner_refs WHERE job_uid IN"
                " (SELECT uid FROM jobs WHERE deleted_at IS NOT NULL)"
            ).rowcount
            if stale:
                counts["owner_refs_released"] += stale
                changed = True

            # 1. Deleting ConfigMaps with no finalizers are gone.
            for cfg in conn.execute(
                """
                SELECT uid, name FROM configmaps
                WHERE deleted_at IS NULL AND deletion_started_at IS NOT NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM finalizers f WHERE f.config_uid = configmaps.uid
                  )
                ORDER BY name
                """
            ).fetchall():
                conn.execute(
                    "UPDATE configmaps SET deleted_at=? WHERE uid=?",
                    (ts, cfg["uid"]),
                )
                conn.execute(
                    "DELETE FROM owner_refs WHERE config_uid=?", (cfg["uid"],)
                )
                self._event(
                    conn,
                    ts,
                    "configmap_deleted",
                    "ConfigMap",
                    cfg["uid"],
                    cfg["name"],
                    "ConfigMap fully deleted; owner references released",
                )
                counts["configmaps_deleted"] += 1
                changed = True

            # 2. Walk deleting Jobs' references.
            deleting_jobs = conn.execute(
                "SELECT uid, name FROM jobs"
                " WHERE deleted_at IS NULL AND deletion_started_at IS NOT NULL"
                " ORDER BY name"
            ).fetchall()
            for job in deleting_jobs:
                refs = conn.execute(
                    "SELECT config_uid FROM owner_refs WHERE job_uid=?"
                    " ORDER BY config_uid",
                    (job["uid"],),
                ).fetchall()
                for ref in refs:
                    cfg = conn.execute(
                        "SELECT * FROM configmaps WHERE uid=?", (ref["config_uid"],)
                    ).fetchone()
                    if cfg is None or cfg["deleted_at"] is not None:
                        conn.execute(
                            "DELETE FROM owner_refs WHERE config_uid=? AND job_uid=?",
                            (ref["config_uid"], job["uid"]),
                        )
                        changed = True
                        continue

                    other_active_owner = conn.execute(
                        """
                        SELECT 1 FROM owner_refs o
                        JOIN jobs j ON j.uid = o.job_uid
                        WHERE o.config_uid = ? AND o.job_uid <> ?
                          AND j.deleted_at IS NULL
                          AND j.deletion_started_at IS NULL
                        LIMIT 1
                        """,
                        (cfg["uid"], job["uid"]),
                    ).fetchone()

                    if other_active_owner:
                        conn.execute(
                            "DELETE FROM owner_refs WHERE config_uid=? AND job_uid=?",
                            (cfg["uid"], job["uid"]),
                        )
                        self._event(
                            conn,
                            ts,
                            "owner_ref_released",
                            "ConfigMap",
                            cfg["uid"],
                            cfg["name"],
                            f"Released reference from deleting Job {job['name']}",
                            {"job_uid": job["uid"], "job_name": job["name"]},
                        )
                        counts["owner_refs_released"] += 1
                        changed = True
                    elif cfg["deletion_started_at"] is None:
                        conn.execute(
                            "UPDATE configmaps SET deletion_started_at=?"
                            " WHERE uid=?",
                            (ts, cfg["uid"]),
                        )
                        self._event(
                            conn,
                            ts,
                            "configmap_deletion_started",
                            "ConfigMap",
                            cfg["uid"],
                            cfg["name"],
                            "No active owner remains; ConfigMap entered deletion",
                            {"trigger_job_uid": job["uid"], "trigger_job_name": job["name"]},
                        )
                        counts["configmaps_deletion_started"] += 1
                        changed = True
                    # else: already deleting with finalizers; reference must
                    # stay and keeps the Job blocked until confirmation.

            # 3. Deleting Jobs with no references are gone.
            for job in conn.execute(
                """
                SELECT uid, name FROM jobs
                WHERE deleted_at IS NULL AND deletion_started_at IS NOT NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM owner_refs o WHERE o.job_uid = jobs.uid
                  )
                ORDER BY name
                """
            ).fetchall():
                conn.execute(
                    "UPDATE jobs SET deleted_at=? WHERE uid=?", (ts, job["uid"])
                )
                self._event(
                    conn,
                    ts,
                    "job_deleted",
                    "Job",
                    job["uid"],
                    job["name"],
                    "Job fully deleted (foreground deletion complete)",
                )
                counts["jobs_deleted"] += 1
                changed = True

            # 4. Cron schedules: retire the previous round, then start the
            #    pending one.  All Job lookups here are by UID, so a
            #    same-name recreation is never touched by accident.
            for sched in conn.execute(
                "SELECT * FROM cron_schedules"
                " WHERE pending_scheduled_at IS NOT NULL ORDER BY name"
            ).fetchall():
                current = (
                    self._job_by_uid(conn, sched["current_job_uid"])
                    if sched["current_job_uid"]
                    else None
                )
                if current is not None and current["deleted_at"] is None:
                    # The previous round is still around: make sure it is
                    # exiting, then keep waiting for it.
                    if current["deletion_started_at"] is None:
                        conn.execute(
                            "UPDATE jobs SET deletion_started_at=? WHERE uid=?",
                            (ts, current["uid"]),
                        )
                        self._event(
                            conn,
                            ts,
                            "job_deletion_requested",
                            "Job",
                            current["uid"],
                            current["name"],
                            "Foreground deletion started by CronJob shift",
                            {
                                "schedule": sched["name"],
                                "scheduled_at": sched["pending_scheduled_at"],
                            },
                        )
                        changed = True
                    continue
                # The previous round is gone (or never existed): try to
                # start the pending one.
                occupant = self._live_job_by_name(conn, sched["pending_job_name"])
                if occupant is not None:
                    # An unrelated same-name Job holds the name.  Keep the
                    # pending record; the conflict is reported by the view
                    # and retried by the next reconcile.
                    continue
                job_uid = str(uuid.uuid4())
                scheduled_at = sched["pending_scheduled_at"]
                job_name = sched["pending_job_name"]
                labels = {
                    "schedule": sched["name"],
                    "scheduled-at": str(scheduled_at),
                }
                conn.execute(
                    "INSERT INTO jobs(uid, name, labels, created_at)"
                    " VALUES (?,?,?,?)",
                    (job_uid, job_name, json.dumps(labels), ts),
                )
                self._event(
                    conn,
                    ts,
                    "job_created",
                    "Job",
                    job_uid,
                    job_name,
                    "Job created by CronJob shift",
                    {"schedule": sched["name"], "scheduled_at": scheduled_at},
                )
                conn.execute(
                    "UPDATE cron_schedules SET current_job_uid=?,"
                    " last_started_at=?, pending_scheduled_at=NULL,"
                    " pending_job_name=NULL, pending_registered_at=NULL"
                    " WHERE uid=?",
                    (job_uid, scheduled_at, sched["uid"]),
                )
                self._event(
                    conn,
                    ts,
                    "cronjob_job_started",
                    "CronJob",
                    sched["uid"],
                    sched["name"],
                    f"Started Job {job_name!r} for schedule time {scheduled_at}",
                    {
                        "job_name": job_name,
                        "job_uid": job_uid,
                        "scheduled_at": scheduled_at,
                    },
                )
                counts["cronjobs_started"] += 1
                changed = True

            if not changed:
                break
        else:  # pragma: no cover - defensive; state machine must converge
            raise RuntimeError("reconcile did not converge within 100 passes")

        return counts

    # ---------------------------------------------------------------- Jobs
    def create_job(self, name: str, labels: dict[str, str]) -> dict[str, Any]:
        with self._lock, self._tx() as conn:
            ts = _now()
            if self._live_job_by_name(conn, name):
                raise Conflict(
                    f"a live Job named {name!r} already exists",
                    code="DUPLICATE_NAME",
                )
            uid = str(uuid.uuid4())
            conn.execute(
                "INSERT INTO jobs(uid, name, labels, created_at)"
                " VALUES (?,?,?,?)",
                (uid, name, json.dumps(labels), ts),
            )
            self._event(
                conn, ts, "job_created", "Job", uid, name, "Job created"
            )
            return self._job_view(
                conn, conn.execute("SELECT * FROM jobs WHERE uid=?", (uid,)).fetchone()
            )

    def list_jobs(self, include_deleted: bool = False) -> list[dict[str, Any]]:
        with self._lock, self._tx() as conn:
            where = "" if include_deleted else " WHERE deleted_at IS NULL"
            rows = conn.execute(f"SELECT * FROM jobs{where} ORDER BY name, uid").fetchall()
            return [self._job_view(conn, row) for row in rows]

    def get_job(
        self, name: str, include_deleted: bool = False
    ) -> dict[str, Any]:
        with self._lock, self._tx() as conn:
            row = self._live_job_by_name(conn, name)
            if row is None and include_deleted:
                row = conn.execute(
                    "SELECT * FROM jobs WHERE name=? ORDER BY created_at DESC LIMIT 1",
                    (name,),
                ).fetchone()
            if row is None:
                raise NotFound(f"no live Job named {name!r}", code="JOB_NOT_FOUND")
            return self._job_view(conn, row)

    def get_job_by_uid(self, uid: str) -> dict[str, Any]:
        with self._lock, self._tx() as conn:
            row = self._job_by_uid(conn, uid)
            if row is None:
                raise NotFound(f"no Job with UID {uid!r}", code="JOB_NOT_FOUND")
            return self._job_view(conn, row)

    def get_configmap_by_uid(self, uid: str) -> dict[str, Any]:
        with self._lock, self._tx() as conn:
            row = self._config_by_uid(conn, uid)
            if row is None:
                raise NotFound(
                    f"no ConfigMap with UID {uid!r}", code="CONFIGMAP_NOT_FOUND"
                )
            return self._config_view(conn, row)

    def delete_job(
        self, name: str, expected_uid: str | None = None
    ) -> tuple[dict[str, Any], dict[str, int]]:
        with self._lock, self._tx() as conn:
            ts = _now()
            job = self._live_job_by_name(conn, name)
            if job is None:
                raise NotFound(f"no live Job named {name!r}", code="JOB_NOT_FOUND")
            if expected_uid is not None and expected_uid != job["uid"]:
                raise Conflict(
                    f"Job {name!r} has UID {job['uid']}, not {expected_uid}; "
                    "a same-name recreation does not inherit old deletion",
                    code="JOB_UID_MISMATCH",
                )
            if job["deletion_started_at"] is None:
                conn.execute(
                    "UPDATE jobs SET deletion_started_at=? WHERE uid=?",
                    (ts, job["uid"]),
                )
                self._event(
                    conn,
                    ts,
                    "job_deletion_requested",
                    "Job",
                    job["uid"],
                    job["name"],
                    "Foreground deletion started; new ownerReferences refused",
                )
            counts = self._reconcile(conn, ts)
            job = conn.execute(
                "SELECT * FROM jobs WHERE uid=?", (job["uid"],)
            ).fetchone()
            return self._job_view(conn, job), counts

    # ----------------------------------------------------------- ConfigMaps
    def create_configmap(
        self, name: str, finalizers: list[str], data: dict[str, str]
    ) -> dict[str, Any]:
        with self._lock, self._tx() as conn:
            ts = _now()
            if self._live_config_by_name(conn, name):
                raise Conflict(
                    f"a live ConfigMap named {name!r} already exists",
                    code="DUPLICATE_NAME",
                )
            uid = str(uuid.uuid4())
            conn.execute(
                "INSERT INTO configmaps(uid, name, data, created_at)"
                " VALUES (?,?,?,?)",
                (uid, name, json.dumps(data), ts),
            )
            for finalizer in finalizers:
                conn.execute(
                    "INSERT INTO finalizers(config_uid, name, added_at)"
                    " VALUES (?,?,?)",
                    (uid, finalizer, ts),
                )
            self._event(
                conn,
                ts,
                "configmap_created",
                "ConfigMap",
                uid,
                name,
                "ConfigMap created",
                {"finalizers": finalizers},
            )
            return self._config_view(
                conn,
                conn.execute(
                    "SELECT * FROM configmaps WHERE uid=?", (uid,)
                ).fetchone(),
            )

    def list_configmaps(self, include_deleted: bool = False) -> list[dict[str, Any]]:
        with self._lock, self._tx() as conn:
            where = "" if include_deleted else " WHERE deleted_at IS NULL"
            rows = conn.execute(
                f"SELECT * FROM configmaps{where} ORDER BY name, uid"
            ).fetchall()
            return [self._config_view(conn, row) for row in rows]

    def get_configmap(
        self, name: str, include_deleted: bool = False
    ) -> dict[str, Any]:
        with self._lock, self._tx() as conn:
            row = self._live_config_by_name(conn, name)
            if row is None and include_deleted:
                row = conn.execute(
                    "SELECT * FROM configmaps WHERE name=?"
                    " ORDER BY created_at DESC LIMIT 1",
                    (name,),
                ).fetchone()
            if row is None:
                raise NotFound(
                    f"no live ConfigMap named {name!r}", code="CONFIGMAP_NOT_FOUND"
                )
            return self._config_view(conn, row)

    def add_owner(
        self,
        config_name: str,
        job_name: str,
        expected_job_uid: str | None = None,
        expected_config_uid: str | None = None,
    ) -> tuple[dict[str, Any], bool]:
        with self._lock, self._tx() as conn:
            ts = _now()
            job = self._live_job_by_name(conn, job_name)
            if job is None:
                raise NotFound(
                    f"no live Job named {job_name!r}", code="JOB_NOT_FOUND"
                )
            if expected_job_uid is not None and expected_job_uid != job["uid"]:
                raise Conflict(
                    f"Job {job_name!r} has UID {job['uid']}, not "
                    f"{expected_job_uid}; refusing to attach to a same-name "
                    "recreation",
                    code="JOB_UID_MISMATCH",
                )
            if job["deletion_started_at"] is not None:
                raise Conflict(
                    f"Job {job_name!r} is being deleted; new ownerReferences "
                    "are not allowed",
                    code="JOB_DELETING",
                )
            cfg = self._live_config_by_name(conn, config_name)
            if cfg is None:
                raise NotFound(
                    f"no live ConfigMap named {config_name!r}",
                    code="CONFIGMAP_NOT_FOUND",
                )
            if expected_config_uid is not None and expected_config_uid != cfg["uid"]:
                raise Conflict(
                    f"ConfigMap {config_name!r} has UID {cfg['uid']}, not "
                    f"{expected_config_uid}; refusing to modify a same-name "
                    "recreation",
                    code="CONFIGMAP_UID_MISMATCH",
                )
            if cfg["deletion_started_at"] is not None:
                raise Conflict(
                    f"ConfigMap {config_name!r} is being deleted; it no "
                    "longer accepts new owners",
                    code="CONFIGMAP_DELETING",
                )
            exists = conn.execute(
                "SELECT 1 FROM owner_refs WHERE config_uid=? AND job_uid=?",
                (cfg["uid"], job["uid"]),
            ).fetchone()
            created = exists is None
            if created:
                conn.execute(
                    "INSERT INTO owner_refs(config_uid, job_uid, job_name, added_at)"
                    " VALUES (?,?,?,?)",
                    (cfg["uid"], job["uid"], job["name"], ts),
                )
                self._event(
                    conn,
                    ts,
                    "owner_ref_added",
                    "ConfigMap",
                    cfg["uid"],
                    cfg["name"],
                    f"Owner reference added for Job {job['name']}",
                    {"job_uid": job["uid"], "job_name": job["name"]},
                )
            return self._config_view(conn, cfg), created

    def add_finalizer(
        self, config_name: str, finalizer: str
    ) -> tuple[dict[str, Any], bool]:
        with self._lock, self._tx() as conn:
            ts = _now()
            cfg = self._live_config_by_name(conn, config_name)
            if cfg is None:
                raise NotFound(
                    f"no live ConfigMap named {config_name!r}",
                    code="CONFIGMAP_NOT_FOUND",
                )
            if cfg["deletion_started_at"] is not None:
                raise Conflict(
                    f"ConfigMap {config_name!r} is being deleted; finalizers "
                    "cannot be added after deletion starts",
                    code="CONFIGMAP_DELETING",
                )
            exists = conn.execute(
                "SELECT 1 FROM finalizers WHERE config_uid=? AND name=?",
                (cfg["uid"], finalizer),
            ).fetchone()
            created = exists is None
            if created:
                conn.execute(
                    "INSERT INTO finalizers(config_uid, name, added_at)"
                    " VALUES (?,?,?)",
                    (cfg["uid"], finalizer, ts),
                )
                self._event(
                    conn,
                    ts,
                    "finalizer_added",
                    "ConfigMap",
                    cfg["uid"],
                    cfg["name"],
                    f"Finalizer {finalizer!r} added",
                    {"finalizer": finalizer},
                )
            return self._config_view(conn, cfg), created

    def remove_finalizer(
        self,
        config_name: str,
        finalizer: str,
        expected_uid: str,
    ) -> tuple[dict[str, Any], dict[str, int]]:
        """Confirm that one finalizer's cleanup work is done.

        ``expected_uid`` is mandatory: completion is judged by UID, so a
        confirmation meant for a deleted ConfigMap can never release a
        same-name recreation.
        """
        with self._lock, self._tx() as conn:
            ts = _now()
            cfg = self._live_config_by_name(conn, config_name)
            if cfg is None:
                raise NotFound(
                    f"no live ConfigMap named {config_name!r}",
                    code="CONFIGMAP_NOT_FOUND",
                )
            if expected_uid != cfg["uid"]:
                raise Conflict(
                    f"ConfigMap {config_name!r} has UID {cfg['uid']}, not "
                    f"{expected_uid}; stale confirmation refused",
                    code="CONFIGMAP_UID_MISMATCH",
                )
            deleted = conn.execute(
                "DELETE FROM finalizers WHERE config_uid=? AND name=?",
                (cfg["uid"], finalizer),
            ).rowcount
            if not deleted:
                raise Conflict(
                    f"finalizer {finalizer!r} is not present on ConfigMap "
                    f"{config_name!r}",
                    code="FINALIZER_NOT_PRESENT",
                )
            self._event(
                conn,
                ts,
                "finalizer_removed",
                "ConfigMap",
                cfg["uid"],
                cfg["name"],
                f"Finalizer {finalizer!r} confirmed and removed",
                {"finalizer": finalizer},
            )
            counts = self._reconcile(conn, ts)
            cfg = conn.execute(
                "SELECT * FROM configmaps WHERE uid=?", (cfg["uid"],)
            ).fetchone()
            return self._config_view(conn, cfg), counts

    def delete_configmap(
        self, name: str, expected_uid: str | None = None
    ) -> tuple[dict[str, Any], dict[str, int]]:
        """Administratively start deletion of a ConfigMap.

        ConfigMaps have no waiters of their own; only their finalizers delay
        removal.  Jobs that reference the ConfigMap are unaffected until the
        ConfigMap is gone.
        """
        with self._lock, self._tx() as conn:
            ts = _now()
            cfg = self._live_config_by_name(conn, name)
            if cfg is None:
                raise NotFound(
                    f"no live ConfigMap named {name!r}",
                    code="CONFIGMAP_NOT_FOUND",
                )
            if expected_uid is not None and expected_uid != cfg["uid"]:
                raise Conflict(
                    f"ConfigMap {name!r} has UID {cfg['uid']}, not "
                    f"{expected_uid}; stale deletion request refused",
                    code="CONFIGMAP_UID_MISMATCH",
                )
            if cfg["deletion_started_at"] is None:
                conn.execute(
                    "UPDATE configmaps SET deletion_started_at=? WHERE uid=?",
                    (ts, cfg["uid"]),
                )
                self._event(
                    conn,
                    ts,
                    "configmap_deletion_started",
                    "ConfigMap",
                    cfg["uid"],
                    cfg["name"],
                    "Deletion requested; finalizers now gate removal",
                )
            counts = self._reconcile(conn, ts)
            cfg = conn.execute(
                "SELECT * FROM configmaps WHERE uid=?", (cfg["uid"],)
            ).fetchone()
            return self._config_view(conn, cfg), counts

    # ------------------------------------------------------------ CronJobs
    @staticmethod
    def _schedule_by_name(conn: sqlite3.Connection, name: str) -> sqlite3.Row | None:
        return conn.execute(
            "SELECT * FROM cron_schedules WHERE name=?", (name,)
        ).fetchone()

    def _schedule_view(
        self, conn: sqlite3.Connection, row: sqlite3.Row
    ) -> dict[str, Any]:
        current = None
        if row["current_job_uid"]:
            job = self._job_by_uid(conn, row["current_job_uid"])
            if job is not None:  # tombstones are kept, so this always resolves
                state = _job_state(job)
                current = {
                    "name": job["name"],
                    "uid": job["uid"],
                    "state": state,
                    "deletion_started_at": job["deletion_started_at"],
                    "blockers": (
                        self._job_view(conn, job)["blockers"]
                        if state == "deleting"
                        else []
                    ),
                }
        pending = None
        blocked = None
        if row["pending_scheduled_at"] is not None:
            pending = {
                "scheduled_at": row["pending_scheduled_at"],
                "job_name": row["pending_job_name"],
                "registered_at": row["pending_registered_at"],
            }
            if current is not None and current["state"] != "deleted":
                blocked = {
                    "reason": "previous_job_deleting",
                    "message": (
                        f"waiting for previous Job {current['name']!r} "
                        f"(UID {current['uid']}) to finish foreground deletion"
                    ),
                    "job_name": current["name"],
                    "job_uid": current["uid"],
                }
            else:
                occupant = self._live_job_by_name(conn, row["pending_job_name"])
                if occupant is not None:
                    blocked = {
                        "reason": "job_name_conflict",
                        "message": (
                            f"Job name {row['pending_job_name']!r} is held by "
                            f"an unrelated Job (UID {occupant['uid']}); the "
                            "pending start is kept — remove the occupant and "
                            "retry the latest schedule time"
                        ),
                        "occupant_job_name": occupant["name"],
                        "occupant_job_uid": occupant["uid"],
                    }
        return {
            "namespace": self.namespace,
            "uid": row["uid"],
            "name": row["name"],
            "created_at": row["created_at"],
            "current_job": current,
            "last_started_at": row["last_started_at"],
            "pending": pending,
            "blocked": blocked,
        }

    def shift(
        self, name: str, scheduled_at: int, job_name: str
    ) -> tuple[dict[str, Any], str, dict[str, int]]:
        """Report one schedule tick and drive the shift change.

        Only the latest schedule time is kept: an older time is dropped
        without backfill, and re-reporting the kept time retries it with
        the job name registered the first time.  The previous round's Job
        is foreground-deleted by UID and the pending Job is created once
        the deletion completes (possibly within this very request).
        """
        with self._lock, self._tx() as conn:
            ts = _now()
            sched = self._schedule_by_name(conn, name)
            if sched is None:
                uid = str(uuid.uuid4())
                conn.execute(
                    "INSERT INTO cron_schedules(uid, name, created_at)"
                    " VALUES (?,?,?)",
                    (uid, name, ts),
                )
                self._event(
                    conn,
                    ts,
                    "cronjob_registered",
                    "CronJob",
                    uid,
                    name,
                    "CronJob schedule registered",
                )
                sched = conn.execute(
                    "SELECT * FROM cron_schedules WHERE uid=?", (uid,)
                ).fetchone()

            last_started = sched["last_started_at"]
            pending_at = sched["pending_scheduled_at"]
            if last_started is not None and scheduled_at <= last_started:
                # At most one Job per schedule time; late times are not
                # backfilled.
                outcome = "duplicate" if scheduled_at == last_started else "stale"
                self._event(
                    conn,
                    ts,
                    "cronjob_shift_ignored",
                    "CronJob",
                    sched["uid"],
                    name,
                    f"Ignored schedule time {scheduled_at} ({outcome})",
                    {
                        "scheduled_at": scheduled_at,
                        "job_name": job_name,
                        "reason": outcome,
                        "last_started_at": last_started,
                    },
                )
            elif pending_at is not None and scheduled_at < pending_at:
                outcome = "stale"
                self._event(
                    conn,
                    ts,
                    "cronjob_shift_ignored",
                    "CronJob",
                    sched["uid"],
                    name,
                    f"Ignored schedule time {scheduled_at}: a newer time "
                    f"{pending_at} is already pending",
                    {
                        "scheduled_at": scheduled_at,
                        "job_name": job_name,
                        "reason": outcome,
                        "kept_scheduled_at": pending_at,
                    },
                )
            elif pending_at is not None and scheduled_at == pending_at:
                # Retry of the latest time: the job name registered the
                # first time wins.
                outcome = "retry"
            else:
                superseded = None
                if pending_at is not None:
                    superseded = {
                        "scheduled_at": pending_at,
                        "job_name": sched["pending_job_name"],
                    }
                conn.execute(
                    "UPDATE cron_schedules SET pending_scheduled_at=?,"
                    " pending_job_name=?, pending_registered_at=?"
                    " WHERE uid=?",
                    (scheduled_at, job_name, ts, sched["uid"]),
                )
                outcome = "superseded" if superseded else "queued"
                self._event(
                    conn,
                    ts,
                    "cronjob_shift_queued",
                    "CronJob",
                    sched["uid"],
                    name,
                    f"Pending start registered for schedule time {scheduled_at}",
                    {
                        "scheduled_at": scheduled_at,
                        "job_name": job_name,
                        "superseded": superseded,
                    },
                )
            counts = self._reconcile(conn, ts)
            view = self._schedule_view(conn, self._schedule_by_name(conn, name))
            return view, outcome, counts

    def get_schedule(self, name: str) -> dict[str, Any]:
        with self._lock, self._tx() as conn:
            row = self._schedule_by_name(conn, name)
            if row is None:
                raise NotFound(
                    f"no CronJob schedule named {name!r}", code="CRONJOB_NOT_FOUND"
                )
            return self._schedule_view(conn, row)

    def list_schedules(self) -> list[dict[str, Any]]:
        with self._lock, self._tx() as conn:
            rows = conn.execute(
                "SELECT * FROM cron_schedules ORDER BY name"
            ).fetchall()
            return [self._schedule_view(conn, row) for row in rows]

    # ------------------------------------------------------------- startup
    def reconcile_all(self) -> dict[str, int]:
        """Resume any cleanup left in flight (called at application start)."""
        with self._lock, self._tx() as conn:
            return self._reconcile(conn, _now())

    def list_events(
        self, limit: int = 100, subject_uid: str | None = None
    ) -> list[dict[str, Any]]:
        with self._lock, self._tx() as conn:
            if subject_uid:
                rows = conn.execute(
                    "SELECT * FROM events WHERE subject_uid=?"
                    " ORDER BY id DESC LIMIT ?",
                    (subject_uid, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM events ORDER BY id DESC LIMIT ?", (limit,)
                ).fetchall()
            return [
                {
                    "id": row["id"],
                    "ts": row["ts"],
                    "kind": row["kind"],
                    "subject_type": row["subject_type"],
                    "subject_uid": row["subject_uid"],
                    "subject_name": row["subject_name"],
                    "message": row["message"],
                    "detail": json.loads(row["detail"]),
                }
                for row in rows
            ]
