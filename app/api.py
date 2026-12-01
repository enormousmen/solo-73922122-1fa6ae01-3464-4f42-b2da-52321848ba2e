"""FastAPI surface for the foreground-deletion drill."""

from __future__ import annotations

import os
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, Path, Query, Request, Response
from fastapi.responses import JSONResponse

from .models import (
    K8S_NAME_PATTERN,
    ConfigMapCreate,
    FinalizerCreate,
    FinalizerRemove,
    JobCreate,
    OwnerReferenceCreate,
    ShiftCreate,
)
from .store import NotFound, Store, StoreError

DB_PATH = os.environ.get("DRILL_DB_PATH", "/data/drill.db")
NAMESPACE = os.environ.get("DRILL_NAMESPACE", "drill")


def get_store(request: Request) -> Store:
    return request.app.state.store


def _result(
    payload: dict[str, Any] | list[dict[str, Any]], reconcile: dict[str, int]
) -> dict[str, Any]:
    return {"result": payload, "reconcile": reconcile}


def create_app(store: Store | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # Resume any cleanup left in flight by a previous process.
        counts = app.state.store.reconcile_all()
        app.state.startup_reconcile = counts
        yield

    app = FastAPI(
        title="Kubernetes Job/ConfigMap deletion drill",
        version="1.0.0",
        description=(
            "Single-namespace foreground-deletion drill. ConfigMaps may be "
            "shared by several Jobs and may carry finalizers; ownership and "
            "finalization are tracked by UID so same-name recreations never "
            "inherit old garbage collection. CronJob schedules shift rounds "
            "with Forbid semantics: the next Job starts only after the "
            "previous one has fully exited."
        ),
        lifespan=lifespan,
    )
    app.state.store = (
        store if store is not None else Store(DB_PATH, namespace=NAMESPACE)
    )

    @app.exception_handler(StoreError)
    async def store_error_handler(
        request: Request, exc: StoreError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content={"error": {"code": exc.code, "message": exc.message}},
        )

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    # ----------------------------------------------------------------- Jobs
    @app.post("/api/v1/jobs", status_code=201)
    def create_job(body: JobCreate, st: Store = Depends(get_store)) -> dict[str, Any]:
        return {"job": st.create_job(body.name, body.labels)}

    @app.get("/api/v1/jobs")
    def list_jobs(
        include_deleted: bool = Query(False, description="Also return tombstones"),
        st: Store = Depends(get_store),
    ) -> dict[str, Any]:
        return {"jobs": st.list_jobs(include_deleted)}

    @app.get("/api/v1/jobs/by-uid/{uid}")
    def get_job_by_uid(uid: str, st: Store = Depends(get_store)) -> dict[str, Any]:
        return {"job": st.get_job_by_uid(uid)}

    @app.get("/api/v1/jobs/{name}")
    def get_job(
        name: str,
        include_deleted: bool = Query(
            False, description="Also fall back to tombstone"
        ),
        st: Store = Depends(get_store),
    ) -> dict[str, Any]:
        return {"job": st.get_job(name, include_deleted)}

    @app.delete("/api/v1/jobs/{name}")
    def delete_job(
        name: str,
        expected_uid: str | None = Query(
            None, description="UID guard; refuses a same-name recreation"
        ),
        st: Store = Depends(get_store),
    ) -> dict[str, Any]:
        job, counts = st.delete_job(name, expected_uid)
        return _result(job, counts)

    # ----------------------------------------------------------- ConfigMaps
    @app.post("/api/v1/configmaps", status_code=201)
    def create_configmap(
        body: ConfigMapCreate, st: Store = Depends(get_store)
    ) -> dict[str, Any]:
        return {"configmap": st.create_configmap(body.name, body.finalizers, body.data)}

    @app.get("/api/v1/configmaps")
    def list_configmaps(
        include_deleted: bool = Query(False, description="Also return tombstones"),
        st: Store = Depends(get_store),
    ) -> dict[str, Any]:
        return {"configmaps": st.list_configmaps(include_deleted)}

    @app.get("/api/v1/configmaps/by-uid/{uid}")
    def get_configmap_by_uid(
        uid: str, st: Store = Depends(get_store)
    ) -> dict[str, Any]:
        return {"configmap": st.get_configmap_by_uid(uid)}

    @app.get("/api/v1/configmaps/{name}")
    def get_configmap(
        name: str,
        include_deleted: bool = Query(
            False, description="Also fall back to tombstone"
        ),
        st: Store = Depends(get_store),
    ) -> dict[str, Any]:
        return {"configmap": st.get_configmap(name, include_deleted)}

    @app.post("/api/v1/configmaps/{name}/owners")
    def add_owner(
        name: str,
        body: OwnerReferenceCreate,
        response: Response,
        st: Store = Depends(get_store),
    ) -> dict[str, Any]:
        configmap, created = st.add_owner(
            name,
            body.job_name,
            body.job_uid,
            expected_config_uid=body.configmap_uid,
        )
        response.status_code = 201 if created else 200
        return {"configmap": configmap, "created": created}

    @app.post("/api/v1/configmaps/{name}/finalizers")
    def add_finalizer(
        name: str,
        body: FinalizerCreate,
        response: Response,
        st: Store = Depends(get_store),
    ) -> dict[str, Any]:
        configmap, created = st.add_finalizer(name, body.finalizer)
        response.status_code = 201 if created else 200
        return {"configmap": configmap, "created": created}

    @app.post("/api/v1/configmaps/{name}/finalizers/complete")
    def complete_finalizer(
        name: str, body: FinalizerRemove, st: Store = Depends(get_store)
    ) -> dict[str, Any]:
        """Signal that one finalizer's cleanup is done (UID-verified)."""
        configmap, counts = st.remove_finalizer(name, body.finalizer, body.uid)
        return _result(configmap, counts)

    @app.delete("/api/v1/configmaps/{name}")
    def delete_configmap(
        name: str,
        expected_uid: str | None = Query(
            None, description="UID guard; refuses a same-name recreation"
        ),
        st: Store = Depends(get_store),
    ) -> dict[str, Any]:
        configmap, counts = st.delete_configmap(name, expected_uid)
        return _result(configmap, counts)

    # ------------------------------------------------------------ CronJobs
    @app.post("/api/v1/cronjobs/{name}/shift")
    def shift_cronjob(
        body: ShiftCreate,
        name: str = Path(pattern=K8S_NAME_PATTERN, max_length=253),
        st: Store = Depends(get_store),
    ) -> dict[str, Any]:
        """Report one schedule tick: register the latest start time, retire
        the previous round by UID, and let reconciliation start the next
        round once the previous Job is fully gone."""
        schedule, outcome, counts = st.shift(name, body.scheduled_at, body.job_name)
        return {"cronjob": schedule, "outcome": outcome, "reconcile": counts}

    @app.get("/api/v1/cronjobs")
    def list_cronjobs(st: Store = Depends(get_store)) -> dict[str, Any]:
        return {"cronjobs": st.list_schedules()}

    @app.get("/api/v1/cronjobs/{name}")
    def get_cronjob(name: str, st: Store = Depends(get_store)) -> dict[str, Any]:
        """Current Job UID, pending start time and blocking reason."""
        return {"cronjob": st.get_schedule(name)}

    # ------------------------------------------------------------ Drill view
    @app.get("/api/v1/deletions")
    def list_deletions(st: Store = Depends(get_store)) -> dict[str, Any]:
        """In-flight deletions and their blockers, for the drill dashboard."""
        return {
            "deleting_jobs": [
                {
                    "name": job["name"],
                    "uid": job["uid"],
                    "deletion_started_at": job["deletion_started_at"],
                    "blockers": job["blockers"],
                }
                for job in st.list_jobs()
                if job["state"] == "deleting"
            ],
            "deleting_configmaps": [
                {
                    "name": cm["name"],
                    "uid": cm["uid"],
                    "deletion_started_at": cm["deletion_started_at"],
                    "pending_finalizers": cm["pending_finalizers"],
                }
                for cm in st.list_configmaps()
                if cm["state"] == "deleting"
            ],
        }

    @app.post("/api/v1/admin/reconcile")
    def reconcile(st: Store = Depends(get_store)) -> dict[str, Any]:
        """Re-run cleanup explicitly; equivalent to what startup does."""
        return {"reconcile": st.reconcile_all()}

    @app.get("/api/v1/events")
    def events(
        limit: int = Query(100, ge=1, le=1000),
        subject_uid: str | None = Query(None),
        st: Store = Depends(get_store),
    ) -> dict[str, Any]:
        return {"events": st.list_events(limit, subject_uid)}

    return app


__all__ = ["create_app", "get_store", "NotFound"]
