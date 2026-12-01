"""Behavioural tests for the foreground-deletion drill."""

from __future__ import annotations

from fastapi.testclient import TestClient

from app.api import create_app
from app.store import Store

from .conftest import attach, complete, get_cm, get_job, make_configmap, make_job


# --------------------------------------------------------------- happy paths
def test_shared_configmap_survives_one_job_deletion(client):
    """A ConfigMap still owned by an active Job is kept for that Job."""
    alpha = make_job(client, "alpha")
    beta = make_job(client, "beta")
    cm = make_configmap(client, "shared")
    assert attach(client, "shared", "alpha").status_code == 201
    assert attach(client, "shared", "beta").status_code == 201

    response = client.delete("/api/v1/jobs/alpha")
    assert response.status_code == 200, response.text
    body = response.json()["result"]
    assert body["state"] == "deleted"

    after = get_cm(client, "shared")
    assert after["state"] == "active"
    assert [owner["job_name"] for owner in after["owners"]] == ["beta"]

    # The surviving Job can carry on normally.
    assert attach(client, "shared", "beta").status_code == 200
    assert get_job(client, "beta")["state"] == "active"


def test_last_owner_deletion_starts_configmap_deletion(client):
    job = make_job(client, "solo")
    make_configmap(client, "exclusive")
    attach(client, "exclusive", "solo")

    response = client.delete("/api/v1/jobs/solo")
    assert response.status_code == 200
    assert response.json()["result"]["state"] == "deleted"
    # One reconcile pass cascades: the finalizer-less ConfigMap is reaped too.
    assert response.json()["reconcile"]["configmaps_deletion_started"] == 1
    assert response.json()["reconcile"]["configmaps_deleted"] == 1

    assert client.get("/api/v1/configmaps/exclusive").status_code == 404
    tombstone = client.get(
        "/api/v1/configmaps/exclusive", params={"include_deleted": True}
    ).json()["configmap"]
    assert tombstone["state"] == "deleted"
    assert tombstone["owners"] == []
    assert tombstone["pending_finalizers"] == []


def test_deleting_configmap_rejects_new_owners_without_affecting_job(client):
    """A finalizer-less ConfigMap drains immediately; a held one waits."""
    job = make_job(client, "job")
    cm = make_configmap(client, "held", finalizers=["example.com/hold"])
    attach(client, "held", "job")
    response = client.delete("/api/v1/jobs/job")
    assert response.json()["result"]["state"] == "deleting"

    late = make_job(client, "late")
    refused = attach(client, "held", "late")
    assert refused.status_code == 409
    assert refused.json()["error"]["code"] == "CONFIGMAP_DELETING"
    assert get_job(client, "late")["state"] == "active"

    assert complete(client, "held", "example.com/hold", cm["uid"]).status_code == 200
    assert client.get("/api/v1/jobs/job").status_code == 404


def test_finalizer_blocks_until_confirmed(client):
    job = make_job(client, "builder")
    cm = make_configmap(client, "shared", finalizers=["example.com/hold"])
    attach(client, "shared", "builder")

    deleted = client.delete("/api/v1/jobs/builder").json()["result"]
    assert deleted["state"] == "deleting"
    assert deleted["blockers"] == [
        {
            "configmap_name": "shared",
            "configmap_uid": cm["uid"],
            "state": "deleting",
            "pending_finalizers": ["example.com/hold"],
        }
    ]

    # Query lists the blocker; the Job must not disappear.
    deletions = client.get("/api/v1/deletions").json()
    assert [job["name"] for job in deletions["deleting_jobs"]] == ["builder"]
    assert deletions["deleting_jobs"][0]["blockers"][0]["configmap_name"] == "shared"
    assert deletions["deleting_configmaps"][0]["pending_finalizers"] == [
        "example.com/hold"
    ]

    # Other Jobs remain fully operable while builder is blocked.
    other = make_job(client, "other")
    assert other["state"] == "active"

    confirm = complete(client, "shared", "example.com/hold", cm["uid"])
    assert confirm.status_code == 200, confirm.text
    reconcile = confirm.json()["reconcile"]
    assert reconcile["configmaps_deleted"] == 1
    assert reconcile["jobs_deleted"] == 1

    assert client.get("/api/v1/jobs/builder").status_code == 404
    assert client.get("/api/v1/configmaps/shared").status_code == 404
    assert client.get("/api/v1/deletions").json() == {
        "deleting_jobs": [],
        "deleting_configmaps": [],
    }


def test_two_finalizers_need_two_confirmations(client):
    job = make_job(client, "job")
    cm = make_configmap(client, "snapshot", finalizers=["a.example/hold", "b.example/hold"])
    attach(client, "snapshot", "job")
    client.delete("/api/v1/jobs/job")

    first = complete(client, "snapshot", "a.example/hold", cm["uid"])
    assert first.status_code == 200
    state = first.json()["result"]
    assert state["state"] == "deleting"
    assert state["pending_finalizers"] == ["b.example/hold"]
    assert get_job(client, "job")["state"] == "deleting"

    second = complete(client, "snapshot", "b.example/hold", cm["uid"])
    assert second.status_code == 200
    assert client.get("/api/v1/jobs/job").status_code == 404


# ------------------------------------------------------- owner-reference rules
def test_no_new_owner_reference_after_job_deletion_starts(client):
    blocked = make_job(client, "blocked")
    make_configmap(client, "shared", finalizers=["example.com/hold"])
    attach(client, "shared", "blocked")
    assert client.delete("/api/v1/jobs/blocked").json()["result"]["state"] == "deleting"

    make_job(client, "late")
    response = attach(client, "shared", "late")
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "CONFIGMAP_DELETING"

    make_job(client, "fresh")
    make_configmap(client, "available")
    response = attach(client, "available", "blocked")
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "JOB_DELETING"
    assert attach(client, "available", "fresh").status_code == 201
    # Repeating an existing reference is idempotent, not an error.
    again = attach(client, "available", "fresh")
    assert again.status_code == 200
    assert again.json()["created"] is False


def test_configmap_stops_accepting_ownership_when_deleting(client):
    job = make_job(client, "job")
    cm = make_configmap(client, "cm", finalizers=["example.com/hold"])
    assert client.delete("/api/v1/configmaps/cm").json()["result"]["state"] == "deleting"

    response = attach(client, "cm", "job")
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "CONFIGMAP_DELETING"

    # Finalizers cannot be added mid-deletion either; the Job is unaffected.
    added = client.post(
        "/api/v1/configmaps/cm/finalizers", json={"finalizer": "late.example/hold"}
    )
    assert added.status_code == 409
    assert get_job(client, "job")["state"] == "active"

    assert complete(client, "cm", "example.com/hold", cm["uid"]).status_code == 200
    assert client.get("/api/v1/configmaps/cm").status_code == 404


# --------------------------------------------------------------- UID handling
def test_same_name_recreation_does_not_inherit_old_gc(client):
    old = make_job(client, "recycled")
    cm = make_configmap(client, "cm", finalizers=["example.com/hold"])
    attach(client, "cm", "recycled")
    client.delete("/api/v1/jobs/recycled")

    # While the old Job is still draining, the name is not available.
    assert client.post("/api/v1/jobs", json={"name": "recycled"}).status_code == 409

    complete(client, "cm", "example.com/hold", cm["uid"])
    assert client.get("/api/v1/jobs/recycled").status_code == 404

    # Same-name Job is a distinct object with a distinct UID and starts active.
    new = make_job(client, "recycled")
    assert new["uid"] != old["uid"]
    assert new["state"] == "active"
    assert new["blockers"] == []
    assert new["references"] == []

    # Attaching with the stale UID is refused.
    fresh_cm = make_configmap(client, "fresh-cm")
    stale = attach(client, "fresh-cm", "recycled", job_uid=old["uid"])
    assert stale.status_code == 409
    assert stale.json()["error"]["code"] == "JOB_UID_MISMATCH"
    assert attach(client, "fresh-cm", "recycled", job_uid=new["uid"]).status_code == 201

    # Deleting with a stale UID is also refused; the new Job stays active.
    refused = client.delete(
        "/api/v1/jobs/recycled", params={"expected_uid": old["uid"]}
    )
    assert refused.status_code == 409
    assert refused.json()["error"]["code"] == "JOB_UID_MISMATCH"
    assert get_job(client, "recycled")["state"] == "active"
    assert get_job(client, "recycled")["uid"] == new["uid"]


def test_configmap_recreation_starts_active(client):
    old = make_configmap(client, "cm", finalizers=["example.com/hold"])
    client.delete("/api/v1/configmaps/cm")
    assert complete(client, "cm", "example.com/hold", old["uid"]).status_code == 200
    assert client.get("/api/v1/configmaps/cm").status_code == 404

    new = make_configmap(client, "cm")
    assert new["uid"] != old["uid"]
    assert new["state"] == "active"
    assert new["finalizers"] == []
    assert new["deletion_started_at"] is None


def test_stale_finalizer_confirmation_is_refused(client):
    cm = make_configmap(client, "cm", finalizers=["example.com/hold"])
    assert client.delete("/api/v1/configmaps/cm").json()["result"]["state"] == "deleting"
    assert complete(client, "cm", "example.com/hold", cm["uid"]).status_code == 200
    assert client.get("/api/v1/configmaps/cm").status_code == 404

    reborn = make_configmap(client, "cm", finalizers=["example.com/hold"])
    assert reborn["uid"] != cm["uid"]
    stale = complete(client, "cm", "example.com/hold", cm["uid"])
    assert stale.status_code == 409
    assert stale.json()["error"]["code"] == "CONFIGMAP_UID_MISMATCH"

    # The recreation's own finalizer still needs its own UID-bound confirmation.
    assert get_cm(client, "cm")["pending_finalizers"] == []


def test_duplicate_live_names_are_rejected(client):
    make_job(client, "dup")
    assert client.post("/api/v1/jobs", json={"name": "dup"}).status_code == 409
    make_configmap(client, "dup")
    assert (
        client.post("/api/v1/configmaps", json={"name": "dup"}).status_code == 409
    )


# ------------------------------------------------------------------- restart
def test_cleanup_resumes_after_restart(db_path):
    """A process restart re-runs reconciliation and finishes the drill."""
    first = Store(db_path)
    with TestClient(create_app(first)) as client:
        job = make_job(client, "crasher")
        cm = make_configmap(client, "cm", finalizers=["example.com/hold"])
        attach(client, "cm", "crasher")
        client.delete("/api/v1/jobs/crasher")

        # Unblock the finalizer but simulate a crash before the Job is reaped
        # by talking to the store directly (no reconcile after confirmation).
        conn = first._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "DELETE FROM finalizers WHERE config_uid=? AND name=?",
                (cm["uid"], "example.com/hold"),
            )
            conn.execute("COMMIT")
        finally:
            conn.close()
        assert first.get_job("crasher")["state"] == "deleting"
        assert first.get_configmap("cm")["state"] == "deleting"

    second = Store(db_path)
    with TestClient(create_app(second)) as client:
        # Startup reconcile already completed the deletion, no request needed.
        assert client.get("/api/v1/jobs/crasher").status_code == 404
        assert client.get("/api/v1/configmaps/cm").status_code == 404
        assert client.get("/api/v1/deletions").json() == {
            "deleting_jobs": [],
            "deleting_configmaps": [],
        }
        assert second.list_events(limit=5)[0]["kind"] == "job_deleted"


# --------------------------------------------------------------- validation
def test_validation_rejects_bad_input(client):
    assert client.post("/api/v1/jobs", json={"name": "Bad_Name"}).status_code == 422
    assert (
        client.post("/api/v1/configmaps", json={"name": "x"}).status_code == 201
    )
    bad_finalizer = client.post(
        "/api/v1/configmaps",
        json={"name": "y", "finalizers": ["no slash at all!"]},
    )
    assert bad_finalizer.status_code == 422
    duplicate = client.post(
        "/api/v1/configmaps",
        json={"name": "z", "finalizers": ["a.io/h", "a.io/h"]},
    )
    assert duplicate.status_code == 422


def test_blocked_job_can_still_coexist_with_other_work(client):
    """A blocked Job waits; unrelated Jobs/ConfigMaps keep operating."""
    blocked = make_job(client, "blocked")
    free = make_job(client, "free")
    shared = make_configmap(client, "shared", finalizers=["example.com/hold"])
    lone = make_configmap(client, "lone")
    attach(client, "shared", "blocked")
    attach(client, "lone", "free")

    client.delete("/api/v1/jobs/blocked")
    # Deleting an unrelated Job drains independently of the blocked one.
    assert client.delete("/api/v1/jobs/free").json()["result"]["state"] == "deleted"
    assert client.get("/api/v1/jobs/free").status_code == 404
    assert client.get("/api/v1/configmaps/lone").status_code == 404
    assert get_job(client, "blocked")["state"] == "deleting"

    # Meanwhile new objects are created and used freely.
    newcomer = make_job(client, "newcomer")
    cfg = make_configmap(client, "cfg")
    assert attach(client, "cfg", newcomer["name"]).status_code == 201
    assert client.delete("/api/v1/jobs/newcomer").json()["result"]["state"] == "deleted"

    # Blocked list reports exactly the one held reference with its finalizer.
    deletions = client.get("/api/v1/deletions").json()
    assert [item["name"] for item in deletions["deleting_jobs"]] == ["blocked"]
    blockers = deletions["deleting_jobs"][0]["blockers"]
    assert [(b["configmap_name"], b["pending_finalizers"]) for b in blockers] == [
        ("shared", ["example.com/hold"])
    ]
    assert [item["name"] for item in deletions["deleting_configmaps"]] == ["shared"]

    complete(client, "shared", "example.com/hold", shared["uid"])
    assert client.get("/api/v1/jobs/blocked").status_code == 404
    assert client.get("/api/v1/deletions").json() == {
        "deleting_jobs": [],
        "deleting_configmaps": [],
    }
