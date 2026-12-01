"""Behavioural tests for the CronJob shift-change API.

A schedule runs rounds of batch Jobs with Forbid semantics: the next round
starts only after the previous round's Job has fully exited.  Only the
latest schedule time is kept, one Job per schedule time, and name
conflicts with unrelated Jobs keep the pending start instead of failing.
"""

from __future__ import annotations

from fastapi.testclient import TestClient

from app.api import create_app
from app.store import Store

from .conftest import (
    attach,
    complete,
    get_cronjob,
    get_job,
    make_configmap,
    make_job,
    shift,
)

T1 = 1_733_000_000
T2 = 1_733_000_600
T3 = 1_733_001_200


# --------------------------------------------------------------- happy paths
def test_first_shift_starts_round_immediately(client):
    response = shift(client, "nightly", T1, "nightly-1")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["outcome"] == "queued"
    assert body["reconcile"]["cronjobs_started"] == 1

    cronjob = body["cronjob"]
    assert cronjob["pending"] is None
    assert cronjob["blocked"] is None
    assert cronjob["last_started_at"] == T1
    current = cronjob["current_job"]
    assert current["name"] == "nightly-1"
    assert current["state"] == "active"

    job = get_job(client, "nightly-1")
    assert job["uid"] == current["uid"]
    assert job["labels"] == {"schedule": "nightly", "scheduled-at": str(T1)}


def test_shift_waits_for_previous_round_then_starts_next_automatically(client):
    first = shift(client, "nightly", T1, "nightly-1").json()["cronjob"]
    first_uid = first["current_job"]["uid"]
    cm = make_configmap(client, "state", finalizers=["example.com/hold"])
    attach(client, "state", "nightly-1")

    # The next tick retires the previous round by UID and waits for it.
    response = shift(client, "nightly", T2, "nightly-2")
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["outcome"] == "queued"
    assert body["reconcile"]["cronjobs_started"] == 0
    cronjob = body["cronjob"]
    assert cronjob["current_job"]["uid"] == first_uid
    assert cronjob["current_job"]["state"] == "deleting"
    assert cronjob["current_job"]["blockers"][0]["configmap_name"] == "state"
    assert cronjob["pending"] == {
        "scheduled_at": T2,
        "job_name": "nightly-2",
        "registered_at": cronjob["pending"]["registered_at"],
    }
    assert cronjob["blocked"]["reason"] == "previous_job_deleting"
    assert cronjob["blocked"]["job_uid"] == first_uid

    # The deletion was requested against the previous Job's UID.
    events = client.get(
        "/api/v1/events", params={"subject_uid": first_uid}
    ).json()["events"]
    deletion = next(e for e in events if e["kind"] == "job_deletion_requested")
    assert deletion["detail"]["schedule"] == "nightly"
    assert deletion["detail"]["scheduled_at"] == T2

    # The previous round exits: the pending round starts automatically,
    # inside the confirmation request's reconciliation.
    confirm = complete(client, "state", "example.com/hold", cm["uid"])
    assert confirm.status_code == 200
    assert confirm.json()["reconcile"]["cronjobs_started"] == 1
    assert client.get("/api/v1/jobs/nightly-1").status_code == 404

    cronjob = get_cronjob(client, "nightly")
    assert cronjob["pending"] is None
    assert cronjob["blocked"] is None
    assert cronjob["last_started_at"] == T2
    assert cronjob["current_job"]["name"] == "nightly-2"
    assert cronjob["current_job"]["uid"] != first_uid
    assert cronjob["current_job"]["state"] == "active"


def test_only_latest_pending_time_is_kept_and_late_times_not_backfilled(client):
    shift(client, "nightly", T1, "nightly-1")
    cm = make_configmap(client, "state", finalizers=["example.com/hold"])
    attach(client, "state", "nightly-1")

    assert shift(client, "nightly", T2, "nightly-2").json()["outcome"] == "queued"
    # A newer tick replaces the pending record.
    superseded = shift(client, "nightly", T3, "nightly-3").json()
    assert superseded["outcome"] == "superseded"
    assert superseded["cronjob"]["pending"]["scheduled_at"] == T3
    assert superseded["cronjob"]["pending"]["job_name"] == "nightly-3"
    # A late tick older than the kept one is dropped, not backfilled.
    late = shift(client, "nightly", T2, "nightly-2-late").json()
    assert late["outcome"] == "stale"
    assert late["cronjob"]["pending"]["scheduled_at"] == T3
    assert late["cronjob"]["pending"]["job_name"] == "nightly-3"

    complete(client, "state", "example.com/hold", cm["uid"])
    cronjob = get_cronjob(client, "nightly")
    assert cronjob["current_job"]["name"] == "nightly-3"
    assert cronjob["last_started_at"] == T3
    # The superseded time never got a Job.
    assert client.get("/api/v1/jobs/nightly-2").status_code == 404
    assert client.get("/api/v1/jobs/nightly-2-late").status_code == 404


def test_same_time_builds_at_most_one_job(client):
    first = shift(client, "nightly", T1, "nightly-1").json()["cronjob"]
    # Re-reporting the already-started time is a no-op.
    again = shift(client, "nightly", T1, "nightly-1-other-name").json()
    assert again["outcome"] == "duplicate"
    assert again["cronjob"]["current_job"]["uid"] == first["current_job"]["uid"]
    assert again["cronjob"]["pending"] is None
    assert client.get("/api/v1/jobs/nightly-1-other-name").status_code == 404
    # An older time is stale.
    assert shift(client, "nightly", T1 - 60, "nightly-0").json()["outcome"] == "stale"
    assert client.get("/api/v1/jobs/nightly-0").status_code == 404


def test_out_of_band_delete_of_current_job_then_next_shift_starts(client):
    first = shift(client, "nightly", T1, "nightly-1").json()["cronjob"]
    client.delete("/api/v1/jobs/nightly-1")

    cronjob = get_cronjob(client, "nightly")
    assert cronjob["current_job"]["uid"] == first["current_job"]["uid"]
    assert cronjob["current_job"]["state"] == "deleted"

    response = shift(client, "nightly", T2, "nightly-2").json()
    assert response["outcome"] == "queued"
    assert response["cronjob"]["current_job"]["name"] == "nightly-2"
    assert response["cronjob"]["current_job"]["state"] == "active"


def test_shift_tracks_previous_round_by_uid_not_name(client):
    """A same-name recreation of the previous round is never touched."""
    first_uid = shift(client, "nightly", T1, "round-1").json()["cronjob"][
        "current_job"
    ]["uid"]
    # The round's Job is deleted out-of-band and its name reused by someone
    # else before the next tick arrives.
    client.delete("/api/v1/jobs/round-1")
    squatter = make_job(client, "round-1")
    assert squatter["uid"] != first_uid

    response = shift(client, "nightly", T2, "round-2").json()
    assert response["cronjob"]["current_job"]["name"] == "round-2"
    # The unrelated recreation was not deleted by the shift.
    survivor = get_job(client, "round-1")
    assert survivor["uid"] == squatter["uid"]
    assert survivor["state"] == "active"


# ------------------------------------------------------------- name conflict
def test_same_name_conflict_keeps_pending_and_completed_deletions(client):
    first_uid = shift(client, "nightly", T1, "round-1").json()["cronjob"][
        "current_job"
    ]["uid"]
    squatter = make_job(client, "round-2")  # unrelated Job holding the name

    response = shift(client, "nightly", T2, "round-2")
    assert response.status_code == 200, response.text
    cronjob = response.json()["cronjob"]
    assert response.json()["outcome"] == "queued"
    # The previous round's deletion completed and stays completed.
    assert client.get("/api/v1/jobs/round-1").status_code == 404
    assert cronjob["current_job"]["uid"] == first_uid
    assert cronjob["current_job"]["state"] == "deleted"
    # The conflict is reported and the pending start is kept.
    assert cronjob["pending"]["scheduled_at"] == T2
    assert cronjob["pending"]["job_name"] == "round-2"
    assert cronjob["blocked"]["reason"] == "job_name_conflict"
    assert cronjob["blocked"]["occupant_job_uid"] == squatter["uid"]

    # Retrying the latest time reuses the job name registered first.
    retry = shift(client, "nightly", T2, "round-2-renamed").json()
    assert retry["outcome"] == "retry"
    assert retry["cronjob"]["pending"]["job_name"] == "round-2"
    assert retry["cronjob"]["blocked"]["reason"] == "job_name_conflict"

    # Resolving the conflict lets the pending round start automatically:
    # deleting the occupant reconciles and creates the pending Job.
    deleted = client.delete("/api/v1/jobs/round-2")
    assert deleted.json()["reconcile"]["cronjobs_started"] == 1

    cronjob = get_cronjob(client, "nightly")
    assert cronjob["pending"] is None
    assert cronjob["blocked"] is None
    assert cronjob["last_started_at"] == T2
    assert cronjob["current_job"]["name"] == "round-2"
    assert cronjob["current_job"]["uid"] != squatter["uid"]
    assert cronjob["current_job"]["state"] == "active"

    # The schedule time is now spent: at most one Job per time.
    again = shift(client, "nightly", T2, "round-2").json()
    assert again["outcome"] == "duplicate"
    assert again["cronjob"]["current_job"]["uid"] == cronjob["current_job"]["uid"]


def test_explicit_retry_after_conflict_resolution(db_path):
    """If the occupant disappears out of band, re-reporting the same time
    retries the pending start with the first-registered job name."""
    store = Store(db_path)
    with TestClient(create_app(store)) as client:
        shift(client, "nightly", T1, "round-1")
        make_job(client, "round-2")
        blocked = shift(client, "nightly", T2, "round-2").json()["cronjob"]
        assert blocked["blocked"]["reason"] == "job_name_conflict"

        # The occupant disappears out of band (no reconcile runs).
        conn = store._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "UPDATE jobs SET deleted_at=? WHERE name=?",
                ("2026-01-01T00:00:00+00:00", "round-2"),
            )
            conn.execute("COMMIT")
        finally:
            conn.close()

        # Still pending; an explicit retry of the same time starts it.
        assert get_cronjob(client, "nightly")["pending"]["job_name"] == "round-2"
        retry = shift(client, "nightly", T2, "round-2-ignored-name").json()
        assert retry["outcome"] == "retry"
        assert retry["reconcile"]["cronjobs_started"] == 1
        assert retry["cronjob"]["current_job"]["name"] == "round-2"
        assert retry["cronjob"]["blocked"] is None


# ------------------------------------------------------------------- restart
def test_restart_resumes_pending_shift(db_path):
    """Pending starts and conflicts survive a process restart."""
    first = Store(db_path)
    with TestClient(create_app(first)) as client:
        shift(client, "nightly", T1, "nightly-1")
        cm = make_configmap(client, "state", finalizers=["example.com/hold"])
        attach(client, "state", "nightly-1")
        cronjob = shift(client, "nightly", T2, "nightly-2").json()["cronjob"]
        first_uid = cronjob["current_job"]["uid"]
        assert cronjob["blocked"]["reason"] == "previous_job_deleting"

    second = Store(db_path)
    with TestClient(create_app(second)) as client:
        # The pending start is still there, still blocked on the same Job.
        cronjob = get_cronjob(client, "nightly")
        assert cronjob["pending"]["scheduled_at"] == T2
        assert cronjob["pending"]["job_name"] == "nightly-2"
        assert cronjob["blocked"]["reason"] == "previous_job_deleting"
        assert cronjob["blocked"]["job_uid"] == first_uid

        # Once the previous round exits, the shift completes as usual.
        complete(client, "state", "example.com/hold", cm["uid"])
        cronjob = get_cronjob(client, "nightly")
        assert cronjob["current_job"]["name"] == "nightly-2"
        assert cronjob["pending"] is None

        # A name conflict also survives a restart.
        make_job(client, "squatter")
        blocked = shift(client, "nightly", T3, "squatter").json()["cronjob"]
        assert blocked["blocked"]["reason"] == "job_name_conflict"

    third = Store(db_path)
    with TestClient(create_app(third)) as client:
        cronjob = get_cronjob(client, "nightly")
        assert cronjob["pending"]["job_name"] == "squatter"
        assert cronjob["blocked"]["reason"] == "job_name_conflict"
        client.delete("/api/v1/jobs/squatter")
        cronjob = get_cronjob(client, "nightly")
        assert cronjob["current_job"]["name"] == "squatter"
        assert cronjob["blocked"] is None


# ------------------------------------------------------------------ queries
def test_list_and_get_cronjobs(client):
    assert client.get("/api/v1/cronjobs/unknown").status_code == 404
    assert client.get("/api/v1/cronjobs").json() == {"cronjobs": []}

    shift(client, "nightly", T1, "nightly-1")
    shift(client, "hourly", T1, "hourly-1")
    names = [c["name"] for c in client.get("/api/v1/cronjobs").json()["cronjobs"]]
    assert names == ["hourly", "nightly"]

    cronjob = get_cronjob(client, "nightly")
    assert cronjob["namespace"] == "drill"
    assert cronjob["current_job"]["uid"]
    assert cronjob["last_started_at"] == T1


def test_shift_events_are_recorded(client):
    cronjob = shift(client, "nightly", T1, "nightly-1").json()["cronjob"]
    shift(client, "nightly", T2, "nightly-2")
    shift(client, "nightly", T2, "nightly-2-again")  # duplicate, ignored
    shift(client, "nightly", T1, "nightly-1-again")  # stale, ignored

    events = client.get(
        "/api/v1/events", params={"subject_uid": cronjob["uid"]}
    ).json()["events"]
    kinds = [event["kind"] for event in events]
    assert kinds == [
        "cronjob_shift_ignored",
        "cronjob_shift_ignored",
        "cronjob_job_started",
        "cronjob_shift_queued",
        "cronjob_job_started",
        "cronjob_shift_queued",
        "cronjob_registered",
    ]
    stale, duplicate = events[0], events[1]
    assert stale["detail"]["reason"] == "stale"
    assert stale["detail"]["scheduled_at"] == T1
    assert duplicate["detail"]["reason"] == "duplicate"
    assert duplicate["detail"]["scheduled_at"] == T2


# --------------------------------------------------------------- validation
def test_shift_validation(client):
    assert (
        client.post(
            "/api/v1/cronjobs/nightly/shift",
            json={"scheduled_at": T1, "job_name": "Bad_Name"},
        ).status_code
        == 422
    )
    assert (
        client.post(
            "/api/v1/cronjobs/nightly/shift",
            json={"scheduled_at": -1, "job_name": "ok"},
        ).status_code
        == 422
    )
    assert (
        client.post(
            "/api/v1/cronjobs/nightly/shift",
            json={"scheduled_at": T1, "job_name": "ok", "extra": 1},
        ).status_code
        == 422
    )
    assert (
        client.post(
            "/api/v1/cronjobs/nightly/shift",
            json={"job_name": "ok"},
        ).status_code
        == 422
    )
    assert (
        client.post(
            "/api/v1/cronjobs/Bad_Schedule/shift",
            json={"scheduled_at": T1, "job_name": "ok"},
        ).status_code
        == 422
    )
    # Nothing was registered by the invalid requests.
    assert client.get("/api/v1/cronjobs").json() == {"cronjobs": []}
