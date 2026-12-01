import os
import sys

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.api import create_app  # noqa: E402
from app.store import Store  # noqa: E402


@pytest.fixture()
def db_path(tmp_path):
    return str(tmp_path / "drill.db")


@pytest.fixture()
def store(db_path):
    return Store(db_path)


@pytest.fixture()
def client(store):
    with TestClient(create_app(store)) as test_client:
        yield test_client


def make_job(client, name):
    response = client.post("/api/v1/jobs", json={"name": name})
    assert response.status_code == 201, response.text
    return response.json()["job"]


def make_configmap(client, name, finalizers=()):
    response = client.post(
        "/api/v1/configmaps",
        json={"name": name, "finalizers": list(finalizers), "data": {"k": "v"}},
    )
    assert response.status_code == 201, response.text
    return response.json()["configmap"]


def attach(client, configmap_name, job_name, job_uid=None):
    body = {"job_name": job_name}
    if job_uid is not None:
        body["job_uid"] = job_uid
    return client.post(f"/api/v1/configmaps/{configmap_name}/owners", json=body)


def complete(client, configmap_name, finalizer, uid):
    return client.post(
        f"/api/v1/configmaps/{configmap_name}/finalizers/complete",
        json={"finalizer": finalizer, "uid": uid},
    )


def get_cm(client, name):
    response = client.get(f"/api/v1/configmaps/{name}")
    assert response.status_code == 200, response.text
    return response.json()["configmap"]


def get_job(client, name):
    response = client.get(f"/api/v1/jobs/{name}")
    assert response.status_code == 200, response.text
    return response.json()["job"]


def shift(client, schedule, scheduled_at, job_name):
    return client.post(
        f"/api/v1/cronjobs/{schedule}/shift",
        json={"scheduled_at": scheduled_at, "job_name": job_name},
    )


def get_cronjob(client, name):
    response = client.get(f"/api/v1/cronjobs/{name}")
    assert response.status_code == 200, response.text
    return response.json()["cronjob"]
