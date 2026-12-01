"""In-process variant of examples/drill.sh, used for the self-test.

Run against a live server:

    python3 examples/drill_http.py http://localhost:8000

Run with no argument to boot an ephemeral app in-process (no Docker needed).
It exercises the same HTTP surface either way.
"""

from __future__ import annotations

import json
import sys
import tempfile
import urllib.error
import urllib.request


def call(base: str, method: str, path: str, body: dict | None = None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        base + path,
        data=data,
        method=method,
        headers={"content-type": "application/json"} if data else {},
    )
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, json.loads(resp.read() or b"null")
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read() or b"null")


def drill(base: str) -> None:
    api = "/api/v1"
    assert call(base, "GET", "/healthz") == (200, {"status": "ok"})

    _, a = call(base, "POST", f"{api}/jobs", {"name": "batch-a"})
    _, b = call(base, "POST", f"{api}/jobs", {"name": "batch-b"})
    status, cm = call(
        base,
        "POST",
        f"{api}/configmaps",
        {
            "name": "shared-settings",
            "finalizers": ["example.com/hold"],
            "data": {"mode": "drill"},
        },
    )
    assert status == 201
    cm_uid = cm["configmap"]["uid"]

    for job in ("batch-a", "batch-b"):
        assert call(base, "POST", f"{api}/configmaps/shared-settings/owners",
                    {"job_name": job})[0] == 201

    # batch-a goes away; batch-b keeps the ConfigMap alive.
    status, result = call(base, "DELETE", f"{api}/jobs/batch-a")
    assert status == 200 and result["result"]["state"] == "deleted", result
    status, still = call(base, "GET", f"{api}/configmaps/shared-settings")
    assert status == 200 and still["configmap"]["state"] == "active"
    assert [o["job_name"] for o in still["configmap"]["owners"]] == ["batch-b"]

    # batch-b's deletion is blocked by the finalizer.
    status, result = call(base, "DELETE", f"{api}/jobs/batch-b")
    assert status == 200 and result["result"]["state"] == "deleting", result
    _, deletions = call(base, "GET", f"{api}/deletions")
    assert [j["name"] for j in deletions["deleting_jobs"]] == ["batch-b"]
    assert deletions["deleting_jobs"][0]["blockers"][0]["pending_finalizers"] == [
        "example.com/hold"
    ]

    # A new owner is refused while the ConfigMap is deleting.
    call(base, "POST", f"{api}/jobs", {"name": "batch-c"})
    status, error = call(
        base, "POST", f"{api}/configmaps/shared-settings/owners", {"job_name": "batch-c"}
    )
    assert status == 409 and error["error"]["code"] == "CONFIGMAP_DELETING"

    # UID-bound completion releases everything.
    status, result = call(
        base,
        "POST",
        f"{api}/configmaps/shared-settings/finalizers/complete",
        {"finalizer": "example.com/hold", "uid": cm_uid},
    )
    assert status == 200 and result["reconcile"]["jobs_deleted"] == 1, result
    assert call(base, "GET", f"{api}/jobs/batch-b")[0] == 404
    assert call(base, "GET", f"{api}/configmaps/shared-settings")[0] == 404
    assert call(base, "GET", f"{api}/deletions") == (
        200,
        {"deleting_jobs": [], "deleting_configmaps": []},
    )
    print("in-process drill: PASS")
    print("job uids:", a["job"]["uid"], b["job"]["uid"])
    print("configmap uid:", cm_uid)


def main() -> None:
    if len(sys.argv) > 1:
        drill(sys.argv[1].rstrip("/"))
        return

    # Boot an ephemeral uvicorn on a random port with a temp database.
    import os
    import threading
    import time

    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    import uvicorn

    from app.api import create_app
    from app.store import Store

    with tempfile.TemporaryDirectory() as tmp:
        store = Store(os.path.join(tmp, "drill.db"))
        config = uvicorn.Config(
            create_app(store), host="127.0.0.1", port=0, log_level="warning"
        )
        server = uvicorn.Server(config)
        thread = threading.Thread(target=server.run, daemon=True)
        thread.start()
        while not server.started:
            time.sleep(0.02)
        port = server.servers[0].sockets[0].getsockname()[1]
        try:
            drill(f"http://127.0.0.1:{port}")
        finally:
            server.should_exit = True
            thread.join(timeout=10)


if __name__ == "__main__":
    main()
