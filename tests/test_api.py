from __future__ import annotations

import threading

import pytest
from fastapi.testclient import TestClient

import app.main as main
from app.forwarder import UpstreamError


@pytest.fixture()
def client(monkeypatch):
    """Fresh app state per test; outbound forwarding is stubbed (no network)."""
    monkeypatch.setattr(main.service, "reset", main.service.reset)
    main.service.reset()
    calls: list[str] = []

    def fake_forward_get(address: str, path: str, timeout: float) -> dict:
        calls.append(address)
        return {"status_code": 200, "body": {"backend": address}}

    monkeypatch.setattr(main, "forward_get", fake_forward_get)

    probe_calls: list[tuple[str, int | None]] = []
    probe_behavior: dict = {"error": None, "body": {"backend": "stub-a", "backend_id": "a"}}

    def fake_probe_identity(address: str, timeout: float, delay_ms: int | None = None) -> dict:
        probe_calls.append((address, delay_ms))
        if probe_behavior["error"] is not None:
            raise probe_behavior["error"]
        return {"status_code": 200, "body": dict(probe_behavior["body"])}

    monkeypatch.setattr(main, "probe_identity", fake_probe_identity)
    with TestClient(main.app) as test_client:
        test_client.calls = calls
        test_client.probe_calls = probe_calls
        test_client.probe_behavior = probe_behavior
        yield test_client
    main.service.reset()


A = "http://backend-a:9000"
B = "http://backend-b:9000"


def upsert(name: str, *endpoints: tuple[str, bool]) -> dict:
    return {
        "kind": "upsert",
        "slice_name": name,
        "endpoints": [{"address": a, "ready": r} for a, r in endpoints],
    }


def upsert_uid(name: str, *endpoints: tuple[str, bool, str | None]) -> dict:
    """Upsert whose endpoints carry an optional pod_uid (None = not filled in)."""
    return {
        "kind": "upsert",
        "slice_name": name,
        "endpoints": [
            {"address": a, "ready": r, **({"pod_uid": u} if u is not None else {})}
            for a, r, u in endpoints
        ],
    }


def delete(name: str) -> dict:
    return {"kind": "delete", "slice_name": name, "endpoints": []}


def seed(client, *events: dict) -> dict:
    session = client.post("/subscription").json()
    response = client.post(
        f"/subscription/{session['session_id']}/events", json={"events": list(events)}
    )
    assert response.status_code == 200, response.text
    return session


def ready(client) -> list[str]:
    return client.get("/status").json()["ready_addresses"]


def test_same_address_in_two_ready_slices_counts_once(client):
    seed(client, upsert("s1", (A, True), (B, True)), upsert("s2", (A, True)))

    assert ready(client) == [A, B]
    status = client.get("/status").json()
    assert status["address_sources"][A] == ["s1", "s2"]

    hits = [client.get("/").json()["selected"] for _ in range(6)]
    assert hits == [A, B, A, B, A, B]


def test_ready_in_any_slice_keeps_address_serving(client):
    seed(client, upsert("old", (A, True), (B, True)), upsert("new", (A, False)))

    assert ready(client) == [A, B]

    # When the last ready slice drops A, it disappears from rotation.
    session = client.post("/subscription").json()  # conflict: still active
    assert session["detail"]
    status = client.get("/status").json()["active_subscription"]
    client.post(
        f"/subscription/{status['session_id']}/events",
        json={"events": [upsert("old", (A, True))]},
    )
    assert ready(client) == [A]

    client.post(
        f"/subscription/{status['session_id']}/events",
        json={"events": [delete("old")]},
    )
    assert ready(client) == []


def test_no_ready_address_returns_503(client):
    seed(client, upsert("s1", (A, False), (B, False)))

    response = client.get("/")
    assert response.status_code == 503
    assert response.json()["code"] == "no_ready_endpoint"
    assert client.get("/status").json()["counters"]["forward_no_ready"] == 1


def test_forward_returns_selected_backend(client):
    seed(client, upsert("s1", (A, True), (B, True)))

    first = client.get("/").json()
    second = client.get("/").json()

    assert first["selected"] == A
    assert first["rotation_index"] == 0
    assert first["upstream"] == {"backend": A}
    assert second["selected"] == B
    assert client.calls == [A, B]


def test_incremental_upsert_and_delete(client):
    seed(client, upsert("s1", (A, True), (B, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]

    client.post(
        f"/subscription/{session_id}/events",
        json={"events": [delete("s1"), upsert("s2", (B, True), (A, True))]},
    )
    # Ordering is deterministic by slice name then document order, so the
    # replacement slice s2 yields B before A.
    assert ready(client) == [B, A]

    client.post(
        f"/subscription/{session_id}/events",
        json={"events": [delete("s2")]},
    )
    assert ready(client) == []
    assert client.get("/").status_code == 503


def test_relist_keeps_old_table_until_all_batches_arrive(client):
    seed(client, upsert("s1", (A, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    client.delete(f"/subscription/{session_id}")

    start = client.post("/resync", json={"total_batches": 3, "note": "drill"})
    assert start.status_code == 201
    resync_id = start.json()["resync_id"]

    # Out-of-order batches: index 2 first.
    response = client.post(
        f"/resync/{resync_id}/batches",
        json={
            "batch_index": 2,
            "slices": [{"name": "new-c", "endpoints": [{"address": B, "ready": True}]}],
        },
    )
    body = response.json()
    assert body["complete"] is False
    assert body["missing_batches"] == [0, 1]
    assert ready(client) == [A]  # still forwarding on the old table

    client.post(
        f"/resync/{resync_id}/batches",
        json={
            "batch_index": 0,
            "slices": [{"name": "new-a", "endpoints": [{"address": A, "ready": True}]}],
        },
    )
    assert ready(client) == [A]

    final = client.post(
        f"/resync/{resync_id}/batches",
        json={"batch_index": 1, "slices": []},
    ).json()
    assert final["complete"] is True
    assert final["missing_batches"] == []
    assert final["ready_addresses"] == [A, B]
    assert ready(client) == [A, B]
    # All batches are one generation change, not three.
    redispatched = client.get("/status").json()
    assert redispatched["pending_resync"] is None
    assert redispatched["counters"]["resync_committed"] == 1


def test_relist_replaces_table_completely(client):
    seed(client, upsert("old", (A, True), (B, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    client.delete(f"/subscription/{session_id}")

    resync_id = client.post("/resync", json={"total_batches": 1}).json()["resync_id"]
    client.post(
        f"/resync/{resync_id}/batches",
        json={
            "batch_index": 0,
            "slices": [{"name": "only", "endpoints": [{"address": B, "ready": True}]}],
        },
    )

    assert ready(client) == [B]


def test_late_events_from_disconnected_subscription_are_rejected(client):
    session = seed(client, upsert("s1", (A, True)))
    session_id = session["session_id"]
    client.delete(f"/subscription/{session_id}")

    late = client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (B, True))]},
    )
    assert late.status_code == 409
    assert ready(client) == [A]  # unaffected
    assert client.get("/").json()["selected"] == A


def test_incremental_events_are_rejected_while_relist_pending(client):
    seed(client, upsert("s1", (A, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    client.delete(f"/subscription/{session_id}")

    resync_id = client.post("/resync", json={"total_batches": 2}).json()["resync_id"]

    # A stale subscription id from before the disconnect is still refused.
    stale = client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (B, True))]},
    )
    assert stale.status_code == 409

    # Starting a new subscription while staging is also refused.
    assert client.post("/subscription").status_code == 409

    # Aborting keeps the old table.
    abort = client.delete(f"/resync/{resync_id}")
    assert abort.json()["status"] == "aborted"
    assert ready(client) == [A]


def test_duplicate_slice_across_batches_is_rejected(client):
    resync_id = client.post("/resync", json={"total_batches": 2}).json()["resync_id"]
    client.post(
        f"/resync/{resync_id}/batches",
        json={"batch_index": 0, "slices": [{"name": "dup", "endpoints": []}]},
    )
    clash = client.post(
        f"/resync/{resync_id}/batches",
        json={"batch_index": 1, "slices": [{"name": "dup", "endpoints": []}]},
    )
    assert clash.status_code == 409


def test_batch_index_out_of_range_is_400(client):
    resync_id = client.post("/resync", json={"total_batches": 2}).json()["resync_id"]
    response = client.post(
        f"/resync/{resync_id}/batches",
        json={"batch_index": 2, "slices": []},
    )
    assert response.status_code == 400


def test_unknown_ids_are_404(client):
    assert (
        client.post("/resync/nope/batches", json={"batch_index": 0, "slices": []}).status_code
        == 404
    )
    assert client.delete("/subscription/nope").status_code == 404
    assert client.delete("/resync/nope").status_code == 404


def test_validation_rejects_bad_input(client):
    # Same address twice in one slice.
    bad_slice = client.post(
        "/subscription",
    )
    assert bad_slice.status_code == 201
    session_id = bad_slice.json()["session_id"]
    response = client.post(
        f"/subscription/{session_id}/events",
        json={"events": [upsert("s1", (A, True), (A, True))]},
    )
    assert response.status_code == 422

    # Unsupported scheme.
    response = client.post(
        f"/subscription/{session_id}/events",
        json={
            "events": [
                {
                    "kind": "upsert",
                    "slice_name": "s1",
                    "endpoints": [{"address": "ftp://x", "ready": True}],
                }
            ]
        },
    )
    assert response.status_code == 422

    # delete with endpoints.
    response = client.post(
        f"/subscription/{session_id}/events",
        json={"events": [{"kind": "delete", "slice_name": "s1", "endpoints": [{"address": A}]}]},
    )
    assert response.status_code == 422


def test_atomic_swap_never_serves_partial_table(client):
    """Hammer selection while a multi-batch re-list commits.

    Every observed selection must be one of the complete old or new tables --
    never a mixture -- and a 503 only when the current table is legitimately
    empty.
    """
    seed(client, upsert("old", (A, True)))
    session_id = client.get("/status").json()["active_subscription"]["session_id"]
    client.delete(f"/subscription/{session_id}")

    resync_id = client.post("/resync", json={"total_batches": 2}).json()["resync_id"]
    client.post(
        f"/resync/{resync_id}/batches",
        json={
            "batch_index": 0,
            "slices": [{"name": "n1", "endpoints": [{"address": B, "ready": True}]}],
        },
    )

    observed: list[str] = []
    stop = threading.Event()

    def reader() -> None:
        while not stop.is_set():
            status = client.get("/status").json()
            observed.append(tuple(status["ready_addresses"]))

    thread = threading.Thread(target=reader)
    thread.start()
    try:
        client.post(f"/resync/{resync_id}/batches", json={"batch_index": 1, "slices": []})
    finally:
        stop.set()
        thread.join()

    assert all(table in {(), (A,), (B,)} for table in observed)


def test_status_reports_sources_and_counters(client):
    seed(client, upsert("s1", (A, True), (B, True)), upsert("s2", (A, True)))
    client.get("/")
    client.get("/")

    status = client.get("/status").json()
    assert status["address_sources"][A] == ["s1", "s2"]
    assert status["counters"]["forward_ok"] == 2
    assert status["selections"] == {A: 1, B: 1}
    assert status["recent_events"][0]["kind"] == "table_committed"


def test_reset_clears_state(client):
    seed(client, upsert("s1", (A, True)))
    response = client.post("/admin/reset")
    assert response.status_code == 200
    assert ready(client) == []
    assert client.get("/status").json()["active_subscription"] is None


# --------------------------------------------------------------------- verify


def verify(client, address: str, **params) -> dict:
    response = client.get("/verify", params={"address": address, **params})
    assert response.status_code == 200, response.text
    return response.json()


def active_session(client) -> str:
    return client.get("/status").json()["active_subscription"]["session_id"]


def post_events(client, *events: dict) -> None:
    response = client.post(
        f"/subscription/{active_session(client)}/events", json={"events": list(events)}
    )
    assert response.status_code == 200, response.text


def gated_probe(client, monkeypatch, body: dict | None = None):
    """Swap the probe stub for one that blocks until the test releases it."""
    entered = threading.Event()
    release = threading.Event()

    def fake_probe(address: str, timeout: float, delay_ms: int | None = None) -> dict:
        entered.set()
        assert release.wait(5), "test did not release the probe"
        return {"status_code": 200, "body": dict(body or {"backend": "stub-a", "backend_id": "a"})}

    monkeypatch.setattr(main, "probe_identity", fake_probe)
    return entered, release


def verify_in_thread(client, address: str):
    holder: dict = {}

    def run() -> None:
        holder["response"] = client.get("/verify", params={"address": address})

    thread = threading.Thread(target=run)
    thread.start()
    return thread, holder


def test_verify_match_reports_expected_and_actual(client):
    seed(client, upsert_uid("s1", (A, True, "a"), (B, True, "b")))

    body = verify(client, A, probe_delay_ms=250)

    assert body["outcome"] == "match"
    assert body["expected_uid"] == "a"
    assert body["actual_uid"] == "a"
    assert body["backend"] == "stub-a"
    assert body["registrations"] == [{"slice": "s1", "pod_uid": "a"}]
    assert body["stale_reason"] is None
    assert body["generation_start"] == body["generation_end"]
    assert client.probe_calls == [(A, 250)]
    assert client.get("/status").json()["counters"]["verify_match"] == 1


def test_verify_mismatch_reports_expected_and_actual(client):
    seed(client, upsert_uid("s1", (A, True, "a")))
    client.probe_behavior["body"] = {"backend": "stub-ghost", "backend_id": "ghost"}

    body = verify(client, A)

    assert body["outcome"] == "mismatch"
    assert body["expected_uid"] == "a"
    assert body["actual_uid"] == "ghost"
    assert client.get("/status").json()["counters"]["verify_mismatch"] == 1


def test_verify_not_ready_never_probes(client):
    seed(client, upsert_uid("s1", (A, False, "a")))

    missing = verify(client, B)
    assert missing["outcome"] == "not_ready"
    assert missing["registrations"] == []

    not_ready = verify(client, A)
    assert not_ready["outcome"] == "not_ready"
    assert not_ready["registrations"] == []

    assert client.probe_calls == []
    counters = client.get("/status").json()["counters"]
    assert counters["verify_not_ready"] == 2


def test_verify_uid_missing_lists_ready_registrations(client):
    seed(client, upsert_uid("s1", (A, True, None)), upsert_uid("s2", (A, True, "a")))

    body = verify(client, A)

    assert body["outcome"] == "uid_missing"
    assert body["registrations"] == [
        {"slice": "s1", "pod_uid": None},
        {"slice": "s2", "pod_uid": "a"},
    ]
    assert client.probe_calls == []


def test_verify_uid_conflict_lists_ready_registrations(client):
    seed(client, upsert_uid("s1", (A, True, "a")), upsert_uid("s2", (A, True, "b")))

    body = verify(client, A)

    assert body["outcome"] == "uid_conflict"
    assert body["registrations"] == [
        {"slice": "s1", "pod_uid": "a"},
        {"slice": "s2", "pod_uid": "b"},
    ]
    assert client.probe_calls == []


def test_verify_probe_failure_is_reported_separately(client):
    seed(client, upsert_uid("s1", (A, True, "a")))
    client.probe_behavior["error"] = UpstreamError("timeout calling http://backend-a:9000/")

    body = verify(client, A)

    assert body["outcome"] == "probe_failed"
    assert "timeout" in body["probe_error"]
    assert body["expected_uid"] == "a"
    assert body["actual_uid"] is None
    assert client.get("/status").json()["counters"]["verify_probe_failed"] == 1


def test_verify_rejects_bad_address(client):
    response = client.get("/verify", params={"address": "ftp://x"})
    assert response.status_code == 422


def test_verify_stale_when_uid_flaps_mid_flight(client, monkeypatch):
    """UID changes and changes back while the probe is in flight: still stale."""
    seed(client, upsert_uid("s1", (A, True, "a")))
    entered, release = gated_probe(client, monkeypatch)
    thread, holder = verify_in_thread(client, A)
    assert entered.wait(5)

    post_events(client, upsert_uid("s1", (A, True, "b")))
    post_events(client, upsert_uid("s1", (A, True, "a")))  # recovers before the answer

    release.set()
    thread.join(5)
    body = holder["response"].json()
    assert body["outcome"] == "stale"
    assert body["stale_reason"] == "uid_changed"
    assert body["expected_uid"] == "a"
    assert body["actual_uid"] == "a"  # probe answer still reported for context
    assert body["generation_end"] > body["generation_start"]


def test_verify_stale_when_registration_lost_mid_flight(client, monkeypatch):
    """Address briefly loses its ready record, then recovers: still stale."""
    seed(client, upsert_uid("s1", (A, True, "a")))
    entered, release = gated_probe(client, monkeypatch)
    thread, holder = verify_in_thread(client, A)
    assert entered.wait(5)

    post_events(client, upsert_uid("s1", (A, False, "a")))
    post_events(client, upsert_uid("s1", (A, True, "a")))

    release.set()
    thread.join(5)
    body = holder["response"].json()
    assert body["outcome"] == "stale"
    assert body["stale_reason"] == "not_ready"


def test_verify_stale_when_table_reset_mid_flight(client, monkeypatch):
    seed(client, upsert_uid("s1", (A, True, "a")))
    entered, release = gated_probe(client, monkeypatch)
    thread, holder = verify_in_thread(client, A)
    assert entered.wait(5)

    client.post("/admin/reset")

    release.set()
    thread.join(5)
    body = holder["response"].json()
    assert body["outcome"] == "stale"
    assert body["stale_reason"] == "not_ready"


def test_verify_ignores_migration_and_other_addresses_mid_flight(client, monkeypatch):
    """Migration + unrelated edits keep the conclusion as long as the address
    keeps a complete, consistent registration for the same uid."""
    seed(client, upsert_uid("s1", (A, True, "a"), (B, True, "b")))
    entered, release = gated_probe(client, monkeypatch)
    thread, holder = verify_in_thread(client, A)
    assert entered.wait(5)

    # A migrates to a new slice with the same uid; B's registration changes.
    post_events(
        client,
        upsert_uid("s1", (B, True, "b2")),
        upsert_uid("s2", (A, True, "a")),
    )

    release.set()
    thread.join(5)
    body = holder["response"].json()
    assert body["outcome"] == "match"
    assert body["expected_uid"] == "a"
    assert body["generation_end"] > body["generation_start"]


def test_verify_stale_via_relist_commit_mid_flight(client, monkeypatch):
    """A committed full re-list is a table update too: watchers evaluate it."""
    seed(client, upsert_uid("s1", (A, True, "a")))
    client.delete(f"/subscription/{active_session(client)}")
    resync_id = client.post("/resync", json={"total_batches": 2}).json()["resync_id"]
    # Batch 0 stages a table without A, but the old table keeps serving.
    client.post(
        f"/resync/{resync_id}/batches",
        json={"batch_index": 0, "slices": [{"name": "n1", "endpoints": [
            {"address": B, "ready": True, "pod_uid": "b"}]}]},
    )

    entered, release = gated_probe(client, monkeypatch)
    thread, holder = verify_in_thread(client, A)
    assert entered.wait(5)

    # The completing batch swaps the whole table; A's registration is gone.
    client.post(f"/resync/{resync_id}/batches", json={"batch_index": 1, "slices": []})

    release.set()
    thread.join(5)
    body = holder["response"].json()
    assert body["outcome"] == "stale"
    assert body["stale_reason"] == "not_ready"


def test_status_shows_pod_uid(client):
    seed(client, upsert_uid("s1", (A, True, "a"), (B, True, None)))

    slices = client.get("/status").json()["slices"]
    assert slices == [
        {
            "name": "s1",
            "endpoints": [
                {"address": A, "ready": True, "pod_uid": "a"},
                {"address": B, "ready": True, "pod_uid": None},
            ],
        }
    ]
