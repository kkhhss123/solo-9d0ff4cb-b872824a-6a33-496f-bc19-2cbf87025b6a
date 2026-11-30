"""Service layer: subscription, atomic full re-list and forwarding decisions."""

from __future__ import annotations

import json
import threading
import uuid
from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import UTC, datetime

from .registry import Endpoint, RoundRobin, Slice, Snapshot, build_snapshot
from .schemas import SliceEventIn, SliceIn


def utcnow() -> datetime:
    return datetime.now(UTC)


def iso(value: datetime) -> str:
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


class DrillError(Exception):
    """An expected client-facing error with an HTTP status."""

    status_code = 400
    code = "bad_request"

    def __init__(self, detail: str) -> None:
        super().__init__(detail)
        self.detail = detail


class NotFoundError(DrillError):
    status_code = 404
    code = "not_found"


class ConflictError(DrillError):
    status_code = 409
    code = "conflict"


def _initial_counters() -> dict[str, int]:
    return {
        "forward_ok": 0,
        "forward_upstream_error": 0,
        "forward_no_ready": 0,
        "events_applied": 0,
        "events_rejected": 0,
        "resync_committed": 0,
        "resync_batches_received": 0,
        "resync_aborted": 0,
        "verify_match": 0,
        "verify_mismatch": 0,
        "verify_stale": 0,
        "verify_not_ready": 0,
        "verify_uid_missing": 0,
        "verify_uid_conflict": 0,
        "verify_probe_failed": 0,
    }


@dataclass
class Session:
    id: str
    status: str  # "active" | "disconnected"
    started_at: datetime
    disconnected_at: datetime | None = None
    events_applied: int = 0


@dataclass
class PendingResync:
    id: str
    total_batches: int
    started_at: datetime
    note: str | None = None
    batches: dict[int, list[Slice]] = field(default_factory=dict)

    def missing(self) -> list[int]:
        return [i for i in range(self.total_batches) if i not in self.batches]


@dataclass
class VerifyWatch:
    """One in-flight identity verification.

    Registered when a probe starts and checked against every committed table
    until the probe answer arrives.  The first committed snapshot in which the
    address no longer has a complete, unambiguous registration for the expected
    uid marks the watch stale -- once stale, it stays stale, even if a later
    commit restores the registration.
    """

    token: str
    address: str
    expected_uid: str
    stale_reason: str | None = None
    stale_detail: str | None = None


def _registrations_of(snapshot: Snapshot, address: str) -> tuple[tuple[str, str | None], ...]:
    return snapshot.ready_registrations.get(address, ())


def _eligibility(
    registrations: tuple[tuple[str, str | None], ...],
) -> tuple[str, str | None]:
    """Classify an address's ready registrations.

    Returns ``(outcome, expected_uid)`` where outcome is one of ``eligible``,
    ``not_ready``, ``uid_missing`` or ``uid_conflict``.
    """

    if not registrations:
        return "not_ready", None
    uids = {uid for _, uid in registrations}
    if None in uids:
        return "uid_missing", None
    if len(uids) > 1:
        return "uid_conflict", None
    return "eligible", next(iter(uids))


def _to_slice(doc: SliceIn) -> Slice:
    return Slice(
        name=doc.name,
        endpoints=tuple(
            Endpoint(address=ep.address, ready=ep.ready, pod_uid=ep.pod_uid)
            for ep in doc.endpoints
        ),
    )


class RoutingService:
    """Thread-safe holder of the current slice set and its routing snapshot.

    Reads (``selection`` and ``status``) grab the immutable snapshot under the
    lock and release it; forwarding then runs without holding any lock.  Writes
    build the next snapshot completely before assigning it, so a reader sees
    either the whole old table or the whole new one.
    """

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._slices: dict[str, Slice] = {}
        self._snapshot: Snapshot = build_snapshot([])
        self._generation = 0

        self._sessions: dict[str, Session] = {}
        self._active_session_id: str | None = None
        self._pending: PendingResync | None = None

        self._rr = RoundRobin()
        self._watchers: dict[str, VerifyWatch] = {}
        self._counters: Counter[str] = Counter(_initial_counters())
        self._selections: Counter[str] = Counter()
        self._events: deque[dict] = deque(maxlen=100)
        self._event_seq = 0

    # ------------------------------------------------------------------ log

    def _log(self, kind: str, detail: str, *, generation: int | None = None) -> None:
        self._event_seq += 1
        self._events.appendleft(
            {
                "seq": self._event_seq,
                "at": iso(utcnow()),
                "kind": kind,
                "detail": detail,
                "generation": self._generation if generation is None else generation,
            }
        )

    # -------------------------------------------------------------- reads

    @property
    def generation(self) -> int:
        with self._lock:
            return self._generation

    def _snapshot(self) -> Snapshot:
        with self._lock:
            return self._snapshot

    # -------------------------------------------------------- subscription

    def start_subscription(self) -> Session:
        with self._lock:
            if self._pending is not None:
                raise ConflictError(
                    "a full re-list is pending; submit or abort it before starting a subscription"
                )
            if self._active_session_id is not None:
                raise ConflictError("a subscription is already active; disconnect it first")
            session = Session(id=str(uuid.uuid4()), status="active", started_at=utcnow())
            self._sessions[session.id] = session
            self._active_session_id = session.id
            self._log("subscription_started", f"session {session.id} started")
            return session

    def _get_session(self, session_id: str) -> Session:
        session = self._sessions.get(session_id)
        if session is None:
            raise NotFoundError(f"unknown subscription {session_id}")
        return session

    def apply_events(self, session_id: str, events: list[SliceEventIn]) -> dict:
        with self._lock:
            session = self._get_session(session_id)
            if session.status != "active" or self._active_session_id != session_id:
                self._counters["events_rejected"] += 1
                self._log(
                    "event_rejected",
                    f"session {session_id} is disconnected; late events ignored",
                )
                raise ConflictError("subscription is disconnected; late events are ignored")
            if self._pending is not None:
                self._counters["events_rejected"] += 1
                self._log(
                    "event_rejected",
                    "incremental event arrived while a full re-list is pending",
                )
                raise ConflictError(
                    "a full re-list is pending; incremental events are not accepted"
                )

            staged = dict(self._slices)
            for event in events:
                if event.kind == "upsert":
                    slice_doc = _to_slice(SliceIn(name=event.slice_name, endpoints=event.endpoints))
                    staged[event.slice_name] = slice_doc
                    detail = f"upsert {event.slice_name}: {len(slice_doc.endpoints)} endpoint(s)"
                else:
                    staged.pop(event.slice_name, None)
                    detail = f"delete {event.slice_name}"
                session.events_applied += 1
                self._counters["events_applied"] += 1
                self._log("event_applied", detail)

            changed = staged != self._slices
            if changed:
                snapshot = build_snapshot(staged.values())
                self._slices = staged
                self._snapshot = snapshot
                self._generation += 1
                self._check_watchers_locked()
                # The log entry above used the pre-commit generation; this one
                # records the commit itself.
                self._log(
                    "table_committed",
                    f"incremental event batch committed "
                    f"({len(snapshot.ready_addresses)} ready address(es))",
                )

            return {
                "session_id": session.id,
                "applied": len(events),
                "generation": self._generation,
                "ready_addresses": list(self._snapshot.ready_addresses),
            }

    def disconnect(self, session_id: str) -> dict:
        with self._lock:
            session = self._get_session(session_id)
            if session.status == "active":
                session.status = "disconnected"
                session.disconnected_at = utcnow()
                if self._active_session_id == session_id:
                    self._active_session_id = None
                self._log(
                    "subscription_disconnected",
                    f"session {session_id} disconnected; table left unchanged",
                )
            return {
                "session_id": session.id,
                "status": "disconnected",
                "generation": self._generation,
            }

    # --------------------------------------------------------------- resync

    def start_resync(self, total_batches: int, note: str | None) -> dict:
        with self._lock:
            if self._active_session_id is not None:
                raise ConflictError("disconnect the active subscription before a full re-list")
            if self._pending is not None:
                raise ConflictError(
                    f"re-list {self._pending.id} is already pending; finish or abort it"
                )
            pending = PendingResync(
                id=str(uuid.uuid4()),
                total_batches=total_batches,
                started_at=utcnow(),
                note=note,
            )
            self._pending = pending
            self._log(
                "resync_started",
                f"re-list {pending.id} started with {total_batches} batch(es); "
                "forwarding keeps the current table",
            )
            return {
                "resync_id": pending.id,
                "total_batches": pending.total_batches,
                "received_batches": 0,
                "generation": self._generation,
            }

    def _get_pending(self, resync_id: str) -> PendingResync:
        if self._pending is None or self._pending.id != resync_id:
            raise NotFoundError(f"unknown pending re-list {resync_id}")
        return self._pending

    def submit_batch(self, resync_id: str, batch_index: int, slices: list[SliceIn]) -> dict:
        with self._lock:
            pending = self._get_pending(resync_id)
            if not 0 <= batch_index < pending.total_batches:
                raise DrillError(f"batch_index must be between 0 and {pending.total_batches - 1}")

            incoming_names = {doc.name for doc in slices}
            for index, other in pending.batches.items():
                if index == batch_index:
                    continue
                clash = incoming_names & {doc.name for doc in other}
                if clash:
                    raise ConflictError(
                        "slice(s) already staged in another batch: " + ", ".join(sorted(clash))
                    )

            pending.batches[batch_index] = [_to_slice(doc) for doc in slices]
            self._counters["resync_batches_received"] += 1
            self._log(
                "resync_batch_received",
                f"re-list {pending.id} batch {batch_index} "
                f"({len(slices)} slice(s)); table unchanged",
            )

            missing = pending.missing()
            complete = not missing
            if complete:
                merged: dict[str, Slice] = {}
                for index in range(pending.total_batches):
                    for slice_doc in pending.batches[index]:
                        merged[slice_doc.name] = slice_doc
                snapshot = build_snapshot(merged.values())
                # Single atomic swap: readers see old or new, never a mix.
                self._slices = merged
                self._snapshot = snapshot
                self._generation += 1
                self._check_watchers_locked()
                self._pending = None
                self._counters["resync_committed"] += 1
                self._log(
                    "resync_committed",
                    f"re-list {pending.id} complete; table swapped "
                    f"({len(snapshot.ready_addresses)} ready address(es))",
                )

            return {
                "resync_id": pending.id,
                "received_batches": len(pending.batches),
                "total_batches": pending.total_batches,
                "missing_batches": missing,
                "complete": complete,
                "generation": self._generation,
                "ready_addresses": list(self._snapshot.ready_addresses),
            }

    def abort_resync(self, resync_id: str) -> dict:
        with self._lock:
            pending = self._get_pending(resync_id)
            self._pending = None
            self._counters["resync_aborted"] += 1
            self._log(
                "resync_aborted",
                f"re-list {pending.id} aborted; table left unchanged",
            )
            return {
                "resync_id": pending.id,
                "status": "aborted",
                "generation": self._generation,
            }

    # ------------------------------------------------------------ selection

    def select(self) -> dict | None:
        """Pick the next ready address, counting each address once per rotation."""
        with self._lock:
            snapshot = self._snapshot
            picked = self._rr.next(snapshot.ready_addresses)
            if picked is None:
                self._counters["forward_no_ready"] += 1
                return None
            address, index = picked
            self._selections[address] += 1
            return {
                "address": address,
                "index": index,
                "generation": self._generation,
            }

    def record_forward_ok(self) -> None:
        with self._lock:
            self._counters["forward_ok"] += 1

    def record_forward_upstream_error(self) -> None:
        with self._lock:
            self._counters["forward_upstream_error"] += 1

    # ---------------------------------------------------------- verification

    def begin_verification(self, address: str) -> dict:
        """Check the address's registration and, if eligible, arm a watcher.

        The watcher is evaluated against every committed table until
        ``end_verification`` is called, so a probe that is in flight while the
        table changes still concludes correctly: unaffected as long as the
        address keeps a complete, unambiguous registration for the same uid,
        stale the moment that stops being true (even if it later recovers).
        """

        with self._lock:
            registrations = _registrations_of(self._snapshot, address)
            outcome, expected_uid = _eligibility(registrations)
            view = [{"slice": name, "pod_uid": uid} for name, uid in registrations]
            result = {
                "registrations": view,
                "generation": self._generation,
            }
            if outcome != "eligible":
                self._counters[f"verify_{outcome}"] += 1
                self._log(
                    "verify_rejected",
                    f"{address}: {outcome}; no probe sent",
                )
                return {**result, "eligible": False, "outcome": outcome}

            token = uuid.uuid4().hex
            self._watchers[token] = VerifyWatch(
                token=token, address=address, expected_uid=expected_uid
            )
            self._log(
                "verify_started",
                f"{address}: probing with expected uid {expected_uid}",
            )
            return {
                **result,
                "eligible": True,
                "token": token,
                "expected_uid": expected_uid,
            }

    def end_verification(self, token: str) -> dict:
        """Disarm the watcher and report whether the table stayed eligible."""

        with self._lock:
            watch = self._watchers.pop(token, None)
            if watch is None:  # pragma: no cover - defensive
                return {"stale_reason": None, "stale_detail": None, "generation": self._generation}
            return {
                "stale_reason": watch.stale_reason,
                "stale_detail": watch.stale_detail,
                "generation": self._generation,
            }

    def record_verify_outcome(self, outcome: str) -> None:
        with self._lock:
            self._counters[f"verify_{outcome}"] += 1
            self._log("verify_completed", f"outcome={outcome}")

    def _check_watchers_locked(self) -> None:
        """Evaluate armed watchers against the just-committed table.

        Must be called with the lock held, right after a new snapshot and
        generation are installed.
        """

        if not self._watchers:
            return
        for watch in self._watchers.values():
            if watch.stale_reason is not None:
                continue  # first disqualification sticks
            registrations = _registrations_of(self._snapshot, watch.address)
            outcome, uid = _eligibility(registrations)
            if outcome == "eligible" and uid == watch.expected_uid:
                continue
            if outcome == "eligible":
                watch.stale_reason = "uid_changed"
                watch.stale_detail = (
                    f"generation {self._generation}: registered uid for {watch.address} "
                    f"changed from {watch.expected_uid} to {uid}"
                )
            else:
                watch.stale_reason = outcome
                watch.stale_detail = (
                    f"generation {self._generation}: {watch.address} became {outcome} "
                    f"(registrations: {registrations!r})"
                )
            self._log("verify_stale", watch.stale_detail)

    # --------------------------------------------------------------- admin

    def seed(self, slices: list[SliceIn], source: str) -> None:
        with self._lock:
            if not slices:
                return
            merged = {doc.name: _to_slice(doc) for doc in slices}
            self._slices = merged
            self._snapshot = build_snapshot(merged.values())
            self._generation += 1
            self._check_watchers_locked()
            self._log(
                "table_seeded",
                f"{source} seeded {len(merged)} slice(s)",
            )

    def reset(self) -> dict:
        with self._lock:
            self._slices = {}
            self._snapshot = build_snapshot([])
            self._generation += 1
            self._check_watchers_locked()
            self._sessions.clear()
            self._active_session_id = None
            self._pending = None
            self._rr = RoundRobin()
            self._selections.clear()
            self._counters.clear()
            self._counters.update(_initial_counters())
            self._log("admin_reset", "state cleared")
            return {
                "generation": self._generation,
                "ready_addresses": [],
            }

    # -------------------------------------------------------------- status

    def status(self) -> dict:
        with self._lock:
            snapshot = self._snapshot
            session = (
                self._sessions.get(self._active_session_id)
                if self._active_session_id is not None
                else None
            )
            pending = self._pending
            slices = []
            for name in sorted(self._slices):
                doc = self._slices[name]
                slices.append(
                    {
                        "name": doc.name,
                        "endpoints": [
                            {"address": ep.address, "ready": ep.ready, "pod_uid": ep.pod_uid}
                            for ep in doc.endpoints
                        ],
                    }
                )
            return {
                "generation": self._generation,
                "ready_addresses": list(snapshot.ready_addresses),
                "address_sources": {addr: list(names) for addr, names in snapshot.sources.items()},
                "slices": slices,
                "active_subscription": (
                    {
                        "session_id": session.id,
                        "status": session.status,
                        "started_at": iso(session.started_at),
                        "disconnected_at": (
                            iso(session.disconnected_at) if session.disconnected_at else None
                        ),
                        "events_applied": session.events_applied,
                    }
                    if session is not None
                    else None
                ),
                "pending_resync": (
                    {
                        "resync_id": pending.id,
                        "total_batches": pending.total_batches,
                        "received_batches": sorted(pending.batches),
                        "missing_batches": pending.missing(),
                        "staged_slices": sum(len(v) for v in pending.batches.values()),
                        "started_at": iso(pending.started_at),
                        "note": pending.note,
                    }
                    if pending is not None
                    else None
                ),
                "counters": dict(self._counters),
                "selections": dict(self._selections),
                "round_robin_cursor": self._rr.cursor,
                "recent_events": list(self._events),
            }


def parse_initial_slices(raw: str) -> list[SliceIn]:
    """Parse DRILL_INITIAL_SLICES for seeding (used by compose and local drills)."""

    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise ValueError(f"DRILL_INITIAL_SLICES is not valid JSON: {exc}") from exc
    if not isinstance(payload, list):
        raise ValueError("DRILL_INITIAL_SLICES must be a JSON array of slices")
    return [SliceIn.model_validate(item) for item in payload]
