"""Lease-based leader election for the Jingle autoscaler.

The implementation deliberately depends only on the public methods exposed by
``CoordinationV1Api``.  Keeping Kubernetes imports out of this module makes the
election algorithm unit-testable without a live cluster.
"""

from __future__ import annotations

import logging
import threading
import time
from datetime import datetime, timezone
from typing import Any, Callable, Optional


logger = logging.getLogger(__name__)


def _field(value: Any, *path: str, default=None):
    """Read a nested field from Kubernetes model objects or dictionaries."""
    current = value
    for name in path:
        if current is None:
            return default
        if isinstance(current, dict):
            current = current.get(name, default)
        else:
            current = getattr(current, name, default)
    return current


def _api_status(exc: Exception) -> Optional[int]:
    status = getattr(exc, "status", None)
    try:
        return int(status) if status is not None else None
    except (TypeError, ValueError):
        return None


def _as_utc(value: Any) -> Optional[datetime]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
        except ValueError:
            return None
    return None


class LeaderElector:
    """Coordinate one active controller using a ``coordination.k8s.io/v1`` Lease."""

    def __init__(
        self,
        coordination_api,
        namespace: str,
        lease_name: str,
        identity: str,
        lease_duration_seconds: int = 15,
        renew_deadline_seconds: int = 10,
        retry_period_seconds: float = 2.0,
        api_request_timeout_seconds: float = 2.0,
        create_if_missing: bool = False,
        on_started_leading: Optional[Callable[[], None]] = None,
        on_stopped_leading: Optional[Callable[[], None]] = None,
        clock: Callable[[], float] = time.monotonic,
        utcnow: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    ):
        if not identity:
            raise ValueError("leader identity must not be empty")
        if not 0 < renew_deadline_seconds < lease_duration_seconds:
            raise ValueError("renew deadline must be positive and shorter than lease duration")
        if retry_period_seconds <= 0 or retry_period_seconds >= renew_deadline_seconds:
            raise ValueError("retry period must be positive and shorter than renew deadline")
        if api_request_timeout_seconds <= 0 or api_request_timeout_seconds >= renew_deadline_seconds:
            raise ValueError("API request timeout must be positive and shorter than renew deadline")
        if (2 * api_request_timeout_seconds) + retry_period_seconds >= renew_deadline_seconds:
            raise ValueError(
                "two API timeout phases plus retry period must fit inside renew deadline"
            )

        self.api = coordination_api
        self.namespace = namespace
        self.lease_name = lease_name
        self.identity = identity
        self.lease_duration_seconds = int(lease_duration_seconds)
        self.renew_deadline_seconds = float(renew_deadline_seconds)
        self.retry_period_seconds = float(retry_period_seconds)
        self.api_request_timeout_seconds = float(api_request_timeout_seconds)
        self.create_if_missing = create_if_missing
        self.on_started_leading = on_started_leading
        self.on_stopped_leading = on_stopped_leading
        self._clock = clock
        self._utcnow = utcnow

        self._leader = threading.Event()
        self._lost = threading.Event()
        self._stop = threading.Event()
        self._thread = None
        self._last_renewal = None
        self._last_error = None
        self._state_lock = threading.Lock()

    @property
    def lost_event(self) -> threading.Event:
        return self._lost

    @property
    def last_error(self) -> Optional[Exception]:
        with self._state_lock:
            return self._last_error

    def is_leader(self) -> bool:
        return self._leader.is_set() and not self._lost.is_set()

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._election_loop,
            name="jingle-leader-election",
            daemon=True,
        )
        self._thread.start()

    def wait_for_leadership(self, timeout: Optional[float] = None) -> bool:
        return self._leader.wait(timeout) and self.is_leader()

    def stop(self, release: bool = True) -> None:
        self._stop.set()
        if self._thread and self._thread.is_alive() and self._thread is not threading.current_thread():
            self._thread.join(timeout=max(1.0, self.retry_period_seconds * 2))
        if release and self.is_leader():
            self._release()
        self._leader.clear()

    def run_once(self) -> bool:
        """Attempt one acquire/renew operation; exposed for deterministic tests."""
        now = self._utcnow()
        try:
            lease = self.api.read_namespaced_lease(
                name=self.lease_name,
                namespace=self.namespace,
                _request_timeout=self._request_timeout,
            )
        except Exception as exc:  # Kubernetes clients expose status on ApiException.
            if _api_status(exc) == 404 and self.create_if_missing:
                return self._create_lease(now)
            self._record_error(exc)
            logger.warning("Unable to read leader Lease %s/%s: %s", self.namespace, self.lease_name, exc)
            return False

        holder = _field(lease, "spec", "holder_identity")
        if holder is None:
            holder = _field(lease, "spec", "holderIdentity")
        expired = self._lease_expired(lease, now)
        if holder and holder != self.identity and not expired:
            if self._leader.is_set():
                self._lose_leadership("Lease is now held by another controller")
            return False

        resource_version = _field(lease, "metadata", "resource_version")
        if resource_version is None:
            resource_version = _field(lease, "metadata", "resourceVersion")
        previous_transitions = _field(lease, "spec", "lease_transitions")
        if previous_transitions is None:
            previous_transitions = _field(lease, "spec", "leaseTransitions", default=0)
        previous_transitions = int(previous_transitions or 0)
        acquiring = holder != self.identity
        acquire_time = _field(lease, "spec", "acquire_time")
        if acquire_time is None:
            acquire_time = _field(lease, "spec", "acquireTime")

        body = self._lease_body(
            now=now,
            resource_version=resource_version,
            acquire_time=now if acquiring or not acquire_time else acquire_time,
            transitions=previous_transitions + (1 if acquiring else 0),
            holder=self.identity,
        )
        try:
            self.api.replace_namespaced_lease(
                name=self.lease_name,
                namespace=self.namespace,
                body=body,
                _request_timeout=self._request_timeout,
            )
        except Exception as exc:
            self._record_error(exc)
            if _api_status(exc) not in (409, 429):
                logger.warning("Unable to acquire or renew leader Lease: %s", exc)
            return False

        self._record_success()
        if not self._leader.is_set():
            self._leader.set()
            logger.info("Acquired Jingle leader Lease as %s", self.identity)
            if self.on_started_leading:
                self.on_started_leading()
        return True

    def _election_loop(self) -> None:
        while not self._stop.is_set():
            success = self.run_once()
            if self._leader.is_set() and not success:
                with self._state_lock:
                    last_renewal = self._last_renewal
                if last_renewal is None or self._clock() - last_renewal >= self.renew_deadline_seconds:
                    self._lose_leadership("Lease renewal deadline exceeded")
            self._stop.wait(self.retry_period_seconds)

    def _record_success(self) -> None:
        with self._state_lock:
            self._last_renewal = self._clock()
            self._last_error = None

    def _record_error(self, exc: Exception) -> None:
        with self._state_lock:
            self._last_error = exc

    def _lose_leadership(self, reason: str) -> None:
        if not self._leader.is_set():
            return
        logger.error("Jingle leadership lost: %s", reason)
        self._leader.clear()
        self._lost.set()
        if self.on_stopped_leading:
            self.on_stopped_leading()

    def _lease_expired(self, lease: Any, now: datetime) -> bool:
        renew_time = _field(lease, "spec", "renew_time")
        if renew_time is None:
            renew_time = _field(lease, "spec", "renewTime")
        if renew_time is None:
            renew_time = _field(lease, "spec", "acquire_time")
        if renew_time is None:
            renew_time = _field(lease, "spec", "acquireTime")
        renewed = _as_utc(renew_time)
        duration = _field(lease, "spec", "lease_duration_seconds")
        if duration is None:
            duration = _field(lease, "spec", "leaseDurationSeconds", default=self.lease_duration_seconds)
        if renewed is None:
            return True
        return (now - renewed).total_seconds() >= int(duration or self.lease_duration_seconds)

    def _create_lease(self, now: datetime) -> bool:
        body = self._lease_body(now, None, now, 0, self.identity)
        try:
            self.api.create_namespaced_lease(
                namespace=self.namespace,
                body=body,
                _request_timeout=self._request_timeout,
            )
        except Exception as exc:
            self._record_error(exc)
            return False
        self._record_success()
        self._leader.set()
        if self.on_started_leading:
            self.on_started_leading()
        return True

    def _release(self) -> None:
        try:
            lease = self.api.read_namespaced_lease(
                name=self.lease_name,
                namespace=self.namespace,
                _request_timeout=self._request_timeout,
            )
            holder = _field(lease, "spec", "holder_identity")
            if holder is None:
                holder = _field(lease, "spec", "holderIdentity")
            if holder != self.identity:
                return
            resource_version = _field(lease, "metadata", "resource_version")
            if resource_version is None:
                resource_version = _field(lease, "metadata", "resourceVersion")
            transitions = _field(lease, "spec", "lease_transitions")
            if transitions is None:
                transitions = _field(lease, "spec", "leaseTransitions", default=0)
            now = self._utcnow()
            body = self._lease_body(now, resource_version, now, int(transitions or 0), "")
            self.api.replace_namespaced_lease(
                name=self.lease_name,
                namespace=self.namespace,
                body=body,
                _request_timeout=self._request_timeout,
            )
        except Exception as exc:
            logger.warning("Unable to release leader Lease during shutdown: %s", exc)

    @property
    def _request_timeout(self):
        return (self.api_request_timeout_seconds, self.api_request_timeout_seconds)

    def _lease_body(
        self,
        now: datetime,
        resource_version: Optional[str],
        acquire_time: Any,
        transitions: int,
        holder: str,
    ) -> dict:
        metadata = {"name": self.lease_name, "namespace": self.namespace}
        if resource_version:
            metadata["resourceVersion"] = resource_version
        return {
            "apiVersion": "coordination.k8s.io/v1",
            "kind": "Lease",
            "metadata": metadata,
            "spec": {
                "holderIdentity": holder,
                "leaseDurationSeconds": self.lease_duration_seconds,
                "acquireTime": acquire_time,
                "renewTime": now,
                "leaseTransitions": transitions,
            },
        }
