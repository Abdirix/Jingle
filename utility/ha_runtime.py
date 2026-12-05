"""Runtime wrapper that turns the legacy Jingle process into an HA controller."""

from __future__ import annotations

import logging
import os
import signal
import threading
import time

from Jingle.utility.health_server import HealthServer, HealthState
from Jingle.utility.leader_election import LeaderElector


logger = logging.getLogger(__name__)

_health_state = HealthState()
_health_server = None
_elector = None
_pod_labels = None


def _env_bool(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def ha_enabled() -> bool:
    return _env_bool("JINGLE_HA_ENABLED", False)


def actuation_allowed() -> bool:
    if not ha_enabled():
        return True
    return _elector is not None and _elector.is_leader()


class LeadershipLostError(RuntimeError):
    """Raised when a non-leader attempts to mutate workload scale."""


def require_actuation_leadership() -> None:
    if not actuation_allowed():
        raise LeadershipLostError("Jingle is not the current Lease holder; scale write rejected")


class _ActivePodLabel:
    """Publish the elected leader through a label selected by the gRPC Service."""

    def __init__(self, core_api, namespace: str, pod_name: str):
        self.core_api = core_api
        self.namespace = namespace
        self.pod_name = pod_name
        self.label_key = os.getenv("JINGLE_ACTIVE_LABEL", "jingle.io/active")
        self.app_selector = os.getenv("JINGLE_POD_SELECTOR", "app=jingle-autoscaler")
        self.request_timeout = float(os.getenv("JINGLE_API_REQUEST_TIMEOUT_SECONDS", "2"))

    def activate(self):
        pods = self.core_api.list_namespaced_pod(
            namespace=self.namespace,
            label_selector=f"{self.app_selector},{self.label_key}=true",
            _request_timeout=(self.request_timeout, self.request_timeout),
        )
        for pod in pods.items:
            if pod.metadata.name != self.pod_name:
                self._patch(pod.metadata.name, "false")
        self._patch(self.pod_name, "true")

    def deactivate(self):
        self._patch(self.pod_name, "false")

    def _patch(self, pod_name: str, value: str):
        self.core_api.patch_namespaced_pod(
            name=pod_name,
            namespace=self.namespace,
            body={"metadata": {"labels": {self.label_key: value}}},
            _request_timeout=(self.request_timeout, self.request_timeout),
        )


def mark_controller_ready() -> None:
    """Expose the gRPC endpoint after the elected leader finishes initialization."""
    if ha_enabled():
        require_actuation_leadership()
        if _pod_labels is None:
            raise RuntimeError("HA runtime did not initialize Pod label publishing")
        _pod_labels.activate()
        _health_state.update(ready=True, role="leader", reason="controller serving")
    else:
        _health_state.update(ready=True, role="standalone", reason="controller serving")


def _load_kubernetes_clients():
    # Lazy import preserves the existing non-cluster/unit-test behavior.
    from kubernetes import client, config  # pylint: disable=import-outside-toplevel

    if os.getenv("KUBERNETES_SERVICE_HOST"):
        config.load_incluster_config()
    else:
        config.load_kube_config()
    return client.CoordinationV1Api(), client.CoreV1Api()


def _watch_for_leadership_loss(elector: LeaderElector, pod_labels: _ActivePodLabel):
    elector.lost_event.wait()
    _health_state.update(ready=False, role="fenced", reason="leadership lost")
    try:
        pod_labels.deactivate()
    except Exception as exc:  # The API may be exactly what failed.
        logger.warning("Unable to clear active Pod label after leadership loss: %s", exc)
    if _env_bool("JINGLE_EXIT_ON_LEADERSHIP_LOSS", True):
        delay = float(os.getenv("JINGLE_LEADERSHIP_LOSS_EXIT_DELAY", "1"))
        time.sleep(max(0.0, delay))
        os.kill(os.getpid(), signal.SIGTERM)


def run_with_ha(main_func) -> None:
    """Run ``main_func`` only after this Pod becomes the elected leader."""
    global _health_server, _elector, _pod_labels  # pylint: disable=global-statement

    health_port = int(os.getenv("JINGLE_HEALTH_PORT", "8080"))
    _health_server = HealthServer(_health_state, port=health_port)
    _health_server.start()

    def _graceful_shutdown(signum, _frame):
        _health_state.update(ready=False, reason=f"received signal {signum}")
        raise SystemExit(128 + signum)

    signal.signal(signal.SIGTERM, _graceful_shutdown)
    signal.signal(signal.SIGINT, _graceful_shutdown)

    if not ha_enabled():
        _health_state.update(ready=False, role="standalone", reason="controller initializing")
        try:
            main_func()
        finally:
            _health_state.update(ready=False, live=False, reason="controller stopped")
            _health_server.stop()
        return

    namespace = os.getenv("POD_NAMESPACE", "jingle-system")
    pod_name = os.getenv("POD_NAME") or os.getenv("HOSTNAME")
    if not pod_name:
        raise RuntimeError("POD_NAME or HOSTNAME is required when JINGLE_HA_ENABLED=true")

    coordination_api, core_api = _load_kubernetes_clients()
    _pod_labels = _ActivePodLabel(core_api, namespace, pod_name)
    try:
        _pod_labels.deactivate()
    except Exception as exc:
        _health_state.update(
            ready=False,
            role="fenced",
            reason="unable to clear stale active label",
        )
        raise RuntimeError(
            "refusing to join election without clearing the Pod's active label"
        ) from exc

    _elector = LeaderElector(
        coordination_api=coordination_api,
        namespace=namespace,
        lease_name=os.getenv("JINGLE_LEASE_NAME", "jingle-autoscaler-leader"),
        identity=pod_name,
        lease_duration_seconds=int(os.getenv("JINGLE_LEASE_DURATION_SECONDS", "15")),
        renew_deadline_seconds=int(os.getenv("JINGLE_RENEW_DEADLINE_SECONDS", "10")),
        retry_period_seconds=float(os.getenv("JINGLE_RETRY_PERIOD_SECONDS", "2")),
        api_request_timeout_seconds=float(os.getenv("JINGLE_API_REQUEST_TIMEOUT_SECONDS", "2")),
        create_if_missing=_env_bool("JINGLE_CREATE_LEASE", False),
    )
    _health_state.update(ready=True, role="standby", reason="waiting for leader Lease")
    _elector.start()

    try:
        while not _elector.wait_for_leadership(timeout=1):
            if _elector.lost_event.is_set():
                raise LeadershipLostError("leadership was lost before controller initialization")
        _health_state.update(ready=True, role="leader-initializing", reason="Lease acquired")
        watcher = threading.Thread(
            target=_watch_for_leadership_loss,
            args=(_elector, _pod_labels),
            name="jingle-leadership-loss-watch",
            daemon=True,
        )
        watcher.start()
        main_func()
    finally:
        _health_state.update(ready=False, reason="controller shutting down")
        try:
            _pod_labels.deactivate()
        except Exception as exc:
            logger.warning("Unable to clear active Pod label during shutdown: %s", exc)
        _elector.stop(release=True)
        _health_state.update(live=False, role="stopped", reason="controller stopped")
        _health_server.stop()
