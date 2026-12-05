"""
    The following code is adapted from
    Bhardwaj, Romil, et al. "Cilantro:{Performance-Aware} resource allocation for general objectives via online feedback."
    17th USENIX Symposium on Operating Systems Design and Implementation (OSDI 23). USENIX Association, 2023.
    For more information, visit https://github.com/romilbhardwaj/cilantro.
"""


import time
import re
from asyncio import Queue
from typing import Dict, List, Tuple
from kubernetes import client, config, watch
import logging
import os
import asyncio
from kubernetes.client import ApiException, V1Deployment, V1ContainerImage

from Jingle.utility.events import AppUpdateEvent, EventTypes, AppAddEvent
from Jingle.utility.ha_runtime import require_actuation_leadership

logger = logging.getLogger(__name__)
client.rest.logger.setLevel(logging.WARNING)

LABEL_IS_WORKLOAD = "is_workload"
LABEL_JINGLE_MANAGED = "jingle.io/managed"
LABEL_JINGLE_VALIDATED = "jingle.io/validated"
LABEL_JINGLE_ROLE = "jingle.io/role"

# Monkey patch for https://github.com/kubernetes-client/python/issues/895
def names(self, names):
    self._names = names
V1ContainerImage.names = V1ContainerImage.names.setter(names)

def load_k8s_config():
    if os.getenv('KUBERNETES_SERVICE_HOST'):
        logger.debug('Detected running inside cluster. Using incluster auth.')
        config.load_incluster_config()
    else:
        logger.debug('Using kube auth.')
        config.load_kube_config()


class KubernetesManager():
    def __init__(self,
                 event_queue: Queue,
                 update_loop_sleep_time: float = 1,
                 dry_run: bool = False,
                 namespace: str = None):
        '''

        :param event_queue: Main event queue to populate with new app events
        :param update_loop_sleep_time: Sleep time between state updates
        :param dry_run: bool to set whether to actually execute resource allocations or not. See apply_allocations.
        :param namespace: Kubernetes namespace to operate in
        '''
        self.event_queue = event_queue
        self.update_loop_sleep_time = update_loop_sleep_time
        self.dry_run = dry_run
        self.namespace = namespace or os.getenv("JINGLE_TARGET_NAMESPACE", "default")
        self.worker_selector = os.getenv("JINGLE_WORKER_SELECTOR", "")
        # Keep legacy experiment manifests working by default; Pi/production
        # deployments set this to true and require an explicit ownership label.
        self.require_managed_label = os.getenv("JINGLE_REQUIRE_MANAGED_LABEL", "false").lower() == "true"

        # Load config and create API objects
        load_k8s_config()
        self.coreapi = client.CoreV1Api()
        self.appsapi = client.AppsV1Api()

        # Create state variables and update state
        self.deployments = {}
        self.current_allocation = {}
        self.ready_allocation = {}

        event_loop = asyncio.get_event_loop()
        event_loop.create_task(self.local_state_update_loop())

    def get_pods(self):
        return self.coreapi.list_pod_for_all_namespaces(watch=False)

    def list_pods(self):
        pods = self.get_pods()
        for i in pods.items:
            logger.info("list_pods: %s\t%s\t%s" % (i.status.pod_ip, i.metadata.namespace, i.metadata.name))

    def get_cluster_resources(self,
                              resource_label: str = 'cpu'):
        """Return schedulable capacity from healthy worker nodes.

        The old implementation summed raw node ``capacity`` (including control
        plane and kube-system headroom).  Use allocatable resources and ignore
        nodes that are not Ready.  Selector/validation labels are optional so
        existing paper experiments continue to work, while Pi deployments can
        opt into an explicit worker pool with ``JINGLE_WORKER_SELECTOR``.
        """
        res = 0.0
        nodes = self.coreapi.list_node()
        for n in nodes.items:
            labels = n.metadata.labels or {}
            if labels.get('dedicated') == 'scheduler':
                continue
            if self.worker_selector and not self._matches_selector(labels, self.worker_selector):
                continue
            conditions = n.status.conditions or []
            ready = next((c for c in conditions if c.type == 'Ready'), None)
            if ready is None or ready.status != 'True':
                continue
            allocatable = n.status.allocatable or {}
            quantity = allocatable.get(resource_label)
            if quantity is None:
                continue
            res += self._parse_quantity(quantity, resource_label)
        return res

    @staticmethod
    def _matches_selector(labels, selector):
        """Match the simple key=value selectors used for worker pools."""
        return all(labels.get(part.split('=', 1)[0].strip()) == part.split('=', 1)[1].strip()
                   for part in selector.split(',') if '=' in part)

    @staticmethod
    def _parse_quantity(value, resource_label):
        if resource_label == 'cpu':
            text = str(value)
            return float(text[:-1]) / 1000.0 if text.endswith('m') else float(text)
        text = str(value)
        units = {'Ki': 2**10, 'Mi': 2**20, 'Gi': 2**30, 'Ti': 2**40}
        for suffix, multiplier in units.items():
            if text.endswith(suffix):
                return float(text[:-len(suffix)]) * multiplier
        return float(re.sub(r'[^0-9.eE+-]', '', text))

    def update_local_state(self) -> Tuple[List[V1Deployment], List[V1Deployment]]:
        deps = self.get_deployments()
        # Compute diffs
        added_deployments = [d for dep_name, d in deps.items() if dep_name not in self.deployments.keys()]
        removed_deployments = [d for dep_name, d in self.deployments.items() if dep_name not in deps.keys()]

        # Update state
        self.deployments = deps
        # Compare desired replicas when deciding whether a scale API call is
        # needed; using ready replicas here would repeat the same patch every
        # polling cycle while pods are starting. Keep readiness separately for
        # safety/observability decisions.
        self.current_allocation = {
            d.metadata.name: int((d.spec.replicas or 0)) for d in deps.values()
        }
        self.ready_allocation = {
            d.metadata.name: int((d.status.ready_replicas or 0)) for d in deps.values()
        }

        return added_deployments, removed_deployments

    def get_deployments(self):
        deps = self.appsapi.list_namespaced_deployment(namespace=self.namespace)
        deps = {d.metadata.name: d for d in deps.items if
                (d.metadata.labels or {}).get(LABEL_IS_WORKLOAD,
                                      "false").lower() == "true" and
                (not self.require_managed_label or
                 (d.metadata.labels or {}).get(LABEL_JINGLE_MANAGED, "false").lower() == "true")}
        return deps

    @staticmethod
    def _create_add_event(added_deployment: V1Deployment) -> AppAddEvent:
        def _get_float_or_default(d, key, default):
            try:
                return float(d[key])
            except (TypeError, ValueError, KeyError) as e:
                logger.warning(f"Unable to convert {key} to float or value was not found while parsing k8s labels. Using default {default}. Labels were {d}")
                return default
        timestamp = time.time()
        app_threshold = _get_float_or_default(added_deployment.metadata.labels, "threshold", 1)
        app_weight = _get_float_or_default(added_deployment.metadata.labels, "app_weight", 1)
        app_unit_demand = _get_float_or_default(added_deployment.metadata.labels, "app_unit_demand", 1)
        return AppAddEvent(app_path=added_deployment.metadata.name,
                           app_threshold=app_threshold,
                           app_weight=app_weight,
                           app_unit_demand=app_unit_demand,
                           timestamp=timestamp,
                           event_type=EventTypes.APP_ADDED)

    def _create_events(self,
                      added_deployments: List[V1Deployment],
                      removed_deployments: List[V1Deployment]):
        add_events = []
        for a in added_deployments:
            try:
                e = self._create_add_event(a)
                add_events.append(e)
            except Exception as exp:
                logger.error(f"K8s deployment {a.metadata.name} raised exception when creating AppAddEvent for Jingle. Are all fields correctly added to the k8s labels for this deployment? Error: {exp}. Deployment labels: {a.metadata.labels}.")
                raise exp

        remove_events = []
        timestamp = time.time()
        for r in removed_deployments:
            try:
                e = AppUpdateEvent(r.metadata.name, timestamp, event_type=EventTypes.APP_REMOVED)
                remove_events.append(e)
            except Exception as exp:
                logger.error(
                    f"K8s deployment {r.metadata.name} raised exception when creating AppUpdateEvent(remove) for Jingle. Error: {exp}.")
                raise exp
        app_events = add_events + remove_events
        return app_events

    async def local_state_update_loop(self):
        while True:
            added_deployments, removed_deployments = self.update_local_state()
            app_events = self._create_events(added_deployments, removed_deployments)
            for e in app_events:
                await self.event_queue.put(e)
            await asyncio.sleep(self.update_loop_sleep_time)

    def scale_deployment(self,
                         name: str,
                         replicas: int,
                         ns: str = None):
        """
        Scale a deployment up or down. The `name` is the name of the deployment.
        """
        if ns is None:
            ns = self.namespace
        if not isinstance(replicas, int) or replicas < 0:
            raise ValueError("replicas must be a non-negative integer")
        body = {"spec": {"replicas": replicas}}
        max_attempts = max(1, int(os.getenv("JINGLE_SCALE_MAX_ATTEMPTS", "3")))
        request_timeout = max(
            0.1, float(os.getenv("JINGLE_SCALE_REQUEST_TIMEOUT_SECONDS", "2"))
        )
        for attempt in range(1, max_attempts + 1):
            # Fence every individual write. Leadership can be lost between two
            # targets in a single allocation vector.
            require_actuation_leadership()
            try:
                self.appsapi.patch_namespaced_deployment_scale(
                    name,
                    namespace=ns,
                    body=body,
                    _request_timeout=(request_timeout, request_timeout),
                )
                self.current_allocation[name] = replicas
                return
            except ApiException as e:
                retryable = getattr(e, "status", None) in (409, 429, 500, 502, 503, 504)
                if not retryable or attempt == max_attempts:
                    logger.error("Failed to scale '%s' to %s replicas: %s", name, replicas, e)
                    raise
                delay = min(2.0, 0.2 * (2 ** (attempt - 1)))
                logger.warning(
                    "Retrying scale of '%s' after API status %s (attempt %s/%s)",
                    name, getattr(e, "status", None), attempt, max_attempts,
                )
                time.sleep(delay)

    def apply_allocation(self,
                         resource_allocations: Dict[str, int]):
        '''
        Applies a resource allocation vector to
        :param resource_allocations: Dictionary mapping applications to number of resources.
        :return:
        '''
        if not self.dry_run:
            require_actuation_leadership()
            for dep_name, allocation in resource_allocations.items():
                assert isinstance(allocation, int), \
                    f"Got allocation {allocation} type {type(allocation)}, was expecting int"
                if dep_name not in self.current_allocation:
                    logger.warning("Ignoring allocation for unknown deployment %s", dep_name)
                    continue
                if allocation != self.current_allocation[dep_name]:
                    self.scale_deployment(dep_name, allocation)
        else:
            logger.warning("Running in dry run mode. Not actually setting resource allocations.")


    def get_alloc_granularity(self,
                              resource_label: str = 'cpu'):
        """ Return the granularity of allocation, which is the minimum quantum of resources
            we can allocate for a job.
            Since our scaling mechanism is scaling by controlling the number of replicas, the
            granularity is 1 (fractional replicas don't make sense).
        """
        return 1
