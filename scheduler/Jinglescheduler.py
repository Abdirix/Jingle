"""
    Harness for processing events provided by an event queue.

    The following code is adapted from
    Bhardwaj, Romil, et al. "Cilantro:{Performance-Aware} resource allocation for general objectives via online feedback."
    17th USENIX Symposium on Operating Systems Design and Implementation (OSDI 23). USENIX Association, 2023.
    For more information, visit https://github.com/romilbhardwaj/cilantro.
"""

import asyncio
from collections import deque
import logging
import math
import os
import time
from typing import Union

from Jingle.scheduler.allocation_policies.base_policy import BasePolicy
from Jingle.scheduler.core.performance_recorder import PerformanceRecorderBank
from Jingle.scheduler.logger.data_logger import DataLogger
from Jingle.scheduler.logger.data_logger_bank import DataLoggerBank
from Jingle.scheduler.performance_learners.base_learner import BaseLearner
from Jingle.scheduler.performance_learners.ibtree import IntervalBinaryTree
from Jingle.scheduler.performance_learners.learner_bank import LearnerBank
from Jingle.scheduler.workload_learners.base_load_learner import TSBaseLearner
from Jingle.scheduler.workload_learners.workload_learner_bank import TSForecasterBank
from Jingle.utility.events import AllocExpirationEvent, AppAddEvent, AppUpdateEvent, BaseEvent, \
    EventTypes, UtilityUpdateEvent
from Jingle.utility.hierarchy_env import TreeEnvironment
from Jingle.utility.kube_manager import KubernetesManager
from Jingle.utility.checkpoint import CheckpointStore

logger = logging.getLogger(__name__)

DEFAULT_LEARNER_THREADS = 10
DATALOGGER_FIELDS = ['load', 'alloc', 'reward', 'sigma', 'event_start_time', 'event_end_time']
LIP_CONST = 1

# Set debug flag if environment variable is set
PERF_DEBUG = True if 'Jingle_PERF_DEBUG' in os.environ else False

class JingleScheduler:
    """ main scheduler. """

    def __init__(self,
                 event_queue: asyncio.Queue,
                 framework_manager: KubernetesManager,
                 event_logger: object,
                 env: object = None,
                 policy: BasePolicy = None,
                 data_logger_bank: object = None,
                 learner_bank: object = None,
                 load_forecaster_bank: object = None,
                 add_learners_if_not_given: bool = False,
                 performance_recorder_bank: object = None,
                 learner_datapoll_frequency: float = 1):
        """
        Main Jingle scheduler class. Responsible for processing events in the provided event queue
        The Jingle scheduler also reads the environment (kubernetes) and creates
        the env and policy objects in the __init__ function.
        :param event_queue: Main event queue
        :param event_logger: Event logger used for debug and storing events in the system.
        :param policy: Policy object
        :param framework_manager: Framework manager (k8s)
        :param learner_datapoll_frequency: How frequently (in seconds) data is polled by TSLearner
               and BaseLearner.
        """
        # Scheduler objects
        self.event_queue = event_queue
        self.event_logger = event_logger
        self.framework_manager = framework_manager
        # Other parameters
        self.total_res = self.framework_manager.get_cluster_resources()
        self.alloc_granularity = self.framework_manager.get_alloc_granularity()
        # Get asyncio loop
        self.aioloop = asyncio.get_event_loop()
        # Init env and policy
        self.env = env if env else self._get_init_env()
        self.policy = policy
        self.data_logger_bank = data_logger_bank if data_logger_bank else DataLoggerBank()
        self.learner_bank = learner_bank if learner_bank else LearnerBank()
        self.load_forecaster_bank = load_forecaster_bank if load_forecaster_bank \
                                    else TSForecasterBank()
        self.performance_recorder_bank = \
            performance_recorder_bank if performance_recorder_bank else \
            PerformanceRecorderBank(resource_quantity=self.total_res,
                                    alloc_granularity=self.alloc_granularity)
        self.learner_datapoll_frequency = learner_datapoll_frequency
        self.add_learners_if_not_given = add_learners_if_not_given
        self.checkpoint_store = CheckpointStore.from_environment()
        self.checkpoint_events = deque(
            maxlen=int(os.getenv("JINGLE_CHECKPOINT_MAX_EVENTS", "200"))
        )
        self.checkpoint_interval = float(
            os.getenv("JINGLE_CHECKPOINT_INTERVAL_SECONDS", "30")
        )
        self._last_checkpoint_time = 0.0
        self._recovery_allocation = None
        self._recovery_rounds_remaining = 0
        self._recover_from_live_allocation = False
        if self.checkpoint_store:
            self._restore_checkpoint()

    @classmethod
    def _get_init_env(cls):
        """ Obtain initial environment. """
        env = TreeEnvironment(None, 1)
        return env

    def process_event(self, event: BaseEvent):
        '''
        Sends an event to the appropriate processor.
        :param event:
        :return:
        '''
        if event.event_type == EventTypes.UTILITY_UPDATE:
            assert isinstance(event, UtilityUpdateEvent)
            self.processor_utility_event(event)
        elif event.event_type == EventTypes.APP_ADDED:
            assert isinstance(event, AppAddEvent)
            self.processor_app_add_event(event)
        elif event.event_type == EventTypes.APP_REMOVED:
            assert isinstance(event, AppUpdateEvent)
            self.processor_app_remove_event(event)
        elif event.event_type == EventTypes.ALLOC_TIMEOUT:
            assert isinstance(event, AllocExpirationEvent)
            self.processor_alloc_expiration_event(event)
        else:
            raise NotImplementedError(f"Event type {event.event_type} is not supported.")


    def processor_alloc_expiration_event(self, event: AllocExpirationEvent):
        """ Process an allocation expiration event. """
        # 1) Invoke policy to get resource allocation
        start_time = time.time()
        self._refresh_cluster_resources()
        if self._recover_from_live_allocation and self.framework_manager.current_allocation:
            self._recovery_allocation = {
                str(name): int(replicas)
                for name, replicas in self.framework_manager.current_allocation.items()
            }
            self._recovery_rounds_remaining = max(
                1, int(os.getenv("JINGLE_RECOVERY_WARMUP_ROUNDS", "1"))
            )
            self._recover_from_live_allocation = False
            logger.warning(
                "Checkpoint unavailable: preserving live Kubernetes allocation during warm-up: %s",
                self._recovery_allocation,
            )
        if self._recovery_rounds_remaining > 0 and self._recovery_allocation:
            new_allocation = dict(self._recovery_allocation)
            self._recovery_rounds_remaining -= 1
            logger.warning(
                "Recovery warm-up: holding checkpoint allocation for %d more round(s): %s",
                self._recovery_rounds_remaining,
                new_allocation,
            )
        else:
            new_allocation = self.policy.get_resource_allocation()  # dict {app_path: allocation}
        total_time = time.time() - start_time
        logger.debug("Received new allocation from policy - %s", str(new_allocation))
        if PERF_DEBUG:
            logger.debug("Time taken to compute allocation - {:.4f}".format(total_time))
            # Append to time taken to file
            with open('./Jingle_perf.txt', 'a') as f:
                f.write(f'{len(self.env.leaf_nodes)},{str(total_time)}\n')
        # 2) Execute resource allocation
        self.framework_manager.apply_allocation(new_allocation)
        logger.debug("Executed resource allocation from framework manager.")
        self._maybe_checkpoint(force=True)
        # 3) Inform the event source.
        event.inform_event_source_of_allocation()

    def _refresh_cluster_resources(self):
        """Refresh policy capacity so worker-node joins and failures are observed."""
        try:
            resource_quantity = self.framework_manager.get_cluster_resources()
        except Exception as exc:
            logger.warning(
                "Unable to refresh worker capacity; keeping last known value %s: %s",
                self.total_res,
                exc,
            )
            return
        if resource_quantity <= 0:
            logger.error(
                "No Ready worker capacity detected; keeping last known value %s",
                self.total_res,
            )
            return
        if resource_quantity == self.total_res:
            return

        previous = self.total_res
        self.total_res = resource_quantity
        self.policy.resource_quantity = resource_quantity
        granularity = getattr(self.policy, "alloc_granularity", None)
        self.policy.num_alloc_quanta = (
            int(math.floor(resource_quantity / granularity)) if granularity else None
        )
        self.performance_recorder_bank.resource_quantity = resource_quantity
        logger.warning(
            "Ready worker capacity changed from %s to %s; policy budget refreshed",
            previous,
            resource_quantity,
        )


    def processor_app_add_event(self, event: AppAddEvent):
        """ Process an add app event. """
        # On app add, we need to create new learners, update env and ....
        self._add_app_to_env(event.app_path, event.app_threshold, event.app_weight,
                             event.app_unit_demand)

    def _add_app_to_env(self, app_path, app_threshold, app_weight, app_unit_demand):
        """ Add app to the environment. """
        # Performs all operations required by MMFL structures (env, policy, learner bank) on app add
        # Create leaf node in env
        try:
            node_added_to_tree = self.env.add_nodes_to_tree_from_path(
                app_path, app_weight, app_threshold, leaf_unit_demand=app_unit_demand,
                last_node_is_a_leaf_node=True, update_tree_at_end=True)
        except KeyError as e:
            logger.error(f"CRITICAL: App {app_path} failed to add to tree. Not retrying. f{str(e)}")
        leaf_entitlements = self.env.get_entitlements()

        # Create datalogger ------------------------------------------------------------------
        if not (self.data_logger_bank.tag_exists(app_path)):
            logger.info('Adding %s to data logger bank in JingleScheduler.', app_path)
            data_logger = DataLogger(app_path, DATALOGGER_FIELDS,
                                           index_fld='event_start_time')
            self.data_logger_bank.register(app_path, data_logger)
        else:
            data_logger = self.data_logger_bank.get(app_path)
        # Create the load forecaster, register it and initialize ------------------------------
        if self.add_learners_if_not_given and \
            not (self.load_forecaster_bank.tag_exists(app_path)):
            logger.info('Adding %s to load forecaster bank in JingleScheduler.', app_path)
            load_forecaster = TSBaseLearner(
                app_id=app_path, data_logger=data_logger,
                model='arima-default',
                field_to_forecast='load')
            self.load_forecaster_bank.register(app_path, load_forecaster)
            load_forecaster.initialise()
        # Create model and learner ------------------------------------------------------------
        if self.add_learners_if_not_given and \
            not (self.learner_bank.tag_exists(app_path)):
            logger.info('Adding %s to learner bank in JingleScheduler.', app_path)
            model = IntervalBinaryTree(app_path, int_lb=0, int_ub=self.total_res,
                                       lip_const=LIP_CONST)
            learner = BaseLearner(app_id=app_path, data_logger=data_logger, model=model)
            self.learner_bank.register(app_path, learner)
            learner.initialise()
        # If node was added to tree, change all entitlements ----------------------------------
        if node_added_to_tree:
            for tag, performance_recorder in self.performance_recorder_bank.enumerate():
                performance_recorder.set_entitlement(leaf_entitlements[tag])

    def processor_app_remove_event(self, event: AppUpdateEvent):
        """ App remove event. """
        # On app add, we need to remove learners, update policy and ....
        raise NotImplementedError

    def processor_utility_event(self, event: UtilityUpdateEvent, record_checkpoint: bool = True):
        """ Process utility event. """
        # 1a) Log utility updates. Get the appropriate data logger and update.
        # logger.info("--------- tag is ----------- " + event.app_path)
        data_logger = self.data_logger_bank.get(tag=event.app_path)
        data_logger.log_event(event.__dict__())
        if record_checkpoint:
            checkpoint_event = {"app_path": event.app_path}
            checkpoint_event.update(event.__dict__())
            self.checkpoint_events.append(checkpoint_event)
            self._maybe_checkpoint()
        # Note that learners pull from the data logger in a separate thread,
        # so no learning work needs to be done here.

    async def scheduler_loop(self):
        '''
        :param event_generators:
        :return:
        '''
        while True:
            logger.debug("Waiting for event.")

            # Fetch event
            event = await self.event_queue.get()
            logger.debug(str(event))
            self.event_logger.log_event(event)

            # Parse and handle event
            self.process_event(event)

    def _checkpoint_payload(self):
        policy_state = {
            "round_idx": getattr(self.policy, "round_idx", 0),
            "last_allocation": getattr(self.policy, "_last_alloc", None),
            "scaling_down": getattr(self.policy, "scaling_down", None),
        }
        allocation = dict(self.framework_manager.current_allocation)
        if not allocation and self._recovery_allocation:
            allocation = dict(self._recovery_allocation)
        return {
            "saved_at": time.time(),
            "policy": policy_state,
            "allocation": allocation,
            "events": list(self.checkpoint_events),
        }

    def _maybe_checkpoint(self, force: bool = False):
        if not self.checkpoint_store:
            return
        now = time.monotonic()
        if not force and now - self._last_checkpoint_time < self.checkpoint_interval:
            return
        try:
            path = self.checkpoint_store.save(self._checkpoint_payload())
            self._last_checkpoint_time = now
            logger.info("Saved HA checkpoint to %s", path)
        except Exception as exc:  # Checkpoint loss must not stop workload control.
            logger.error("Unable to save HA checkpoint; continuing as leader: %s", exc)

    def _restore_checkpoint(self):
        max_age = float(os.getenv("JINGLE_CHECKPOINT_MAX_AGE_SECONDS", "600"))
        try:
            payload = self.checkpoint_store.load(max_age_seconds=max_age)
        except Exception as exc:
            self._recover_from_live_allocation = True
            logger.error(
                "Checkpoint restore failed; live Kubernetes allocation will be held during warm-up: %s",
                exc,
            )
            return
        if not payload:
            self._recover_from_live_allocation = True
            logger.info(
                "No previous HA checkpoint found; live Kubernetes allocation will be held during warm-up"
            )
            return

        restored_events = 0
        for item in payload.get("events", []):
            app_path = item.get("app_path")
            if not app_path or not self.data_logger_bank.tag_exists(app_path):
                continue
            try:
                restored = UtilityUpdateEvent(
                    app_path=app_path,
                    load=float(item.get("load", 1)),
                    reward=float(item.get("reward", 1)),
                    alloc=float(item.get("alloc", 1)),
                    sigma=float(item.get("sigma", 1)),
                    event_start_time=float(item.get("event_start_time", 1)),
                    event_end_time=float(item.get("event_end_time", 1)),
                    timestamp=float(item.get("timestamp", time.time())),
                    debug=str(item.get("debug", "")),
                )
                self.processor_utility_event(restored, record_checkpoint=False)
                self.checkpoint_events.append(dict(item))
                restored_events += 1
            except Exception as exc:
                logger.warning("Skipping invalid checkpoint telemetry for %s: %s", app_path, exc)

        # Rebuild bounded forecast/history state before accepting new telemetry.
        for _, forecaster in self.load_forecaster_bank.enumerate():
            try:
                forecaster.model_update_routine()
            except Exception as exc:
                logger.warning("Unable to warm load forecaster from checkpoint: %s", exc)
        for _, learner in self.learner_bank.enumerate():
            try:
                learner.model_update_routine()
            except Exception as exc:
                logger.warning("Unable to warm learner from checkpoint: %s", exc)
        for _, recorder in self.performance_recorder_bank.enumerate():
            try:
                recorder.fetch_data_and_update_history()
            except Exception as exc:
                logger.warning("Unable to warm performance recorder from checkpoint: %s", exc)

        policy_state = payload.get("policy") or {}
        if policy_state.get("round_idx") is not None:
            self.policy.round_idx = int(policy_state["round_idx"])
        if hasattr(self.policy, "_last_alloc") and policy_state.get("last_allocation"):
            self.policy._last_alloc = policy_state["last_allocation"]
        if hasattr(self.policy, "scaling_down") and policy_state.get("scaling_down") is not None:
            self.policy.scaling_down = bool(policy_state["scaling_down"])

        allocation = payload.get("allocation") or policy_state.get("last_allocation")
        if allocation:
            try:
                self._recovery_allocation = {
                    str(name): int(replicas) for name, replicas in allocation.items()
                }
                self._recovery_rounds_remaining = int(
                    os.getenv("JINGLE_RECOVERY_WARMUP_ROUNDS", "1")
                )
            except (AttributeError, TypeError, ValueError) as exc:
                logger.warning("Ignoring invalid checkpoint allocation: %s", exc)
        if not self._recovery_allocation:
            self._recover_from_live_allocation = True
        logger.info(
            "Restored HA checkpoint with %d telemetry event(s); warm-up rounds=%d",
            restored_events,
            self._recovery_rounds_remaining,
        )
