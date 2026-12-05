import copy
import unittest
from datetime import datetime, timedelta, timezone

from utility.leader_election import LeaderElector


class FakeApiError(Exception):
    def __init__(self, status):
        super().__init__(f"API status {status}")
        self.status = status


class FakeCoordinationApi:
    def __init__(self, lease=None):
        self.lease = copy.deepcopy(lease)
        self.version = int((lease or {}).get("metadata", {}).get("resourceVersion", "0"))

    def read_namespaced_lease(self, name, namespace, _request_timeout=None):
        del name, namespace, _request_timeout
        if self.lease is None:
            raise FakeApiError(404)
        return copy.deepcopy(self.lease)

    def create_namespaced_lease(self, namespace, body, _request_timeout=None):
        del namespace, _request_timeout
        if self.lease is not None:
            raise FakeApiError(409)
        self.version = 1
        self.lease = copy.deepcopy(body)
        self.lease["metadata"]["resourceVersion"] = str(self.version)
        return copy.deepcopy(self.lease)

    def replace_namespaced_lease(self, name, namespace, body, _request_timeout=None):
        del name, namespace, _request_timeout
        if self.lease is None:
            raise FakeApiError(404)
        if body["metadata"].get("resourceVersion") != str(self.version):
            raise FakeApiError(409)
        self.version += 1
        self.lease = copy.deepcopy(body)
        self.lease["metadata"]["resourceVersion"] = str(self.version)
        return copy.deepcopy(self.lease)


def lease(holder="", renew_time=None, duration=15):
    return {
        "metadata": {"name": "leader", "namespace": "jingle", "resourceVersion": "1"},
        "spec": {
            "holderIdentity": holder,
            "leaseDurationSeconds": duration,
            "acquireTime": renew_time,
            "renewTime": renew_time,
            "leaseTransitions": 0,
        },
    }


class LeaderElectorTest(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 9, 27, tzinfo=timezone.utc)

    def elector(self, api, identity):
        return LeaderElector(
            api,
            namespace="jingle",
            lease_name="leader",
            identity=identity,
            utcnow=lambda: self.now,
        )

    def test_acquires_empty_lease_and_renews(self):
        api = FakeCoordinationApi(lease())
        elector = self.elector(api, "pod-a")

        self.assertTrue(elector.run_once())
        self.assertTrue(elector.is_leader())
        first_version = api.version
        self.assertTrue(elector.run_once())
        self.assertGreater(api.version, first_version)
        self.assertEqual("pod-a", api.lease["spec"]["holderIdentity"])

    def test_does_not_take_unexpired_lease(self):
        api = FakeCoordinationApi(lease("pod-a", self.now - timedelta(seconds=2)))
        contender = self.elector(api, "pod-b")

        self.assertFalse(contender.run_once())
        self.assertFalse(contender.is_leader())
        self.assertEqual("pod-a", api.lease["spec"]["holderIdentity"])

    def test_takes_expired_lease(self):
        api = FakeCoordinationApi(lease("pod-a", self.now - timedelta(seconds=20)))
        contender = self.elector(api, "pod-b")

        self.assertTrue(contender.run_once())
        self.assertTrue(contender.is_leader())
        self.assertEqual("pod-b", api.lease["spec"]["holderIdentity"])
        self.assertEqual(1, api.lease["spec"]["leaseTransitions"])

    def test_old_leader_is_fenced_after_takeover(self):
        api = FakeCoordinationApi(lease())
        leader = self.elector(api, "pod-a")
        contender = self.elector(api, "pod-b")

        self.assertTrue(leader.run_once())
        self.now += timedelta(seconds=20)
        self.assertTrue(contender.run_once())
        self.assertFalse(leader.run_once())
        self.assertFalse(leader.is_leader())
        self.assertTrue(leader.lost_event.is_set())

    def test_stop_releases_owned_lease(self):
        api = FakeCoordinationApi(lease())
        leader = self.elector(api, "pod-a")

        self.assertTrue(leader.run_once())
        leader.stop(release=True)

        self.assertFalse(leader.is_leader())
        self.assertEqual("", api.lease["spec"]["holderIdentity"])

    def test_can_create_when_explicitly_enabled(self):
        api = FakeCoordinationApi()
        elector = LeaderElector(
            api,
            namespace="jingle",
            lease_name="leader",
            identity="pod-a",
            create_if_missing=True,
            utcnow=lambda: self.now,
        )

        self.assertTrue(elector.run_once())
        self.assertTrue(elector.is_leader())


if __name__ == "__main__":
    unittest.main()
