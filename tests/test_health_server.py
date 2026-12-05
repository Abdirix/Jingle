import unittest

from utility.health_server import HealthState


class HealthStateTest(unittest.TestCase):
    def test_readiness_tracks_state(self):
        state = HealthState()
        self.assertFalse(state.snapshot()["ready"])

        state.update(ready=True, role="standby", reason="election running")
        snapshot = state.snapshot()
        self.assertTrue(snapshot["live"])
        self.assertTrue(snapshot["ready"])
        self.assertEqual("standby", snapshot["role"])

        state.update(ready=False, role="fenced", reason="leadership lost")
        snapshot = state.snapshot()
        self.assertFalse(snapshot["ready"])
        self.assertEqual("fenced", snapshot["role"])


if __name__ == "__main__":
    unittest.main()
