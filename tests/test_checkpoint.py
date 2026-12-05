import json
import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

from utility.checkpoint import CheckpointCorruptError, CheckpointError, CheckpointStore


class CheckpointStoreTest(unittest.TestCase):
    def test_round_trip_and_atomic_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            store = CheckpointStore(directory, "ca/jingle")
            payload = {"allocation": {"app": 3}, "events": [{"load": 4.5}]}
            path = store.save(payload)

            self.assertEqual(payload, store.load())
            self.assertEqual("ca-jingle.checkpoint.json", os.path.basename(path))
            self.assertFalse(any(name.endswith(".tmp") for name in os.listdir(directory)))

    def test_checksum_detects_payload_tampering(self):
        with tempfile.TemporaryDirectory() as directory:
            store = CheckpointStore(directory)
            store.save({"allocation": {"app": 1}})
            with open(store.path, "r", encoding="utf-8") as stream:
                envelope = json.load(stream)
            envelope["payload"]["allocation"]["app"] = 99
            with open(store.path, "w", encoding="utf-8") as stream:
                json.dump(envelope, stream)

            with self.assertRaises(CheckpointCorruptError):
                store.load()

    def test_stale_checkpoint_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            store = CheckpointStore(directory)
            store.save({"allocation": {"app": 1}})
            with open(store.path, "r", encoding="utf-8") as stream:
                envelope = json.load(stream)
            envelope["written_at"] = (
                datetime.now(timezone.utc) - timedelta(hours=1)
            ).isoformat()
            with open(store.path, "w", encoding="utf-8") as stream:
                json.dump(envelope, stream)

            with self.assertRaises(CheckpointError):
                store.load(max_age_seconds=30)

    def test_non_object_payload_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            store = CheckpointStore(directory)
            store.save({"allocation": {"app": 1}})
            with open(store.path, "r", encoding="utf-8") as stream:
                envelope = json.load(stream)
            envelope["payload"] = []
            with open(store.path, "w", encoding="utf-8") as stream:
                json.dump(envelope, stream)

            with self.assertRaises(CheckpointCorruptError):
                store.load()


if __name__ == "__main__":
    unittest.main()
