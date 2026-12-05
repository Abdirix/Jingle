"""Versioned, atomic checkpoints for leader failover.

The HA deployment mounts an NFS-backed ReadWriteMany volume at the configured
directory. Only the Lease holder writes, and ``os.replace`` publishes a complete
JSON document atomically so a new leader never observes a partially-written
checkpoint.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import time
from datetime import datetime, timezone
from typing import Any, Optional


CHECKPOINT_SCHEMA_VERSION = 1


class CheckpointError(RuntimeError):
    pass


class CheckpointCorruptError(CheckpointError):
    pass


def _json_safe(value: Any):
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    item_method = getattr(value, "item", None)
    if callable(item_method):
        return _json_safe(item_method())
    return str(value)


def _canonical_json(value: Any) -> bytes:
    return json.dumps(
        _json_safe(value),
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


class CheckpointStore:
    def __init__(self, directory: str, controller_id: str = "autoscaler"):
        if not directory:
            raise ValueError("checkpoint directory must not be empty")
        safe_id = re.sub(r"[^a-zA-Z0-9_.-]+", "-", controller_id).strip("-.")
        if not safe_id:
            raise ValueError("controller_id must contain at least one safe character")
        self.directory = os.path.abspath(directory)
        self.path = os.path.join(self.directory, f"{safe_id}.checkpoint.json")

    @classmethod
    def from_environment(cls) -> Optional["CheckpointStore"]:
        directory = os.getenv("JINGLE_CHECKPOINT_DIR", "").strip()
        if not directory:
            return None
        return cls(directory, os.getenv("JINGLE_CHECKPOINT_ID", "autoscaler"))

    def save(self, payload: dict) -> str:
        os.makedirs(self.directory, mode=0o750, exist_ok=True)
        safe_payload = _json_safe(payload)
        envelope = {
            "schema_version": CHECKPOINT_SCHEMA_VERSION,
            "written_at": datetime.now(timezone.utc).isoformat(),
            "writer": os.getenv("POD_NAME") or os.getenv("HOSTNAME") or "unknown",
            "payload": safe_payload,
            "payload_sha256": hashlib.sha256(_canonical_json(safe_payload)).hexdigest(),
        }

        fd, temporary_path = tempfile.mkstemp(
            prefix=".jingle-checkpoint-",
            suffix=".tmp",
            dir=self.directory,
        )
        try:
            os.fchmod(fd, 0o640)
            with os.fdopen(fd, "w", encoding="utf-8") as stream:
                json.dump(envelope, stream, sort_keys=True, separators=(",", ":"), allow_nan=False)
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary_path, self.path)
            # Best effort directory sync. Some NFS implementations reject it.
            try:
                directory_fd = os.open(self.directory, os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
            except OSError:
                pass
        except Exception:
            try:
                os.close(fd)
            except OSError:
                pass
            try:
                os.unlink(temporary_path)
            except FileNotFoundError:
                pass
            raise
        return self.path

    def load(self, max_age_seconds: Optional[float] = None) -> Optional[dict]:
        try:
            with open(self.path, "r", encoding="utf-8") as stream:
                envelope = json.load(stream)
        except FileNotFoundError:
            return None
        except (OSError, json.JSONDecodeError) as exc:
            raise CheckpointCorruptError(f"unable to read checkpoint {self.path}: {exc}") from exc

        if not isinstance(envelope, dict):
            raise CheckpointCorruptError("checkpoint envelope must be a JSON object")
        if envelope.get("schema_version") != CHECKPOINT_SCHEMA_VERSION:
            raise CheckpointCorruptError(
                f"unsupported checkpoint schema {envelope.get('schema_version')}"
            )
        payload = envelope.get("payload")
        if not isinstance(payload, dict):
            raise CheckpointCorruptError("checkpoint payload must be a JSON object")
        expected = envelope.get("payload_sha256")
        actual = hashlib.sha256(_canonical_json(payload)).hexdigest()
        if not expected or expected != actual:
            raise CheckpointCorruptError("checkpoint payload checksum mismatch")

        if max_age_seconds is not None:
            try:
                written_at = datetime.fromisoformat(envelope["written_at"].replace("Z", "+00:00"))
                age = time.time() - written_at.timestamp()
            except (KeyError, TypeError, ValueError) as exc:
                raise CheckpointCorruptError("checkpoint has an invalid written_at value") from exc
            if age > max_age_seconds:
                raise CheckpointError(
                    f"checkpoint is {age:.1f}s old; maximum permitted age is {max_age_seconds:.1f}s"
                )
        return payload
