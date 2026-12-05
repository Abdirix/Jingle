# Jingle Portability and Safety Remediation

This note records the defects found in the research artifact and the fixes applied
for Raspberry Pi/K3s operation. Paper-parity defaults remain unchanged unless a
deployment explicitly opts into the new safety controls.

| Problem | Risk | Remediation | Verification |
|---|---|---|---|
| Python 3.7/Buster image and unbounded `latest` images | Unsupported runtime and non-reproducible rollouts | Use Python 3.11 Bookworm, build ARM64 images, and pin image digests before deployment | `docker buildx build --platform linux/arm64`; record `docker inspect` digest |
| Container ran as root and installed packages without cleanup | Container escape impact and oversized/stale image | Run as UID 10001, create only `/Jingle/workdirs`, and use `apt-get --no-install-recommends` | `kubectl exec ... -- id`; verify workdir is writable |
| `setup.py` omitted `utility` and nested packages | Imports fail after a clean install | Use `find_packages` for scheduler, worker, utility, and subpackages | `python -m pip install .` then import all three packages |
| Capacity used node `capacity`, including NotReady/control-plane nodes | Autoscaler over-allocates and violates SLO during failures | Sum Ready-node `allocatable`; support an optional `JINGLE_WORKER_SELECTOR` | Mock node objects with `500m`/`2Gi`; assert expected totals |
| `status.replicas` treated as effective capacity | Terminating/unready pods counted as service capacity, while comparing ready replicas can cause repeated patches | Compare desired replicas for idempotent scale calls and track ready replicas separately for safety/observability | Drain a worker and compare desired/current/ready metrics |
| Arbitrary deployments could be scaled | Compromised scheduler can affect unrelated applications | Require workload label plus managed label and namespace-scoped scale RBAC | `kubectl auth can-i patch deployments/scale --as=system:serviceaccount:default:jinglescheduler` |
| Default ServiceAccount had wildcard ClusterRole | Full cluster compromise from scheduler pod | Dedicated ServiceAccount; namespaced scale Role; read-only cluster observer | Assert `kubectl auth can-i '*' '*'` is `no` |
| Negative/non-integer replica requests | API errors or unsafe controller loops | Reject values before issuing scale requests | Unit tests for `-1`, `1.5`, and valid zero/positive integers |
| Missing target deployments caused `KeyError` | One stale event could stop reconciliation | Ignore unknown allocation targets with a warning | Delete target during a decision and verify loop remains alive |

## Remaining deployment requirements

Build and sign immutable ARM64 images; replace every experiment manifest image
ending in `:latest` with the recorded digest. Configure TLS/network policy for
the gRPC endpoint, use a namespace other than `default` for production, and
restrict workload discovery to an explicit `jingle.io/managed=true` label.
Run the fresh-Pi test procedure in the project-level Raspberry Pi guide before
enabling enforcement mode.
