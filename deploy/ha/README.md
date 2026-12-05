# Jingle HA deployment on three K3s server Pis

This deployment runs three Jingle Pods but permits only the holder of the
`jingle-autoscaler-leader` Lease to initialize the scheduler or patch workload
scale. The elected Pod labels itself `jingle.io/active=true`; the gRPC Service
selects only that Pod. A lost leader is fenced immediately and exits after it
cannot renew the Lease for 10 seconds.

## 1. Prepare the existing K3s server

Use SSD-backed storage and synchronized clocks on all three server Pis. Reserve
static addresses for `server-1`, `server-2`, and `server-3`, plus one unused LAN
VIP. Record the current K3s version and all settings from
`/etc/rancher/k3s/config.yaml` and the systemd unit before the maintenance
window. The network CIDRs and component-disable flags must match on all servers.

Stop application writes, export all manifests, stop K3s, and take a recoverable
copy of `/var/lib/rancher/k3s/server`, `/etc/rancher/k3s`, and the node token.
Do not continue until the copy has been restored successfully on a spare path.

Add these settings to the first server's K3s configuration, retaining its
existing settings:

```yaml
cluster-init: true
tls-san:
  - <LAN_VIP>
node-label:
  - jingle.io/role=control-plane
node-taint:
  - jingle.io/role=control-plane:NoSchedule
```

Restart K3s. This converts the existing single-server SQLite datastore to
embedded etcd. Verify the original workloads and API before joining anything
else. If conversion fails, stop K3s and restore the complete pre-conversion
server directory and configuration; do not initialize a new empty cluster.

## 2. Add the virtual IP and two servers

Install kube-vip in ARP mode as a K3s DaemonSet, pinned to an explicitly tested
image version. Configure the selected interface, `<LAN_VIP>`, control-plane
mode, taint tolerance, and leader election. Confirm that `https://<LAN_VIP>:6443`
answers and that moving the kube-vip Pod moves the address to the remaining
server.

Join `server-2` and `server-3` at the exact K3s version used by `server-1`, using
the original token and `https://<LAN_VIP>:6443` as the server address. Apply the
same `tls-san`, network, disable, label, and taint settings. Wait for all three
members to become healthy and verify an etcd snapshot before repointing agents
to the VIP. Never intentionally stop two server Pis at once; three-member etcd
survives one failure, not two.

Configure every worker Pi as a K3s agent against `https://<LAN_VIP>:6443`, with
the original cluster token and the node labels `jingle.io/role=worker` and
`jingle.io/validated=true`. New Ready workers are included in Jingle's resource
budget on the next allocation round; NotReady workers are excluded. This makes
the control logic capacity-aware, but provisioning or powering physical Pis on
and off remains an external operational step.

## 3. Prepare NFS and build the image

The default PVC expects a ReadWriteMany StorageClass named `nfs-client`. Change
`checkpoint-pvc.yaml` to the installed class name. If the NAS only exposes a
static export, use `nfs-static-volume.example.yaml` instead. Pre-create the
export owned by UID/GID `10001`, enable NFSv4.1, and verify that a disposable Pod
can create and atomically rename a file on the mount.

Build the repository root (`src`) for ARM64, push it, and replace the example
image name/tag in `kustomization.yaml` with an immutable registry digest or tag.

## 4. Deploy safely

Label all three servers and every eligible worker:

```sh
kubectl label node <server> jingle.io/role=control-plane --overwrite
kubectl label node <worker> jingle.io/role=worker jingle.io/validated=true --overwrite
kubectl label deployment -n default <target> \
  is_workload=true jingle.io/managed=true --overwrite
```

Delete the legacy Jingle Job and its `default/jingle-service` Service before
enabling the HA Deployment; the HA package recreates that name as a DNS alias,
and two independent autoscalers must never control the same target. Preview and
apply:

```sh
kubectl kustomize deploy/ha
kubectl apply -k deploy/ha
kubectl -n jingle-system rollout status deployment/jingle-autoscaler
```

Exactly three Pods should be Ready, exactly one should hold the Lease, and only
that Pod should have `jingle.io/active=true`. The `jingle-service` EndpointSlice
must contain exactly one address.

Keep the API and scale request timeouts below the five-second gap between the
10-second renewal deadline and 15-second Lease duration. The supplied manifest
uses two seconds; increasing it weakens the old-leader fencing margin.

## 5. Acceptance and failover checks

1. Delete the elected Jingle Pod. A standby must acquire the Lease, restore the
   checkpoint, and become the sole Service endpoint within 30 seconds.
2. Power off the server Pi hosting the leader. The API VIP and Jingle endpoint
   must both move while workload replicas remain at their last safe count.
3. Partition the old leader from the Kubernetes API. It must reject scale writes
   after the 10-second renewal deadline and terminate.
4. Make the checkpoint unreadable. The new leader must log the failure, retain
   safe Kubernetes replica state, and use normal policy warm-up.
5. Drain each server one at a time. Keep at least two etcd members online and
   confirm the PodDisruptionBudget blocks unsafe simultaneous disruption.

Archive the Lease transitions, controller logs, EndpointSlice changes, etcd
health, checkpoint timestamps, and workload replica history for each test.
