# EtcdRestore (experimental): etcd restore from a snapshot for clusters with an RKE2ControlPlane

One `EtcdRestore` object (namespace of the Cluster API `Cluster`) rolls the cluster's etcd back to a snapshot that RKE2
lists (`ETCDSnapshotFile`): a file on a server node or an object in the S3 bucket the control plane's `backupConfig`
names. The machines are kept.

```yaml
apiVersion: etcdrestore.e3p.io/v1alpha1
kind: EtcdRestore
metadata: {name: back-to-monday, namespace: <namespace of the Cluster>}
spec:
  clusterName: <cluster>
  snapshotName: <name as RKE2 lists it>
  source: auto        # auto | local | s3
```

Status: `phase` (`Validating`, `Arming`, `Restoring`, `Verifying`, `Succeeded`, `Failed`), `message`, `servers[].result`.

## How it works

1. *Validating* (changes nothing): control plane kind, no other restore running, API reachable, every server Ready, the
   snapshot is listed; a check Job on the init server confirms the file is there or the bucket lists the object.
2. *Arming*: the `Cluster` is paused; a short privileged Job per node starts `internal/restore/node.sh` as a transient
   systemd unit. The units wait. Only when every node is armed is `go` written; otherwise `abort`.
3. *Restoring*: the servers agree on a start time and acknowledge it (nothing can be read once two of three are down);
   the joiners stop `rke2-server` and end etcd and the API server; the init server runs
   `rke2 server --cluster-reset --cluster-reset-restore-path=…` from a copy of its configuration without `server:`,
   starts again and writes the result; the joiners rejoin with an empty etcd directory, one at a time.
   Before the joiners are let in, the controller moves the revision of the restored cluster past the one the cluster
   had when it stopped (see "Clients from before the restore"), and the init server restarts its `kube-apiserver`.
4. *Verifying*: agent nodes restart `rke2-agent`, every node Ready, Node objects that no Machine claims are removed,
   the `Cluster` is unpaused.

When the cluster's API does not answer at all (every control plane machine lost), nothing can be restored in place:
the controller checks the snapshot in the S3 bucket itself and asks the control plane provider to rebuild the control
plane from it (annotation `controlplane.cluster.x-k8s.io/rke2-etcd-restore` on the `RKE2ControlPlane`; needs a
provider with restore support, branch `agent/RESTOREB-e3p`). Phases then: `Validating`, `Rebuilding`, `Verifying`.

## Clients from before the restore

A restore sets etcd back to the snapshot's revision. A client that is not restarted (the kubelet and every pod of a
node that was kept; after a restore in place every pod that kept running) starts its watch again at the resource
version it had reached. `kube-apiserver` refuses a version that is older than its watch cache ("too old resource
version", the client lists again) but accepts one that is newer than the cluster and then drops every event at or
below it: the client sees nothing until the cluster has made up what was written between the snapshot and the
restore, and never sees what happened before that.

etcd's own remedy is `etcdutl snapshot restore --bump-revision N --mark-compacted`. RKE2 does not pass these options
to the restore it runs and ships no `etcdutl`, so the controller does the same with ordinary writes
(`internal/restore/pump.go`):

1. it writes small ConfigMaps in `kube-system` (each write is one revision, 96 writers) until the revision is past
   what any client can have seen, plus a margin. In place that revision is known: the init server reads etcd's
   revision when every other server has stopped. After the loss of the control plane nobody can ask the cluster. The
   controller therefore reads the revision of the clusters named with `-record` once a minute while they answer
   (kept in memory, nothing is written) and moves the restored cluster past the last reading at once. The kubelet
   of each kept node is the check: if it does not start a new pod (the Job that restarts `rke2-agent` there, created
   again every 15 s), the reading was too low or missing, and the controller writes until it does, and a margin more;
2. every `kube-apiserver` that started before that is restarted once (in place by the init server's unit, after a
   rebuild by a Job on each such server). Its watch cache then begins above every old version, so each watch from
   before the restore is answered "too old resource version" and its client lists again.

The cost grows with what the cluster wrote between the snapshot and the restore (the writes are limited to 120
minutes; the result message says what was reached, and warns when the revision could not be moved).

Failure behaviour: a wrong name or an unreachable store fails in step 1. If the reset fails, the init server puts its
copy of the etcd directory back; joiners that see no restored init server within `joinSeconds` start again with the data
they had.

## Limits

- When the cluster's API is gone the restore needs a control plane provider with restore support and a snapshot in
  the S3 store; a file on a node cannot be used.
- Moving the revision costs time in proportion to what the cluster wrote since the snapshot. After the loss of the
  control plane it rests on the controller's last reading (lost when the controller restarts; too low when the
  cluster wrote on while the management cluster could not reach it) and, failing that, on the kubelet of a kept
  node; with neither (no reading, and the kubelet sees new pods at once) only a fixed margin is written and the
  result says so. A resource the API server serves without its watch cache (events) is not covered.
- x86-64 lab runs only; SELinux enforcing; three servers and one agent, and not more.
- Standard library only (`internal/kube` is a small REST client) so that it could be delivered without an image in the
  lab; the logic in `internal/restore` sees clusters through `kube.Client` and is meant to move into a
  controller-runtime reconciler.

`go test ./...` in this directory runs the unit tests of the state machine.
