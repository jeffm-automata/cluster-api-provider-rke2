# EtcdRestore (experimental): in-place etcd restore for clusters with an RKE2ControlPlane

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
4. *Verifying*: agent nodes restart `rke2-agent` (their kubelets watch from a resource version of the future), every
   node Ready, Node objects that no Machine claims are removed, the `Cluster` is unpaused.

Failure behaviour: a wrong name or an unreachable store fails in step 1. If the reset fails, the init server puts its
copy of the etcd directory back; joiners that see no restored init server within `joinSeconds` start again with the data
they had.

## Limits

- No restore when the cluster's API is gone (every control plane machine lost): the nodes are reached through the API.
  That needs changes in the control plane provider itself.
- x86-64 lab runs only; RKE2 v1.37.1+rke2r1; SELinux enforcing; three servers and one agent, and not more.
- Standard library only (`internal/kube` is a small REST client) so that it could be delivered without an image in the
  lab; the logic in `internal/restore` sees clusters through `kube.Client` and is meant to move into a
  controller-runtime reconciler.

`go test ./...` in this directory runs the unit tests of the state machine.
