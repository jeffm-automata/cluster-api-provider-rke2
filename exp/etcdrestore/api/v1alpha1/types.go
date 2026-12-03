// Package v1alpha1 holds the EtcdRestore API: one object per restore of an RKE2 cluster's etcd from a snapshot.
package v1alpha1

const (
	Group   = "etcdrestore.e3p.io"
	Version = "v1alpha1"
	Kind    = "EtcdRestore"
	Plural  = "etcdrestores"
	// Finalizer keeps a restore object until the Cluster it paused is unpaused again.
	Finalizer = "etcdrestore.e3p.io/unpause"
)

// Phases of a restore. Succeeded and Failed are final: an object is never run twice.
const (
	PhaseValidating = "Validating" // nothing on the cluster is changed in this phase
	PhaseArming     = "Arming"     // the node units are installed and wait; nothing is stopped yet
	PhaseRestoring  = "Restoring"  // the servers are stopped, reset and restarted by their units
	// PhaseRebuilding: the cluster's API does not answer; the control plane provider rebuilds the control plane from
	// the snapshot in the S3 store (it decides by its own checks whether it may).
	PhaseRebuilding = "Rebuilding"
	PhaseVerifying  = "Verifying" // etcd is restored; waiting for every node
	PhaseSucceeded  = "Succeeded"
	PhaseFailed     = "Failed"
)

// Sources of a snapshot.
const (
	SourceAuto  = "auto" // the node file when a present server has it, else the bucket
	SourceLocal = "local"
	SourceS3    = "s3"
)

// EtcdRestoreSpec is immutable after creation (the CRD enforces it).
type EtcdRestoreSpec struct {
	// ClusterName names the Cluster API Cluster in the namespace of this object.
	ClusterName string `json:"clusterName"`
	// SnapshotName is the name RKE2 lists the snapshot under (ETCDSnapshotFile spec.snapshotName).
	SnapshotName string `json:"snapshotName"`
	// Source: auto (default), local or s3.
	Source string `json:"source,omitempty"`
	// Timeouts in seconds; zero means the default.
	Timeouts Timeouts `json:"timeouts,omitempty"`
	// ControlPlaneLost is the requester's statement that every control plane machine is lost or its etcd data is.
	// It is only looked at when the cluster's API does not answer: the control plane provider then rebuilds the
	// control plane also when the infrastructure still reports machines. Without it the provider rebuilds only
	// when the infrastructure reports every control plane machine as gone.
	ControlPlaneLost bool `json:"controlPlaneLost,omitempty"`
	// SkipSnapshotCheck: do not check from the management cluster that the bucket holds the snapshot before a
	// rebuild is requested (for a store that only the nodes can reach).
	SkipSnapshotCheck bool `json:"skipSnapshotCheck,omitempty"`
}

// Timeouts of the node units, in seconds.
type Timeouts struct {
	Arm   int `json:"armSeconds,omitempty"`   // a unit waits this long for "go" (default 600)
	Peer  int `json:"peerSeconds,omitempty"`  // the init server waits this long for the other servers to stop (300)
	Reset int `json:"resetSeconds,omitempty"` // limit of `rke2 server --cluster-reset` (600)
	Join  int `json:"joinSeconds,omitempty"`  // a joiner waits this long for the restored init server (1500)
	Ready int `json:"readySeconds,omitempty"` // a node waits this long for its API or its Node (900)
}

// Server is one server node of the restore.
type Server struct {
	Name   string `json:"name"`
	IP     string `json:"ip"`
	Role   string `json:"role"`             // init or joiner
	Result string `json:"result,omitempty"` // "ok" or "failed: …", as the node reported it
}

// EtcdRestoreStatus is written by the controller only.
type EtcdRestoreStatus struct {
	Phase   string `json:"phase,omitempty"`
	Message string `json:"message,omitempty"`
	// ID names everything this restore creates on the workload cluster (e3-restore-<id>).
	ID string `json:"id,omitempty"`
	// Source and Location of the snapshot as resolved: local or s3; the file path or the object name.
	Source   string   `json:"source,omitempty"`
	Location string   `json:"location,omitempty"`
	Servers  []Server `json:"servers,omitempty"`
	// Agents are the nodes without etcd that were armed: their rke2-agent is restarted after the restore.
	Agents []string `json:"agents,omitempty"`
	// AgentsMarked: the agents' Nodes were marked "restored" (Verifying).
	AgentsMarked bool `json:"agentsMarked,omitempty"`
	// PausedCluster: this restore set spec.paused on the Cluster and will clear it.
	PausedCluster bool     `json:"pausedCluster,omitempty"`
	RemovedNodes  []string `json:"removedNodes,omitempty"`
	// CheckCreated: the check Job was created (Validating).
	CheckCreated bool `json:"checkCreated,omitempty"`
	// APIDownSince: when the cluster's API was first found not answering in Validating.
	APIDownSince string `json:"apiDownSince,omitempty"`
	// ControlPlane is the RKE2ControlPlane a rebuild was requested from; Rebuild is what it reported last.
	ControlPlane string         `json:"controlPlane,omitempty"`
	Rebuild      *RebuildStatus `json:"rebuild,omitempty"`
	// Rebuilt: the control plane was rebuilt from the snapshot (Verifying then waits for the whole control plane).
	Rebuilt bool `json:"rebuilt,omitempty"`
	// SnapshotChecked says how the snapshot was checked before a rebuild: "found", or "skipped".
	SnapshotChecked string `json:"snapshotChecked,omitempty"`
	// AgentsRestarted: the Jobs that restart rke2-agent after a rebuild have succeeded.
	AgentsRestarted bool `json:"agentsRestarted,omitempty"`
	// AgentRestarts: per agent node, where the restart of rke2-agent after a rebuild stands (RESTOREUI2).
	AgentRestarts  map[string]*AgentRestart `json:"agentRestarts,omitempty"`
	PhaseStartedAt string                   `json:"phaseStartedAt,omitempty"`
	// RevisionAtGo is the cluster's resource version when "go" was written (in place): a lower bound of what clients
	// had seen when the servers stopped.
	RevisionAtGo uint64 `json:"revisionAtGo,omitempty"`
	// Pump: how the revision of the restored cluster was moved past what clients had seen before (RESTOREFIX).
	Pump *Pump `json:"pump,omitempty"`
	// APIServerRestarts: per server node, the restart of kube-apiserver after the revision was moved (after a rebuild;
	// in place the init server's unit restarts its own).
	APIServerRestarts map[string]*AgentRestart `json:"apiServerRestarts,omitempty"`
	// FailureSeenAt: when a server first reported a failure while the init server had not reported yet.
	FailureSeenAt string `json:"failureSeenAt,omitempty"`
	// StartedAt is when "go" was written: from then on the cluster is being changed.
	StartedAt   string      `json:"startedAt,omitempty"`
	CompletedAt string      `json:"completedAt,omitempty"`
	Conditions  []Condition `json:"conditions,omitempty"`
}

// AgentRestart is the restart of rke2-agent on one agent node after a rebuild. A Job whose pod the node's kubelet
// does not start is replaced by a new one: Attempt counts them, Since is when the Job of this attempt was created.
type AgentRestart struct {
	Attempt int    `json:"attempt"`
	Since   string `json:"since,omitempty"`
	Done    bool   `json:"done,omitempty"`
}

// Pump is the controller's remedy for clients that watched the cluster before the restore. A restore sets etcd back
// to the snapshot's revision; a client that was not restarted goes on watching from the resource version it had
// reached, which is now in the future, and the API server sends it nothing until the cluster has passed that version.
// The controller therefore writes to the restored cluster until its revision is past what any client can have seen
// (Target), and every kube-apiserver that started before that is then restarted once: its watch cache begins above
// the old versions, so every watch from before the restore is answered "too old resource version" and the client
// lists again.
type Pump struct {
	// Mode: "exact" when the revision before the restore is known (in place: read on the init server when everything
	// had stopped), "guessed" when only the revision at "go" is known. After a rebuild nobody can ask the lost
	// cluster: "recorded" when the controller had read the cluster's revision shortly before the loss (it reads it
	// once a minute), "observed" when it had not, or when the record proved too low: the controller then writes
	// until the kubelet of every kept node starts a new pod, and a margin more.
	Mode string `json:"mode,omitempty"`
	// RevisionBefore: the revision clients can have seen (exact, guessed, recorded), 0 when it is observed.
	RevisionBefore uint64 `json:"revisionBefore,omitempty"`
	// SeenAt: when the controller read RevisionBefore from the cluster (recorded).
	SeenAt string `json:"seenAt,omitempty"`
	// Witness: what the kubelets of the kept nodes showed after a rebuild: "saw new pods at once" or "blind until
	// the revision was moved".
	Witness string `json:"witness,omitempty"`
	// RevisionRestored: the first revision the controller saw on the restored cluster.
	RevisionRestored uint64 `json:"revisionRestored,omitempty"`
	// Target: the revision to reach; 0 while it is not known yet (observed, before the kept nodes answer).
	Target uint64 `json:"target,omitempty"`
	// Revision: the last revision seen; Writes: how many writes the controller made; Seconds: how long it wrote.
	Revision  uint64  `json:"revision,omitempty"`
	Writes    int     `json:"writes,omitempty"`
	Errors    int     `json:"errors,omitempty"`
	Seconds   float64 `json:"seconds,omitempty"`
	StartedAt string  `json:"startedAt,omitempty"`
	// Round counts how often the revision was moved to a target (2 when a recorded revision proved too low): the API
	// servers are restarted after each.
	Round int `json:"round,omitempty"`
	// DoneAt: when Target was reached. Result: "reached", or why not ("timeout: …", "no node was kept: …").
	DoneAt string `json:"doneAt,omitempty"`
	Result string `json:"result,omitempty"`
}

// Condition follows the Kubernetes convention; the one type written is "Restored".
// RebuildStatus mirrors the control plane provider's answer to a rebuild request
// (annotation controlplane.cluster.x-k8s.io/rke2-etcd-restore-status of the RKE2ControlPlane).
type RebuildStatus struct {
	Phase   string `json:"phase,omitempty"`
	Message string `json:"message,omitempty"`
	Machine string `json:"machine,omitempty"`
}

type Condition struct {
	Type               string `json:"type"`
	Status             string `json:"status"`
	Reason             string `json:"reason"`
	Message            string `json:"message,omitempty"`
	LastTransitionTime string `json:"lastTransitionTime"`
}

// EtcdRestore is the object.
type EtcdRestore struct {
	APIVersion string `json:"apiVersion,omitempty"`
	Kind       string `json:"kind,omitempty"`
	Metadata   struct {
		Name              string   `json:"name"`
		Namespace         string   `json:"namespace"`
		UID               string   `json:"uid,omitempty"`
		CreationTimestamp string   `json:"creationTimestamp,omitempty"`
		DeletionTimestamp string   `json:"deletionTimestamp,omitempty"`
		Finalizers        []string `json:"finalizers,omitempty"`
	} `json:"metadata"`
	Spec   EtcdRestoreSpec   `json:"spec"`
	Status EtcdRestoreStatus `json:"status,omitempty"`
}

// Final says whether the restore has ended.
func (e *EtcdRestore) Final() bool {
	return e.Status.Phase == PhaseSucceeded || e.Status.Phase == PhaseFailed
}
