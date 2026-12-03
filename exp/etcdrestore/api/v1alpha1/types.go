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
