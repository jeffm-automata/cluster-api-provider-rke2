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
	PhaseVerifying  = "Verifying"  // etcd is restored; waiting for every node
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
	CheckCreated   bool   `json:"checkCreated,omitempty"`
	PhaseStartedAt string `json:"phaseStartedAt,omitempty"`
	// FailureSeenAt: when a server first reported a failure while the init server had not reported yet.
	FailureSeenAt string `json:"failureSeenAt,omitempty"`
	// StartedAt is when "go" was written: from then on the cluster is being changed.
	StartedAt   string      `json:"startedAt,omitempty"`
	CompletedAt string      `json:"completedAt,omitempty"`
	Conditions  []Condition `json:"conditions,omitempty"`
}

// Condition follows the Kubernetes convention; the one type written is "Restored".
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
