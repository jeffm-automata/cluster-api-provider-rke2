package restore

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/internal/kube"
)

// After the loss of every control plane machine nobody can ask the cluster which revision it had reached, and that
// is what the restored cluster has to be moved past (pump.go). The controller therefore remembers it: while a
// cluster answers, it reads its resource version once a minute (one list of a single object; nothing is written
// anywhere, the record is kept in memory). At the loss the last value read is at most one interval old; the margin
// added to it is ten times the largest increase seen between two readings.
//
// The record is lost when the controller restarts, and it is too low when the cluster went on writing while the
// management cluster could not reach it. In both cases the witness of pump.go still decides: if the kubelet of a
// kept node does not start a new pod after the revision was moved, the controller goes on writing until it does.

// Seen is what the controller last read from a cluster.
type Seen struct {
	// Revision of the cluster and when it was read.
	Revision uint64
	At       time.Time
	// MaxStep is the largest increase between two consecutive readings (of the last 60).
	MaxStep uint64
}

// Recorder keeps the last reading of each cluster.
type Recorder struct {
	mu    sync.Mutex
	seen  map[string]*Seen
	steps map[string][]uint64
	// Every is the interval of the readings; a pause of more than three of them is not counted as one step.
	Every time.Duration
}

// NewRecorder returns a Recorder for readings made at the given interval.
func NewRecorder(every time.Duration) *Recorder {
	return &Recorder{seen: map[string]*Seen{}, steps: map[string][]uint64{}, Every: every}
}

// Observe stores a reading. A revision lower than the one before (the cluster was restored) starts a new record.
func (rc *Recorder) Observe(namespace, cluster string, revision uint64, at time.Time) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	k := namespace + "/" + cluster
	prev := rc.seen[k]
	if prev != nil && revision >= prev.Revision && at.Sub(prev.At) <= 3*rc.Every {
		st := append(rc.steps[k], revision-prev.Revision)
		if len(st) > 60 {
			st = st[len(st)-60:]
		}
		rc.steps[k] = st
	} else if prev != nil && revision < prev.Revision {
		rc.steps[k] = nil
	}
	var max uint64
	for _, s := range rc.steps[k] {
		if s > max {
			max = s
		}
	}
	rc.seen[k] = &Seen{Revision: revision, At: at, MaxStep: max}
}

// Last returns the last reading of a cluster.
func (rc *Recorder) Last(namespace, cluster string) (Seen, bool) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	s := rc.seen[namespace+"/"+cluster]
	if s == nil {
		return Seen{}, false
	}
	return *s, true
}

// revisioner is implemented by a client that can say which revision its cluster is at without writing.
type revisioner interface {
	Revision(ctx context.Context, r kube.Resource, namespace string) (uint64, error)
}

// ReadAll makes one reading of every cluster named: an entry is "namespace/name" (the Cluster is read by name), or
// "namespace" for every Cluster of that namespace (needs the right to list Clusters there). Only clusters with an
// RKE2ControlPlane are read. A cluster that does not answer keeps its last reading. It returns how many answered.
func (r *Reconciler) ReadAll(ctx context.Context, rc *Recorder, entries []string) int {
	n := 0
	for _, e := range entries {
		e = strings.TrimSpace(e)
		if e == "" {
			continue
		}
		ns, one, _ := strings.Cut(e, "/")
		var clusters []kube.Object
		if one != "" {
			c, err := r.Mgmt.Get(ctx, Clusters, ns, one)
			if err != nil {
				if !kube.IsNotFound(err) {
					r.logf("recording revisions: reading Cluster %s: %v", e, err)
				}
				continue
			}
			clusters = []kube.Object{c}
		} else {
			var err error
			if clusters, err = r.Mgmt.List(ctx, Clusters, ns, ""); err != nil {
				r.logf("recording revisions: listing Clusters in %s: %v", ns, err)
				continue
			}
		}
		for _, c := range clusters {
			name := kube.Str(c, "metadata", "name")
			if kube.Str(c, "spec", "controlPlaneRef", "kind") != "RKE2ControlPlane" || kube.Str(c, "metadata", "deletionTimestamp") != "" {
				continue
			}
			sec, err := r.Mgmt.Get(ctx, Secrets, ns, name+"-kubeconfig")
			if err != nil {
				continue
			}
			data, err := decodeKubeconfig(sec)
			if err != nil {
				continue
			}
			wl, err := r.Workload(data)
			if err != nil {
				continue
			}
			rv, ok := wl.(revisioner)
			if !ok {
				continue
			}
			c2, cancel := context.WithTimeout(ctx, 8*time.Second)
			rev, err := rv.Revision(c2, ConfigMaps, Namespace)
			cancel()
			if err != nil || rev == 0 {
				continue
			}
			rc.Observe(ns, name, rev, r.Now())
			n++
		}
	}
	return n
}
