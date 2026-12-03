package restore

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/api/v1alpha1"
	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/internal/kube"
)

func TestRecorderKeepsTheLastReadingAndTheLargestStep(t *testing.T) {
	rc := NewRecorder(time.Minute)
	t0 := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	if _, ok := rc.Last("tenant", "c1"); ok {
		t.Fatal("nothing read yet")
	}
	rc.Observe("tenant", "c1", 1000, t0)
	rc.Observe("tenant", "c1", 1400, t0.Add(time.Minute))
	rc.Observe("tenant", "c1", 1500, t0.Add(2*time.Minute))
	rc.Observe("tenant", "c2", 7, t0)
	s, ok := rc.Last("tenant", "c1")
	if !ok || s.Revision != 1500 || s.MaxStep != 400 || !s.At.Equal(t0.Add(2*time.Minute)) {
		t.Fatalf("last reading and largest step: %+v", s)
	}
	// A pause (the cluster did not answer for a while) is not one step
	rc.Observe("tenant", "c1", 90000, t0.Add(30*time.Minute))
	if s, _ = rc.Last("tenant", "c1"); s.Revision != 90000 || s.MaxStep != 400 {
		t.Fatalf("after a pause: %+v", s)
	}
	// A lower revision (the cluster was restored) starts again
	rc.Observe("tenant", "c1", 500, t0.Add(31*time.Minute))
	rc.Observe("tenant", "c1", 520, t0.Add(32*time.Minute))
	if s, _ = rc.Last("tenant", "c1"); s.Revision != 520 || s.MaxStep != 20 {
		t.Fatalf("after a restore: %+v", s)
	}
	if s, _ = rc.Last("tenant", "c2"); s.Revision != 7 || s.MaxStep != 0 {
		t.Fatalf("another cluster: %+v", s)
	}
	// Only the last 60 steps count
	for i := 0; i < 61; i++ {
		rc.Observe("tenant", "c3", uint64(10*i), t0.Add(time.Duration(i)*time.Minute))
	}
	rc.Observe("tenant", "c3", 5000, t0.Add(61*time.Minute))
	for i := 0; i < 60; i++ {
		rc.Observe("tenant", "c3", uint64(5000+i), t0.Add(time.Duration(62+i)*time.Minute))
	}
	if s, _ = rc.Last("tenant", "c3"); s.MaxStep != 1 {
		t.Fatalf("an old large step is forgotten: %+v", s)
	}
}

func TestReadAllReadsEveryRKE2ClusterThatAnswers(t *testing.T) {
	w := newWorld(t)
	w.mgmt.put(Clusters, kube.Object{"metadata": map[string]any{"name": "other", "namespace": "tenant"},
		"spec": map[string]any{"controlPlaneRef": map[string]any{"kind": "KubeadmControlPlane", "name": "x"}}})
	w.mgmt.put(Clusters, kube.Object{"metadata": map[string]any{"name": "nokc", "namespace": "tenant"},
		"spec": map[string]any{"controlPlaneRef": map[string]any{"kind": "RKE2ControlPlane", "name": "x"}}})
	rc := NewRecorder(time.Minute)
	w.wl.rev = 4711
	if n := w.r.ReadAll(context.Background(), rc, []string{"tenant", "elsewhere"}); n != 1 {
		t.Fatalf("one cluster answers: %d", n)
	}
	// By name: only that Cluster is read (no right to list is needed); a name that does not exist is passed over
	byName := NewRecorder(time.Minute)
	if n := w.r.ReadAll(context.Background(), byName, []string{" tenant/c1", "tenant/none", "tenant/other", ""}); n != 1 {
		t.Fatalf("by name: %d", n)
	}
	if s, ok := byName.Last("tenant", "c1"); !ok || s.Revision != 4711 {
		t.Fatalf("by name: %+v %v", s, ok)
	}
	if s, ok := rc.Last("tenant", "c1"); !ok || s.Revision != 4711 || !s.At.Equal(w.now) {
		t.Fatalf("reading: %+v %v", s, ok)
	}
	if _, ok := rc.Last("tenant", "other"); ok {
		t.Fatal("a cluster with another control plane kind is not read")
	}
	// The cluster does not answer: the last reading stays
	w.wl.down = errors.New("no route to host")
	w.now = w.now.Add(time.Minute)
	if n := w.r.ReadAll(context.Background(), rc, []string{"tenant"}); n != 0 {
		t.Fatalf("nobody answers: %d", n)
	}
	if s, _ := rc.Last("tenant", "c1"); s.Revision != 4711 {
		t.Fatalf("the last reading must stay: %+v", s)
	}
	if len(w.wl.patches)+len(w.mgmt.patches) != 0 {
		t.Fatal("a reading writes nothing")
	}
}

// After a rebuild with a reading from before the loss: the revision is moved past it at once, before the kept worker
// has come back, the API server is restarted, and the first Job on the worker is started.
func TestRebuiltWithARecordedRevision(t *testing.T) {
	l := newLostWorld(t)
	seenAt := l.now.Add(-40 * time.Second)
	l.r.Seen = func(ns, c string) (Seen, bool) {
		return Seen{Revision: 9000, At: seenAt, MaxStep: 30}, ns == "tenant" && c == "c1"
	}
	st := l.toRebuilding()
	if st.Pump == nil || st.Pump.Mode != "recorded" || st.Pump.RevisionBefore != 9000 || st.Pump.Target != 9000+10*30 || st.Pump.SeenAt != seenAt.Format(time.RFC3339) {
		t.Fatalf("the reading is taken when the rebuild is requested (margin: ten steps, here more than the least margin %d): %+v", pumpMarginObserved, st.Pump)
	}
	l.provider("Completed", "done")
	l.run("r1", v1alpha1.PhaseVerifying, 3)
	l.wl.down = nil
	l.wl.rev = 3000
	l.now = l.now.Add(time.Minute)
	l.mgmt.put(Machines, kube.Object{"metadata": map[string]any{"name": "c1-cp-new", "namespace": "tenant", "labels": map[string]any{"cluster.x-k8s.io/cluster-name": "c1"}},
		"status": map[string]any{"nodeRef": map[string]any{"name": "cp-new"}}})
	l.wl.put(Nodes, node("cp-new", "10.0.0.20", true, true))
	for _, n := range []string{"cp-a", "cp-b", "cp-c"} {
		delete(l.wl.objs, key(Nodes, "", n))
		delete(l.mgmt.objs, key(Machines, "tenant", "m-"+n))
	}
	merge(l.mgmt.objs[key(ControlPlanes, "tenant", "c1-cp")], map[string]any{"spec": map[string]any{"replicas": float64(1)}, "status": map[string]any{"readyReplicas": float64(1)}})
	apiServerPod(l, "cp-new", l.now.Add(-2*time.Minute))
	// The worker has not come back (no lease): the writes do not wait for it
	st = l.run("r1", "none", 1)
	if st.Pump.RevisionRestored != 3001 || !strings.Contains(st.Message, "moving the revision past the one the lost cluster had reached (9000") {
		t.Fatalf("writing at once: %+v %s", st.Pump, st.Message)
	}
	for i := 0; i < 40 && len(st.APIServerRestarts) == 0; i++ {
		st = l.run("r1", "none", 1)
	}
	if st.Pump.Result != "reached" || st.Pump.Revision < 9300 || st.APIServerRestarts["cp-new"] == nil || len(l.jobs()) != 1 || !strings.Contains(l.jobs()[0], "-apiserver-") {
		t.Fatalf("the API server is restarted before the worker is back: %+v %+v %v", st.Pump, st.APIServerRestarts, l.jobs())
	}
	l.finishJobs(true)
	st = l.run("r1", "none", 2)
	if !strings.Contains(st.Message, "have not come back yet: w-a") {
		t.Fatalf("then the worker is waited for: %s", st.Message)
	}
	l.wl.put(Leases, kube.Object{"metadata": map[string]any{"name": "w-a", "namespace": "kube-node-lease"},
		"spec": map[string]any{"renewTime": l.now.Add(time.Second).UTC().Format("2006-01-02T15:04:05.000000Z")}})
	l.run("r1", "none", 1)
	l.finishJobs(true) // the kubelet starts the first Job: it has listed again
	writes := st.Pump.Writes
	st = l.run("r1", "none", 5)
	if st.Phase != v1alpha1.PhaseSucceeded || st.Pump.Writes != writes || st.Pump.Mode != "recorded" || st.Pump.Witness != "saw new pods at once" || st.Pump.Round != 0 {
		t.Fatalf("end: %s %s %+v", st.Phase, st.Message, st.Pump)
	}
	if !strings.Contains(st.Message, "the controller had read revision 9000 from the cluster at "+seenAt.Format(time.RFC3339)) || !strings.Contains(st.Message, "margin of 300") || strings.Contains(st.Message, "WARNING") {
		t.Fatalf("message: %s", st.Message)
	}
}

// The reading was too low (the cluster wrote on while the controller could not read it): the kubelet of the kept
// worker starts none of the first Jobs although the revision is past the reading. The controller then writes until
// one is started, adds the margin, and restarts the API server a second time.
func TestRebuiltRecordedRevisionTooLow(t *testing.T) {
	l := rebuiltWorld(t)
	st := l.status("r1")
	st.Pump = &v1alpha1.Pump{Mode: "recorded", RevisionBefore: 3100, Target: 3200, SeenAt: "2026-12-02T11:00:00Z"}
	o := l.mgmt.objs[key(Restores, "tenant", "r1")]
	merge(o, map[string]any{"status": map[string]any{"pump": map[string]any{"mode": "recorded", "revisionBefore": float64(3100), "target": float64(3200), "seenAt": "2026-12-02T11:00:00Z"}}})
	apiServerPod(l, "cp-new", l.now.Add(-5*time.Minute))
	for i := 0; i < 20 && len(st.APIServerRestarts) == 0; i++ {
		st = l.run("r1", "none", 1)
	}
	if st.Pump.Result != "reached" || st.APIServerRestarts["cp-new"] == nil {
		t.Fatalf("first round: %+v", st.Pump)
	}
	first := ""
	for _, k := range l.jobs() {
		if strings.Contains(k, "-apiserver-") {
			first = k
		}
	}
	l.finishJobs(true)
	pod := func(job string) {
		l.wl.put(Pods, kube.Object{"metadata": map[string]any{"name": job + "-x", "namespace": Namespace, "labels": map[string]any{"job-name": job}}, "status": map[string]any{"phase": "Pending"}})
	}
	// Jobs 1 to 4 on the worker are not started: not blind yet (the kubelet may only be slow to watch again) ...
	for a := 1; a <= 4; a++ {
		st = l.run("r1", "none", 2)
		for _, k := range l.jobs() {
			if strings.Contains(k, "agent-restart") {
				pod(strings.TrimPrefix(k, "jobs/"+Namespace+"/"))
			}
		}
		if st.Pump.Mode != "recorded" || st.AgentRestarts["w-a"] == nil || st.AgentRestarts["w-a"].Attempt != a {
			t.Fatalf("attempt %d: %+v %+v", a, st.Pump, st.AgentRestarts["w-a"])
		}
		l.now = l.now.Add(agentRetryEvery + time.Second)
	}
	// ... the fifth says so: the kubelet decides from now on
	st = l.run("r1", "none", 1)
	if st.Pump.Mode != "observed" || st.Pump.Result != "" || st.Pump.Round != 1 || len(st.APIServerRestarts) != 0 || st.Pump.Witness != "blind until the revision was moved" || !strings.Contains(st.Message, "moves the revision forward") {
		t.Fatalf("the record proved too low: %+v %s", st.Pump, st.Message)
	}
	st = l.run("r1", "none", 1)
	for k, o := range l.wl.objs {
		if strings.HasPrefix(k, "jobs/") && strings.Contains(k, "agent-restart") {
			o["status"] = map[string]any{"succeeded": float64(1)}
		}
	}
	for i := 0; i < 30 && len(st.APIServerRestarts) == 0; i++ {
		st = l.run("r1", "none", 1)
	}
	second := ""
	for _, k := range l.jobs() {
		if strings.Contains(k, "-apiserver-") && k != first {
			second = k
		}
	}
	if st.Pump.Result != "reached" || second == "" || !strings.HasSuffix(second, "-1") || !strings.HasSuffix(first, "-0") {
		t.Fatalf("second round with a Job of its own: %+v first=%s second=%s", st.Pump, first, second)
	}
	l.finishJobs(true)
	st = l.run("r1", "none", 4)
	if st.Phase != v1alpha1.PhaseSucceeded || !strings.Contains(st.Message, "had no reading of the lost cluster's revision that was high enough") {
		t.Fatalf("end: %s %s", st.Phase, st.Message)
	}
}
