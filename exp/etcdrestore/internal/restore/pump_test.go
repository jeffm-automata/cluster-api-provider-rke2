package restore

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/api/v1alpha1"
	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/internal/kube"
)

// The tests write little and fast: two workers, 500 writes a batch, small margins.
func TestMain(m *testing.M) {
	pumpWorkers, pumpBatch, pumpBatchWrites = 2, 2*time.Second, 500
	pumpMarginExact, pumpMarginGuessed, pumpMarginObserved = 50, 700, 100
	os.Exit(m.Run())
}

// restoredInPlace drives a restore in place to the point where the init server serves the snapshot's data and waits.
func restoredInPlace(w *world, snapshotRev uint64, revBefore string) v1alpha1.EtcdRestoreStatus {
	st := w.toRestoring()
	w.wl.rev = snapshotRev
	data := map[string]any{"restored": st.ID}
	if revBefore != "" {
		data["revBefore"] = revBefore
	}
	w.wl.put(ConfigMaps, kube.Object{"metadata": map[string]any{"name": ConfigMapName(st.ID), "namespace": Namespace}, "data": data})
	return st
}

func TestPumpStepStopsAtTheTargetAndCountsItsWrites(t *testing.T) {
	w := newWorld(t)
	w.wl.rev = 100
	st := &v1alpha1.EtcdRestoreStatus{ID: "abc", Pump: &v1alpha1.Pump{}}
	if err := w.r.pumpProbe(context.Background(), w.wl, st); err != nil || st.Pump.RevisionRestored != 101 || st.Pump.Writes != 1 || st.Pump.StartedAt == "" {
		t.Fatalf("probe: %v %+v", err, st.Pump)
	}
	if w.r.pumpStep(context.Background(), w.wl, st, 400) != true || st.Pump.Revision < 400 || st.Pump.Revision > 402 || st.Pump.Writes < 299 || st.Pump.Writes > 302 {
		t.Fatalf("one batch reaches a target that is near, and stops there: %+v", st.Pump)
	}
	n := st.Pump.Writes
	if !w.r.pumpStep(context.Background(), w.wl, st, 400) || st.Pump.Writes != n {
		t.Fatalf("a target that is reached costs no write: %+v", st.Pump)
	}
	// A target that is far: a batch ends at its limit and says "not yet"
	if w.r.pumpStep(context.Background(), w.wl, st, 5000) || st.Pump.Writes != n+pumpBatchWrites {
		t.Fatalf("a batch is limited: %+v", st.Pump)
	}
	// No target (the witness decides): never "reached"
	if w.r.pumpStep(context.Background(), w.wl, st, 0) {
		t.Fatal("without a target a batch never says reached")
	}
	// The writes go to ConfigMaps of the restore, one for each worker, and are removed afterwards
	cms := 0
	for k, o := range w.wl.objs {
		if strings.HasPrefix(k, "configmaps/"+Namespace+"/e3-restore-pump-abc-") {
			cms++
			if kube.Str(o, "metadata", "labels", Label) != "abc" {
				t.Fatalf("label of %s", k)
			}
		}
	}
	if cms != pumpWorkers {
		t.Fatalf("%d ConfigMaps for %d workers", cms, pumpWorkers)
	}
	pumpCleanup(context.Background(), w.wl, "abc")
	for k := range w.wl.objs {
		if strings.Contains(k, "e3-restore-pump-") {
			t.Fatalf("left: %s", k)
		}
	}
}

func TestPumpStepSurvivesAnAPIThatFails(t *testing.T) {
	w := newWorld(t)
	w.wl.down = errors.New("connection refused")
	st := &v1alpha1.EtcdRestoreStatus{ID: "abc", Pump: &v1alpha1.Pump{Revision: 10}}
	if w.r.pumpStep(context.Background(), w.wl, st, 500) || st.Pump.Writes != 0 || st.Pump.Errors == 0 || st.Pump.Revision != 10 {
		t.Fatalf("a batch against an API that fails ends without a write and keeps what was reached: %+v", st.Pump)
	}
	if err := w.r.pumpProbe(context.Background(), w.wl, st); err == nil {
		t.Fatal("a probe that fails must say so")
	}
}

// In place, the init server could not read etcd's revision at the stop: the controller knows only the revision at
// "go" and adds the large margin; the end says that it was a guess.
func TestInPlaceRevisionAtTheStopUnknown(t *testing.T) {
	for _, reported := range []string{"", "0", "17"} { // nothing, "unknown", and a value below what the controller saw itself
		w := newWorld(t)
		st := restoredInPlace(w, 3000, reported)
		for i := 0; i < 50 && w.cm()["pumped"] == nil; i++ {
			st = w.run("r1", "none", 1)
		}
		if st.Pump == nil || st.Pump.Mode != "guessed" || st.Pump.RevisionBefore != st.RevisionAtGo || st.Pump.Target != st.RevisionAtGo+pumpMarginGuessed || w.cm()["pumped"] != st.ID {
			t.Fatalf("revBefore %q: %+v cm=%v", reported, st.Pump, w.cm())
		}
		if n := pumpNote(&st); !strings.Contains(n, "could not be read") || strings.Contains(n, "WARNING") {
			t.Fatalf("note: %s", n)
		}
	}
}

// In place, the writes take longer than the limit: the init server is told to go on, and the end carries a warning.
func TestInPlacePumpTimeoutIsSaid(t *testing.T) {
	w := newWorld(t)
	st := restoredInPlace(w, 3000, "900000") // far away
	st = w.run("r1", "none", 2)
	if st.Pump == nil || st.Pump.Result != "" || w.cm()["pumped"] != nil {
		t.Fatalf("still writing: %+v", st.Pump)
	}
	w.now = w.now.Add(pumpLimit + time.Minute)
	st = w.run("r1", "none", 2)
	if !strings.HasPrefix(st.Pump.Result, "timeout: after "+pumpLimit.String()+" the revision was at ") || w.cm()["pumped"] != "timeout" || st.Phase != v1alpha1.PhaseRestoring {
		t.Fatalf("after the limit: %+v cm=%v", st.Pump, w.cm())
	}
	if n := pumpNote(&st); !strings.Contains(n, "WARNING: the revision of the restored cluster was NOT moved") || !strings.Contains(n, "systemctl restart rke2-agent") {
		t.Fatalf("note: %s", n)
	}
}

// In place, the controller reached the target but the init server could not restart its kube-apiserver, or went on
// without an answer: the end carries the warning, not "reached".
func TestInPlaceInitServerReportsNoRestart(t *testing.T) {
	for _, seen := range []string{"apiserver-not-restarted", "no-answer"} {
		w := newWorld(t)
		st := restoredInPlace(w, 3000, "5100")
		if seen == "apiserver-not-restarted" {
			for i := 0; i < 50 && w.cm()["pumped"] == nil; i++ {
				st = w.run("r1", "none", 1)
			}
		} else {
			delete(w.cm(), "restored") // a controller that was away while the init server waited
		}
		d := w.cm()
		d["resetDone"], d["pumpSeen"], d["node.cp-a"], d["node.cp-b"], d["node.cp-c"] = st.ID, seen, "ok", "ok", "ok"
		st = w.run("r1", v1alpha1.PhaseVerifying, 3)
		if st.Phase != v1alpha1.PhaseVerifying || st.Pump == nil || st.Pump.Result != "the init server reported: "+seen {
			t.Fatalf("%s: %+v %+v", seen, st, st.Pump)
		}
		if n := pumpNote(&st); !strings.Contains(n, "WARNING") || !strings.Contains(n, seen) {
			t.Fatalf("note: %s", n)
		}
	}
}

// A init server unit that knows nothing of the pump (resetDone without restored): the restore goes on as before
// and the end says that the revision was not moved.
func TestInPlaceWithoutPumpEndsWithAWarning(t *testing.T) {
	w := newWorld(t)
	st := w.toRestoring()
	d := w.cm()
	d["resetDone"], d["node.cp-a"], d["node.cp-b"], d["node.cp-c"] = st.ID, "ok", "ok", "ok"
	w.run("r1", v1alpha1.PhaseVerifying, 3)
	st = w.run("r1", "none", 2) // the agent is marked
	wa := node("w-a", "10.0.0.4", false, true)
	wa["metadata"].(map[string]any)["annotations"] = map[string]any{Annotation: "done-" + st.ID}
	w.wl.put(Nodes, wa)
	st = w.run("r1", "none", 5)
	if st.Phase != v1alpha1.PhaseSucceeded || !strings.Contains(st.Message, "WARNING: the revision of the restored cluster was NOT moved") {
		t.Fatalf("end: %s: %s", st.Phase, st.Message)
	}
}

func rebuiltWorld(t *testing.T) *lostWorld {
	l := newLostWorld(t)
	l.toRebuilding()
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
	l.wl.put(Leases, kube.Object{"metadata": map[string]any{"name": "w-a", "namespace": "kube-node-lease"},
		"spec": map[string]any{"renewTime": l.now.UTC().Format("2006-01-02T15:04:05.000000Z")}})
	merge(l.mgmt.objs[key(ControlPlanes, "tenant", "c1-cp")], map[string]any{"spec": map[string]any{"replicas": float64(1)}, "status": map[string]any{"readyReplicas": float64(1)}})
	return l
}

func apiServerPod(l *lostWorld, nodeName string, started time.Time) {
	l.wl.put(Pods, kube.Object{"metadata": map[string]any{"name": "kube-apiserver-" + nodeName, "namespace": Namespace},
		"status": map[string]any{"containerStatuses": []any{map[string]any{"name": "kube-apiserver", "state": map[string]any{"running": map[string]any{"startedAt": started.UTC().Format(time.RFC3339)}}}}}})
}

// After a rebuild the kubelet of the kept worker starts the first Job (the snapshot was fresh, or the cluster has
// made up the difference by itself): nothing is written to find its revision, but the margin is, and the API server
// from before is restarted; one that started after the revision was moved is left alone.
func TestRebuiltKubeletNotBlindStillGetsMarginAndRestart(t *testing.T) {
	l := rebuiltWorld(t)
	st := l.run("r1", "none", 2)
	if len(l.jobs()) != 1 || st.Pump != nil {
		t.Fatalf("first Job, nothing written yet: %v %+v", l.jobs(), st.Pump)
	}
	l.finishJobs(true)
	apiServerPod(l, "cp-new", l.now.Add(-5*time.Minute))
	for i := 0; i < 30 && len(st.APIServerRestarts) == 0; i++ {
		st = l.run("r1", "none", 1)
	}
	if st.Pump == nil || st.Pump.Mode != "observed" || st.Pump.Result != "reached" || st.Pump.Target != st.Pump.RevisionRestored+pumpMarginObserved || st.Pump.RevisionRestored < 3001 || st.Pump.Revision < st.Pump.Target {
		t.Fatalf("margin: %+v", st.Pump)
	}
	if ar := st.APIServerRestarts["cp-new"]; ar == nil || ar.Done || ar.Attempt != 1 {
		t.Fatalf("restart of the API server from before: %+v", st.APIServerRestarts)
	}
	// A second server has joined meanwhile; its API server started after the revision was moved
	l.wl.put(Nodes, node("cp-two", "10.0.0.21", true, true))
	l.mgmt.put(Machines, kube.Object{"metadata": map[string]any{"name": "c1-cp-two", "namespace": "tenant", "labels": map[string]any{"cluster.x-k8s.io/cluster-name": "c1"}},
		"status": map[string]any{"nodeRef": map[string]any{"name": "cp-two"}}})
	apiServerPod(l, "cp-two", l.now.Add(time.Minute))
	merge(l.mgmt.objs[key(ControlPlanes, "tenant", "c1-cp")], map[string]any{"spec": map[string]any{"replicas": float64(2)}, "status": map[string]any{"readyReplicas": float64(2)}})
	l.finishJobs(true)
	st = l.run("r1", "none", 4)
	if st.Phase != v1alpha1.PhaseSucceeded || !st.APIServerRestarts["cp-new"].Done || !st.APIServerRestarts["cp-two"].Done || st.APIServerRestarts["cp-two"].Attempt != 0 {
		t.Fatalf("end: %s %s %+v %+v", st.Phase, st.Message, st.APIServerRestarts["cp-new"], st.APIServerRestarts["cp-two"])
	}
	n := 0
	for _, k := range l.jobs() {
		if strings.Contains(k, "-apiserver-") {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("one API server is restarted, not the one that started later: %v", l.jobs())
	}
}

// A server whose API server pod cannot be read yet is waited for; a restart Job that fails ends the restore with what
// to do by hand.
func TestRebuiltAPIServerRestartWaitsAndFails(t *testing.T) {
	l := rebuiltWorld(t)
	l.run("r1", "none", 2)
	l.finishJobs(true)
	st := l.run("r1", "none", 1)
	for i := 0; i < 30 && (st.Pump == nil || st.Pump.Result == ""); i++ {
		st = l.run("r1", "none", 1)
	}
	st = l.run("r1", "none", 2)
	if st.Phase != v1alpha1.PhaseVerifying || !strings.Contains(st.Message, "reading when kube-apiserver started on cp-new") {
		t.Fatalf("no pod yet: %s", st.Message)
	}
	apiServerPod(l, "cp-new", l.now.Add(-5*time.Minute))
	l.run("r1", "none", 1)
	for k, o := range l.wl.objs {
		if strings.HasPrefix(k, "jobs/") && strings.Contains(k, "-apiserver-") {
			o["status"] = map[string]any{"failed": float64(1)}
		}
	}
	st = l.run("r1", "none", 2)
	l.mustFail(st, "kube-apiserver could not be restarted on cp-new")
	if !strings.Contains(st.Message, "delete the pod kube-apiserver-cp-new") {
		t.Fatalf("message: %s", st.Message)
	}
}

// After a rebuild without any kept node there is no witness and no client from before in the cluster: nothing is
// written and no API server is restarted.
func TestRebuiltWithoutKeptNodesWritesNothing(t *testing.T) {
	l := rebuiltWorld(t)
	delete(l.wl.objs, key(Nodes, "", "w-a"))
	delete(l.mgmt.objs, key(Machines, "tenant", "m-w-a"))
	st := l.run("r1", "none", 4)
	if st.Phase != v1alpha1.PhaseSucceeded || st.Pump != nil || len(l.jobs()) != 0 || strings.Contains(st.Message, "revision") {
		t.Fatalf("end: %s %s %+v %v", st.Phase, st.Message, st.Pump, l.jobs())
	}
}

// After a rebuild the writes that follow the kubelet's answer run into the limit: the restore still ends, with the
// warning, and no API server is restarted for it.
func TestRebuiltMarginTimeoutIsSaid(t *testing.T) {
	l := rebuiltWorld(t)
	l.run("r1", "none", 2)
	l.finishJobs(true)
	pumpMarginObserved = 1000000
	defer func() { pumpMarginObserved = 100 }()
	st := l.run("r1", "none", 3)
	if st.Pump == nil || st.Pump.Result != "" || !strings.Contains(st.Message, "a margin further") {
		t.Fatalf("writing the margin: %+v %s", st.Pump, st.Message)
	}
	l.now = l.now.Add(pumpLimit + time.Minute)
	st = l.run("r1", "none", 4)
	if st.Phase != v1alpha1.PhaseSucceeded || !strings.HasPrefix(st.Pump.Result, "timeout") || !strings.Contains(st.Message, "WARNING") || len(st.APIServerRestarts) != 0 {
		t.Fatalf("end: %s %s %+v", st.Phase, st.Message, st.Pump)
	}
}

type poolingFake struct {
	*fake
	made, closed int
}

func (p *poolingFake) Pooled(int) (kube.Client, func()) {
	p.made++
	return p.fake, func() { p.closed++ }
}

// The connections of the writes are opened once for a restore, used by every batch, and closed with the cleanup.
func TestPumpKeepsItsConnectionsAcrossBatches(t *testing.T) {
	w := newWorld(t)
	w.wl.rev = 100
	pf := &poolingFake{fake: w.wl}
	st := &v1alpha1.EtcdRestoreStatus{ID: "pool1", Pump: &v1alpha1.Pump{}}
	for i := 0; i < 3; i++ {
		w.r.pumpStep(context.Background(), pf, st, 100000)
	}
	other := &v1alpha1.EtcdRestoreStatus{ID: "pool2", Pump: &v1alpha1.Pump{}}
	w.r.pumpStep(context.Background(), pf, other, 100000)
	if pf.made != 2 || pf.closed != 0 || st.Pump.Writes != 3*pumpBatchWrites {
		t.Fatalf("one set of connections for each restore, kept open: made %d closed %d writes %d", pf.made, pf.closed, st.Pump.Writes)
	}
	pumpCleanup(context.Background(), pf, "pool1")
	pumpCleanup(context.Background(), pf, "pool1")
	if pf.closed != 1 {
		t.Fatalf("closed once with the cleanup: %d", pf.closed)
	}
	pumpCleanup(context.Background(), pf, "pool2")
	w.r.pumpStep(context.Background(), pf, st, 100000)
	if pf.made != 3 {
		t.Fatalf("opened again when written again after a cleanup: %d", pf.made)
	}
	pumpCleanup(context.Background(), pf, "pool1")
}

// Two servers have an API server from before the revision was moved: the second is not touched until the Job of the
// first has ended, also while the first server's node is not Ready.
func TestRebuiltAPIServersAreRestartedOneAtATime(t *testing.T) {
	l := rebuiltWorld(t)
	l.run("r1", "none", 2)
	l.finishJobs(true)
	l.wl.put(Nodes, node("cp-two", "10.0.0.21", true, true))
	l.mgmt.put(Machines, kube.Object{"metadata": map[string]any{"name": "c1-cp-two", "namespace": "tenant", "labels": map[string]any{"cluster.x-k8s.io/cluster-name": "c1"}},
		"status": map[string]any{"nodeRef": map[string]any{"name": "cp-two"}}})
	merge(l.mgmt.objs[key(ControlPlanes, "tenant", "c1-cp")], map[string]any{"spec": map[string]any{"replicas": float64(2)}, "status": map[string]any{"readyReplicas": float64(2)}})
	apiServerPod(l, "cp-new", l.now.Add(-5*time.Minute))
	apiServerPod(l, "cp-two", l.now.Add(-3*time.Minute))
	st := l.status("r1")
	for i := 0; i < 30 && len(st.APIServerRestarts) == 0; i++ {
		st = l.run("r1", "none", 1)
	}
	count := func() (n int) {
		for _, k := range l.jobs() {
			if strings.Contains(k, "-apiserver-") {
				n++
			}
		}
		return n
	}
	if count() != 1 || st.APIServerRestarts["cp-new"] == nil || st.APIServerRestarts["cp-two"] != nil {
		t.Fatalf("the first server only: %v %+v", l.jobs(), st.APIServerRestarts)
	}
	// its node is not Ready while its API server restarts: the other server still waits
	l.wl.put(Nodes, node("cp-new", "10.0.0.20", true, false))
	st = l.run("r1", "none", 3)
	if count() != 1 || st.APIServerRestarts["cp-two"] != nil || !strings.Contains(st.Message, "kube-apiserver is restarted on cp-new") {
		t.Fatalf("one at a time: %v %+v %s", l.jobs(), st.APIServerRestarts, st.Message)
	}
	l.finishJobs(true)
	st = l.run("r1", "none", 2)
	if count() != 2 || !st.APIServerRestarts["cp-new"].Done || st.APIServerRestarts["cp-two"] == nil {
		t.Fatalf("then the second: %v %+v", l.jobs(), st.APIServerRestarts)
	}
}
