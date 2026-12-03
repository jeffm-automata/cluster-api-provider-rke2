package restore

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/api/v1alpha1"
	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/internal/kube"
)

// fake is an in-memory kube.Client.
type fake struct {
	mu      sync.Mutex
	rev     uint64                 // the cluster's revision: every write is one more
	objs    map[string]kube.Object // plural/namespace/name
	logs    map[string]string
	down    error // every call fails with this
	patches []string
	deleted []string
}

func newFake() *fake {
	return &fake{objs: map[string]kube.Object{}, logs: map[string]string{}, rev: 5000}
}
func key(r kube.Resource, ns, name string) string { return r.Plural + "/" + ns + "/" + name }
func (f *fake) put(r kube.Resource, o kube.Object) {
	f.objs[key(r, kube.Str(o, "metadata", "namespace"), kube.Str(o, "metadata", "name"))] = o
}
func (f *fake) Get(_ context.Context, r kube.Resource, ns, name string) (kube.Object, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down != nil {
		return nil, f.down
	}
	if o, ok := f.objs[key(r, ns, name)]; ok {
		return o, nil
	}
	return nil, &kube.StatusError{Code: 404, Message: name + " not found"}
}
func (f *fake) List(_ context.Context, r kube.Resource, ns, sel string) ([]kube.Object, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down != nil {
		return nil, f.down
	}
	var out []kube.Object
	for k, o := range f.objs {
		if !strings.HasPrefix(k, r.Plural+"/"+ns) {
			continue
		}
		if sel != "" {
			kv := strings.SplitN(sel, "=", 2)
			if kube.Str(o, "metadata", "labels", kv[0]) != kv[1] {
				continue
			}
		}
		out = append(out, o)
	}
	return out, nil
}
func (f *fake) Create(_ context.Context, r kube.Resource, ns string, o kube.Object) (kube.Object, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down != nil {
		return nil, f.down
	}
	k := key(r, ns, kube.Str(o, "metadata", "name"))
	if _, ok := f.objs[k]; ok {
		return nil, &kube.StatusError{Code: 409, Message: "already exists"}
	}
	f.objs[k] = o
	return f.stamp(o), nil
}

// stamp gives a written object the next revision and returns a copy with it, as the API server does.
func (f *fake) stamp(o kube.Object) kube.Object {
	if f.rev == 0 {
		return o
	}
	f.rev++
	md, _ := o["metadata"].(map[string]any)
	if md == nil {
		md = map[string]any{}
		o["metadata"] = md
	}
	md["resourceVersion"] = strconv.FormatUint(f.rev, 10)
	return kube.Object{"metadata": map[string]any{"name": md["name"], "resourceVersion": md["resourceVersion"]}}
}
func merge(dst, src map[string]any) {
	for k, v := range src {
		if m, ok := v.(map[string]any); ok {
			d, _ := dst[k].(map[string]any)
			if d == nil {
				d = map[string]any{}
			}
			merge(d, m)
			dst[k] = d
		} else if v == nil {
			delete(dst, k) // a JSON merge patch removes a key that is null
		} else {
			dst[k] = v
		}
	}
}
func (f *fake) MergePatch(_ context.Context, r kube.Resource, ns, name, _ string, p kube.Object) (kube.Object, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down != nil {
		return nil, f.down
	}
	o, ok := f.objs[key(r, ns, name)]
	if !ok {
		return nil, &kube.StatusError{Code: 404, Message: name + " not found"}
	}
	b, _ := json.Marshal(p)
	var pp map[string]any
	_ = json.Unmarshal(b, &pp)
	merge(o, pp)
	f.patches = append(f.patches, key(r, ns, name)+" "+string(b))
	if f.rev != 0 {
		return f.stamp(o), nil
	}
	return o, nil
}
func (f *fake) Delete(_ context.Context, r kube.Resource, ns, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down != nil {
		return f.down
	}
	delete(f.objs, key(r, ns, name))
	f.deleted = append(f.deleted, key(r, ns, name))
	return nil
}

// Revision implements the reading of the cluster's revision (record.go).
func (f *fake) Revision(_ context.Context, _ kube.Resource, _ string) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down != nil {
		return 0, f.down
	}
	return f.rev, nil
}
func (f *fake) PodLog(_ context.Context, _, name string, _ int) (string, error) {
	return f.logs[name], nil
}

func node(name, ip string, server, ready bool) kube.Object {
	labels := map[string]any{}
	if server {
		labels["node-role.kubernetes.io/etcd"] = "true"
	}
	st := "False"
	if ready {
		st = "True"
	}
	return kube.Object{"metadata": map[string]any{"name": name, "labels": labels},
		"status": map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": st}},
			"addresses": []any{map[string]any{"type": "InternalIP", "address": ip}}}}
}
func snap(obj, name, nodeName, loc string) kube.Object {
	return kube.Object{"metadata": map[string]any{"name": obj}, "spec": map[string]any{"snapshotName": name, "nodeName": nodeName, "location": loc}}
}

type world struct {
	t    *testing.T
	mgmt *fake
	wl   *fake
	r    *Reconciler
	now  time.Time
}

// newWorld: Cluster c1 (3 servers, 1 worker) in namespace tenant, one EtcdRestore "r1" for snapshot "snap-a".
func newWorld(t *testing.T) *world {
	w := &world{t: t, mgmt: newFake(), wl: newFake(), now: time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)}
	w.mgmt.put(Clusters, kube.Object{"metadata": map[string]any{"name": "c1", "namespace": "tenant"},
		"spec": map[string]any{"controlPlaneRef": map[string]any{"kind": "RKE2ControlPlane", "name": "c1-cp"}}})
	w.mgmt.put(Secrets, kube.Object{"metadata": map[string]any{"name": "c1-kubeconfig", "namespace": "tenant"},
		"data": map[string]any{"value": base64.StdEncoding.EncodeToString([]byte("kubeconfig"))}})
	for i, n := range []string{"cp-a", "cp-b", "cp-c", "w-a"} {
		w.wl.put(Nodes, node(n, fmt.Sprintf("10.0.0.%d", i+1), i < 3, true))
		w.mgmt.put(Machines, kube.Object{"metadata": map[string]any{"name": "m-" + n, "namespace": "tenant", "labels": map[string]any{"cluster.x-k8s.io/cluster-name": "c1"}},
			"status": map[string]any{"nodeRef": map[string]any{"name": n}}})
	}
	w.wl.put(SnapshotFile, snap("f1", "snap-a", "cp-b", "file:///var/lib/rancher/rke2/server/db/snapshots/snap-a"))
	w.wl.put(SnapshotFile, snap("f2", "snap-a", "cp-b", "s3://bucket/folder/snap-a"))
	w.wl.put(SnapshotFile, snap("f3", "snap-gone", "cp-old", "file:///var/lib/rancher/rke2/server/db/snapshots/snap-gone"))
	w.wl.put(SnapshotFile, snap("f4", "snap-s3only", "cp-old", "s3://bucket/folder/snap-s3only"))
	w.addRestore("r1", "c1", "snap-a", "")
	w.r = &Reconciler{Mgmt: w.mgmt, Workload: func([]byte) (kube.Client, error) { return w.wl, nil }, Now: func() time.Time { return w.now }}
	return w
}
func (w *world) addRestore(name, cluster, snapshot, source string) {
	w.mgmt.put(Restores, kube.Object{"metadata": map[string]any{"name": name, "namespace": "tenant", "uid": "0a1b2c3d-4e5f-" + name, "creationTimestamp": "2026-12-02T11:59:0" + name[1:] + "Z"},
		"spec": map[string]any{"clusterName": cluster, "snapshotName": snapshot, "source": source}})
}
func (w *world) status(name string) v1alpha1.EtcdRestoreStatus {
	var er v1alpha1.EtcdRestore
	b, _ := json.Marshal(w.mgmt.objs[key(Restores, "tenant", name)])
	_ = json.Unmarshal(b, &er)
	return er.Status
}

// run reconciles until the phase is reached (or a final one), at most n steps.
func (w *world) run(name, until string, n int) v1alpha1.EtcdRestoreStatus {
	for i := 0; i < n; i++ {
		st := w.status(name)
		if st.Phase == until || st.Phase == v1alpha1.PhaseSucceeded || st.Phase == v1alpha1.PhaseFailed {
			return st
		}
		if _, err := w.r.Reconcile(context.Background(), w.mgmt.objs[key(Restores, "tenant", name)]); err != nil {
			w.t.Fatalf("reconcile: %v", err)
		}
	}
	return w.status(name)
}
func (w *world) finishJobs(ok bool) {
	for k, o := range w.wl.objs {
		if strings.HasPrefix(k, "jobs/") {
			if ok {
				o["status"] = map[string]any{"succeeded": float64(1)}
			} else {
				o["status"] = map[string]any{"failed": float64(1)}
			}
		}
	}
}
func (w *world) jobs() []string {
	var out []string
	for k := range w.wl.objs {
		if strings.HasPrefix(k, "jobs/") {
			out = append(out, k)
		}
	}
	return out
}
func (w *world) paused() bool {
	p, _ := kube.Nested(w.mgmt.objs[key(Clusters, "tenant", "c1")], "spec", "paused").(bool)
	return p
}
func (w *world) cm() map[string]any {
	o := w.wl.objs[key(ConfigMaps, Namespace, ConfigMapName(w.status("r1").ID))]
	d, _ := kube.Nested(o, "data").(map[string]any)
	return d
}
func (w *world) mustFail(st v1alpha1.EtcdRestoreStatus, contains string) {
	w.t.Helper()
	if st.Phase != v1alpha1.PhaseFailed || !strings.Contains(st.Message, contains) {
		w.t.Fatalf("want Failed with %q, got %s: %s", contains, st.Phase, st.Message)
	}
	if st.CompletedAt == "" || len(st.Conditions) != 1 || st.Conditions[0].Status != "False" {
		w.t.Fatalf("a failed restore must carry completedAt and a False condition: %+v", st)
	}
	if w.paused() || st.PausedCluster {
		w.t.Fatalf("a failed restore must leave the Cluster unpaused")
	}
}

// toRestoring drives a restore to the point where "go" is written.
func (w *world) toRestoring() v1alpha1.EtcdRestoreStatus {
	w.run("r1", "none", 3) // id, validate (check Job created)
	w.finishJobs(true)
	w.run("r1", v1alpha1.PhaseArming, 3)
	w.run("r1", "none", 3) // pause, ConfigMap and Jobs
	if w.cm()["go"] != nil {
		w.t.Fatalf("go written before the servers were armed")
	}
	w.finishJobs(true)
	return w.run("r1", v1alpha1.PhaseRestoring, 3)
}

func TestWrongSnapshotNameChangesNothing(t *testing.T) {
	w := newWorld(t)
	w.mgmt.objs[key(Restores, "tenant", "r1")]["spec"].(map[string]any)["snapshotName"] = "no-such-snapshot"
	st := w.run("r1", "none", 10)
	w.mustFail(st, `no snapshot named "no-such-snapshot"`)
	if !strings.Contains(st.Message, "4 snapshots listed") || !strings.Contains(st.Message, "Nothing on the cluster was changed") {
		t.Fatalf("message: %s", st.Message)
	}
	if len(w.jobs()) != 0 || len(w.wl.patches) != 0 || st.StartedAt != "" {
		t.Fatalf("something was created on the workload cluster: %v %v", w.jobs(), w.wl.patches)
	}
}

func TestInvalidRequests(t *testing.T) {
	for _, c := range []struct{ name, cluster, snapshot, source, want string }{
		{"shell characters", "c1", "snap;reboot", "", "is not a snapshot name"},
		{"path", "c1", "../../etc/shadow", "", "is not a snapshot name"},
		{"unknown source", "c1", "snap-a", "tape", "not one of auto, local, s3"},
		{"no cluster", "c9", "snap-a", "", `no Cluster "c9" in namespace "tenant"`},
		{"file on a node that is gone", "c1", "snap-gone", "", "no snapshot named"},
		{"local wanted, only in the bucket", "c1", "snap-s3only", "local", "no snapshot named"},
	} {
		w := newWorld(t)
		w.addRestore("r1", c.cluster, c.snapshot, c.source)
		st := w.run("r1", "none", 10)
		if st.Phase != v1alpha1.PhaseFailed || !strings.Contains(st.Message, c.want) {
			t.Errorf("%s: got %s: %s", c.name, st.Phase, st.Message)
		}
		if len(w.jobs()) != 0 {
			t.Errorf("%s: Jobs created", c.name)
		}
	}
}

func TestOtherControlPlaneKindRefused(t *testing.T) {
	w := newWorld(t)
	w.mgmt.objs[key(Clusters, "tenant", "c1")]["spec"].(map[string]any)["controlPlaneRef"].(map[string]any)["kind"] = "KubeadmControlPlane"
	w.mustFail(w.run("r1", "none", 10), "only RKE2ControlPlane")
}

func TestServerNotReadyRefused(t *testing.T) {
	w := newWorld(t)
	w.wl.put(Nodes, node("cp-c", "10.0.0.3", true, false))
	w.mustFail(w.run("r1", "none", 10), `server node "cp-c" is not Ready`)
	if len(w.jobs()) != 0 {
		t.Fatal("Jobs created")
	}
}

func TestPickSnapshot(t *testing.T) {
	w := newWorld(t)
	files, _ := w.wl.List(context.Background(), SnapshotFile, "", "")
	servers := []v1alpha1.Server{{Name: "cp-a"}, {Name: "cp-b"}, {Name: "cp-c"}}
	for _, c := range []struct{ name, want, node, source, loc string }{
		{"snap-a", "auto", "cp-b", "local", "/var/lib/rancher/rke2/server/db/snapshots/snap-a"},
		{"snap-a", "local", "cp-b", "local", "/var/lib/rancher/rke2/server/db/snapshots/snap-a"},
		{"snap-a", "s3", "cp-b", "s3", "snap-a"},
		{"snap-s3only", "auto", "cp-a", "s3", "snap-s3only"},
		{"snap-gone", "auto", "", "", ""},
		{"nothing", "auto", "", "", ""},
	} {
		n, s, l := pickSnapshot(files, servers, c.name, c.want)
		if n != c.node || s != c.source || l != c.loc {
			t.Errorf("%s/%s: got %q %q %q", c.name, c.want, n, s, l)
		}
	}
}

func TestUnreadableSnapshotFailsBeforeAnyStop(t *testing.T) {
	w := newWorld(t)
	w.addRestore("r1", "c1", "snap-a", "s3")
	w.run("r1", "none", 3)
	if len(w.jobs()) != 1 {
		t.Fatalf("want the check Job, got %v", w.jobs())
	}
	w.wl.put(Pods, kube.Object{"metadata": map[string]any{"name": "check-pod", "namespace": Namespace, "labels": map[string]any{"job-name": jobName(w.status("r1").ID, "check")}}})
	w.wl.logs["check-pod"] = "the S3 store could not be listed from cp-b (rke2 etcd-snapshot ls ended with 1):\ndial tcp 10.9.9.9:9000: connect: connection refused\n"
	w.finishJobs(false)
	st := w.run("r1", "none", 5)
	w.mustFail(st, "connection refused")
	if len(w.jobs()) != 1 || st.StartedAt != "" || !strings.Contains(st.Message, "Nothing on the cluster was changed") {
		t.Fatalf("arm Jobs created or started: %v %+v", w.jobs(), st)
	}
	for _, p := range w.mgmt.patches {
		if strings.Contains(p, `"spec":{"paused"`) {
			t.Fatalf("Cluster was paused during validation: %s", p)
		}
	}
}

func TestHappyPathThreeServers(t *testing.T) {
	w := newWorld(t)
	st := w.toRestoring()
	if st.Phase != v1alpha1.PhaseRestoring || st.StartedAt == "" || !w.paused() || !st.PausedCluster {
		t.Fatalf("not restoring: %+v", st)
	}
	if w.cm()["go"] != "true" || len(w.jobs()) != 5 || len(st.Agents) != 1 || st.Agents[0] != "w-a" {
		t.Fatalf("go=%v jobs=%v", w.cm()["go"], w.jobs())
	}
	roles := map[string]string{}
	for _, s := range st.Servers {
		roles[s.Name] = s.Role
	}
	if roles["cp-b"] != "init" || roles["cp-a"] != "joiner" || roles["cp-c"] != "joiner" || len(roles) != 3 {
		t.Fatalf("roles: %v (the server that has the file must be init)", roles)
	}
	// What the init server's Job is given
	var env map[string]string
	for k, o := range w.wl.objs {
		if strings.HasPrefix(k, "jobs/") && kube.Str(o, "spec", "template", "spec", "nodeName") == "cp-b" && strings.Contains(k, "arm") {
			env = map[string]string{}
			for _, e := range kube.Slice(kube.Slice(o, "spec", "template", "spec", "containers")[0], "env") {
				env[kube.Str(e, "name")] = kube.Str(e, "value")
			}
		}
	}
	if env["ROLE"] != "init" || env["PEERS"] != "10.0.0.1 10.0.0.3" || env["INIT_IP"] != "10.0.0.2" || env["SOURCE"] != "local" ||
		env["SNAPSHOT"] != "/var/lib/rancher/rke2/server/db/snapshots/snap-a" || env["JOIN_TIMEOUT"] != "1500" || !strings.Contains(env["SCRIPT"], "--cluster-reset") {
		t.Fatalf("env of the init Job: %v", env)
	}
	// The API is away: the restore waits.
	w.wl.down = errors.New("dial tcp 10.0.0.9:6443: connect: connection refused")
	if st = w.run("r1", "none", 3); st.Phase != v1alpha1.PhaseRestoring || !strings.Contains(st.Message, "does not answer") {
		t.Fatalf("while the API is away: %+v", st)
	}
	// It is back with the snapshot's data: the Jobs and the ConfigMap of the restore are gone, a node of a machine
	// that was replaced since is back, the init server has written the result.
	w.wl.down = nil
	id := st.ID
	for k := range w.wl.objs {
		if strings.HasPrefix(k, "jobs/") || strings.HasPrefix(k, "configmaps/") {
			delete(w.wl.objs, k)
		}
	}
	w.wl.put(Nodes, node("cp-old", "10.0.0.7", true, false))
	// The init server serves the snapshot's data (the cluster is back at an older revision) and waits: it has read
	// etcd's revision when everything had stopped.
	if st.RevisionAtGo < 5000 {
		t.Fatalf("the revision at go must be kept: %+v", st)
	}
	before := st.RevisionAtGo + 30
	w.wl.rev = 3000
	w.wl.put(ConfigMaps, kube.Object{"metadata": map[string]any{"name": ConfigMapName(id), "namespace": Namespace},
		"data": map[string]any{"restored": id, "revBefore": strconv.FormatUint(before, 10)}})
	st = w.run("r1", "none", 1)
	if st.Phase != v1alpha1.PhaseRestoring || st.Pump == nil || st.Pump.Mode != "exact" || st.Pump.RevisionBefore != before || st.Pump.Target != before+pumpMarginExact ||
		st.Pump.RevisionRestored != 3001 || st.Pump.Writes == 0 || !strings.Contains(st.Message, "moving the revision forward") || w.cm()["pumped"] != nil {
		t.Fatalf("the controller must write until the revision is past what clients saw: %+v %s cm=%v", st.Pump, st.Message, w.cm())
	}
	for i := 0; i < 50 && w.cm()["pumped"] == nil; i++ {
		st = w.run("r1", "none", 1)
	}
	if w.cm()["pumped"] != id || st.Pump.Result != "reached" || st.Pump.Revision < st.Pump.Target || st.Pump.DoneAt == "" || w.wl.rev < before+pumpMarginExact {
		t.Fatalf("the init server is told only when the target is reached: %+v cm=%v rev=%d", st.Pump, w.cm(), w.wl.rev)
	}
	for k := range w.wl.objs {
		if strings.Contains(k, "e3-restore-pump-") {
			t.Fatalf("the ConfigMaps the writes went to must be removed: %s", k)
		}
	}
	writes := st.Pump.Writes
	if st = w.run("r1", "none", 2); st.Pump.Writes != writes || !strings.Contains(st.Message, "restarts its kube-apiserver") {
		t.Fatalf("nothing more is written while the init server restarts its API server: %+v %s", st.Pump, st.Message)
	}
	w.cm()["resetDone"], w.cm()["pumpSeen"], w.cm()["node.cp-b"] = id, id, "ok"
	if st = w.run("r1", "none", 2); st.Phase != v1alpha1.PhaseRestoring || !strings.Contains(st.Message, "1 of 3 servers") {
		t.Fatalf("after the reset: %+v", st)
	}
	w.cm()["node.cp-a"], w.cm()["node.cp-c"] = "ok", "ok"
	if st = w.run("r1", "none", 4); st.Phase != v1alpha1.PhaseVerifying || !st.AgentsMarked || !strings.Contains(st.Message, "rke2-agent not restarted yet on: w-a") {
		t.Fatalf("must mark the agent and wait for its restart: %+v", st)
	}
	if kube.Str(w.wl.objs[key(Nodes, "", "w-a")], "metadata", "annotations", Annotation) != st.ID {
		t.Fatalf("the agent's Node must carry the mark")
	}
	// The agent answers; its node is not Ready for a moment.
	wa := node("w-a", "10.0.0.4", false, false)
	wa["metadata"].(map[string]any)["annotations"] = map[string]any{Annotation: "done-" + st.ID}
	w.wl.put(Nodes, wa)
	if st = w.run("r1", "none", 2); st.Phase != v1alpha1.PhaseVerifying || !strings.Contains(st.Message, "not Ready: w-a") {
		t.Fatalf("verifying: %+v", st)
	}
	wa["status"] = node("w-a", "10.0.0.4", false, true)["status"]
	st = w.run("r1", "none", 3)
	if a := kube.Nested(w.wl.objs[key(Nodes, "", "w-a")], "metadata", "annotations", Annotation); a != nil {
		t.Fatalf("the mark must be removed at the end: %v", a)
	}
	if st.Phase != v1alpha1.PhaseSucceeded || w.paused() || st.PausedCluster || st.CompletedAt == "" || st.Conditions[0].Status != "True" {
		t.Fatalf("end: %+v paused=%v", st, w.paused())
	}
	if len(st.RemovedNodes) != 1 || st.RemovedNodes[0] != "cp-old" || !strings.Contains(st.Message, "4 nodes Ready") {
		t.Fatalf("the node no Machine claims must be removed, and only it: %+v", st)
	}
	if !strings.Contains(st.Message, "the revision was moved from 3001 to ") || !strings.Contains(st.Message, fmt.Sprintf("before the restore it was %d", before)) || strings.Contains(st.Message, "WARNING") {
		t.Fatalf("the end must say what happened to the revision: %s", st.Message)
	}
	// A final restore is never run again.
	n := len(w.mgmt.patches)
	w.run("r1", "none", 3)
	if len(w.mgmt.patches) != n {
		t.Fatal("a final restore was touched")
	}
}

func TestArmFailureAbortsBeforeAnyStop(t *testing.T) {
	w := newWorld(t)
	w.run("r1", "none", 3)
	w.finishJobs(true)
	w.run("r1", v1alpha1.PhaseArming, 3)
	w.run("r1", "none", 3)
	w.finishJobs(false)
	st := w.run("r1", "none", 3)
	w.mustFail(st, "could not be prepared")
	if w.cm()["abort"] != "true" || w.cm()["go"] != nil || st.StartedAt != "" {
		t.Fatalf("abort=%v go=%v", w.cm()["abort"], w.cm()["go"])
	}
}

func TestArmTimeoutAborts(t *testing.T) {
	w := newWorld(t)
	w.run("r1", "none", 3)
	w.finishJobs(true)
	w.run("r1", v1alpha1.PhaseArming, 3)
	w.run("r1", "none", 3)
	for k, o := range w.wl.objs { // one Job never finishes
		if strings.HasPrefix(k, "jobs/") && strings.HasSuffix(k, "arm-2") {
			delete(o, "status")
		} else if strings.HasPrefix(k, "jobs/") {
			o["status"] = map[string]any{"succeeded": float64(1)}
		}
	}
	w.now = w.now.Add(armLimit + time.Second)
	st := w.run("r1", "none", 3)
	w.mustFail(st, "only 3 of 4 nodes were prepared")
	if w.cm()["abort"] != "true" || w.cm()["go"] != nil {
		t.Fatalf("abort=%v go=%v", w.cm()["abort"], w.cm()["go"])
	}
}

func TestResetFailedOnInitServer(t *testing.T) {
	w := newWorld(t)
	w.toRestoring()
	// The old cluster is back: the ConfigMap still has "go", and the init server reports why.
	w.cm()["node.cp-b"] = "failed: etcd: snapshot path does not exist: /x; the etcd directory from before was put back and rke2-server started again"
	st := w.run("r1", "none", 3)
	w.mustFail(st, "snapshot path does not exist")
	if !strings.Contains(st.Message, "The cluster runs with the data from before") {
		t.Fatalf("message: %s", st.Message)
	}
}

func TestJoinerDidNotComeBack(t *testing.T) {
	w := newWorld(t)
	st := w.toRestoring()
	d := w.cm()
	d["resetDone"], d["node.cp-a"], d["node.cp-b"] = st.ID, "ok", "ok"
	d["node.cp-c"] = "failed: rke2-server did not bring node cp-c to Ready within 900s after rejoining"
	st = w.run("r1", "none", 3)
	w.mustFail(st, "etcd was restored from snap-a, but not every server came back: cp-c")
}

func TestNoResultWithinLimit(t *testing.T) {
	w := newWorld(t)
	w.toRestoring()
	w.wl.down = errors.New("connection refused")
	w.now = w.now.Add(5 * time.Hour) // the limit includes the time the controller may write to move the revision
	st := w.run("r1", "none", 3)
	w.mustFail(st, "no result within")
	if !strings.Contains(st.Message, "does not answer") {
		t.Fatalf("message: %s", st.Message)
	}
}

func TestSecondRestoreOfTheSameClusterRefused(t *testing.T) {
	w := newWorld(t)
	w.toRestoring()
	w.addRestore("r2", "c1", "snap-a", "")
	st := w.run("r2", "none", 5)
	if st.Phase != v1alpha1.PhaseFailed || !strings.Contains(st.Message, `restore "r1" of the same cluster is still running`) {
		t.Fatalf("r2: %+v", st)
	}
	if w.status("r1").Phase != v1alpha1.PhaseRestoring || !w.paused() {
		t.Fatal("the running restore was disturbed")
	}
}

// An unreachable cluster used to fail after the validate limit ("an in-place restore needs a running control
// plane"). It is now handed to the control plane provider (rebuild_test.go); what stays is that it waits first and
// that it fails with nothing changed when the control plane cannot be rebuilt from a snapshot.
func TestUnreachableClusterWaitsThenFailsWithoutAControlPlaneObject(t *testing.T) {
	w := newWorld(t)
	w.wl.down = errors.New("dial tcp: i/o timeout")
	st := w.run("r1", "none", 5)
	if st.Phase != v1alpha1.PhaseValidating || !strings.Contains(st.Message, "waiting") {
		t.Fatalf("must wait first: %+v", st)
	}
	w.now = w.now.Add(validateLimit + time.Second)
	w.mustFail(w.run("r1", "none", 3), "API does not answer")
	for _, p := range w.mgmt.patches {
		if !strings.HasPrefix(p, "etcdrestores/") {
			t.Fatalf("only the restore's own status may be written: %v", w.mgmt.patches)
		}
	}
}

func TestUnpauseIsRetried(t *testing.T) {
	w := newWorld(t)
	w.toRestoring()
	w.cm()["node.cp-b"] = "failed: x"
	w.mgmt.down = errors.New("management API away")
	if _, err := w.r.Reconcile(context.Background(), w.mgmt.objs[key(Restores, "tenant", "r1")]); err == nil {
		t.Fatal("want the status write to fail")
	}
	w.mgmt.down = nil
	if st := w.status("r1"); st.Phase != v1alpha1.PhaseRestoring {
		t.Fatalf("must not be final while the Cluster is paused: %+v", st)
	}
	w.mustFail(w.run("r1", "none", 3), "failed: x")
}

func TestNodeScriptIsEmbeddedAndSound(t *testing.T) {
	for _, want := range []string{"--cluster-reset", "--etcd-s3=false", "/^server:/d", "resetDone", "etcd-before",
		"etcd_debugging_mvcc_current_revision", "restored=$ID", "revBefore=", "cmkey kc pumped", "restart_apiserver ||", "pumpSeen"} {
		if !strings.Contains(nodeScript, want) {
			t.Errorf("node script lacks %q", want)
		}
	}
}

func TestDeletedWhileRunningUnpauses(t *testing.T) {
	w := newWorld(t)
	w.toRestoring()
	o := w.mgmt.objs[key(Restores, "tenant", "r1")]
	fin, _ := kube.Nested(o, "metadata", "finalizers").([]any)
	if len(fin) != 1 || fin[0] != v1alpha1.Finalizer || !w.paused() {
		t.Fatalf("a restore that paused the Cluster must hold the finalizer: %v", fin)
	}
	o["metadata"].(map[string]any)["deletionTimestamp"] = "2026-12-02T12:30:00Z"
	if _, err := w.r.Reconcile(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	fin, _ = kube.Nested(o, "metadata", "finalizers").([]any)
	if w.paused() || len(fin) != 0 {
		t.Fatalf("after deletion: paused=%v finalizers=%v", w.paused(), fin)
	}
}

func TestDeletedWhileArmingTellsUnitsToLeave(t *testing.T) {
	w := newWorld(t)
	w.run("r1", "none", 3)
	w.finishJobs(true)
	w.run("r1", v1alpha1.PhaseArming, 3)
	w.run("r1", "none", 3) // paused, Jobs created, not all armed
	for k, o := range w.wl.objs {
		if strings.HasPrefix(k, "jobs/") && strings.Contains(k, "arm") {
			delete(o, "status")
		}
	}
	o := w.mgmt.objs[key(Restores, "tenant", "r1")]
	o["metadata"].(map[string]any)["deletionTimestamp"] = "2026-12-02T12:30:00Z"
	if _, err := w.r.Reconcile(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	if w.paused() || w.cm()["abort"] != "true" || w.cm()["go"] != nil {
		t.Fatalf("paused=%v cm=%v", w.paused(), w.cm())
	}
}

func TestInitServerReportIsWaitedFor(t *testing.T) {
	w := newWorld(t)
	w.toRestoring()
	// A joiner fell back and says so first; the init server's reason comes a little later.
	w.cm()["node.cp-a"] = "failed: the init server did not finish within 240s; rke2-server started again with the data from before"
	st := w.run("r1", "none", 2)
	if st.Phase != v1alpha1.PhaseRestoring || !strings.Contains(st.Message, "waiting for the report of cp-b") {
		t.Fatalf("must wait for the init server: %+v", st)
	}
	w.cm()["node.cp-b"] = "failed: snapshot missing hash but --skip-hash-check=false; the etcd directory from before was put back and rke2-server started again"
	st = w.run("r1", "none", 2)
	w.mustFail(st, "cp-b: failed: snapshot missing hash")
}

func TestInitServerReportNeverComes(t *testing.T) {
	w := newWorld(t)
	w.toRestoring()
	w.cm()["node.cp-a"] = "failed: the init server did not finish within 240s"
	w.run("r1", "none", 2)
	w.now = w.now.Add(initReportGrace + time.Second)
	w.mustFail(w.run("r1", "none", 2), "cp-a: failed: the init server did not finish")
}
