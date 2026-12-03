package restore

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/api/v1alpha1"
	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/internal/kube"
	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/internal/s3check"
)

type lostWorld struct {
	*world
	heads   []string
	target  s3check.Target
	code    int
	headErr error
}

// newLostWorld: the world of newWorld, but the cluster's API does not answer; the control plane c1-cp has an S3 target.
func newLostWorld(t *testing.T) *lostWorld {
	l := &lostWorld{world: newWorld(t), code: 200}
	l.wl.down = errors.New("dial tcp 192.0.2.10:6443: connect: no route to host")
	b64 := func(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }
	l.mgmt.put(ControlPlanes, kube.Object{"metadata": map[string]any{"name": "c1-cp", "namespace": "tenant"},
		"spec": map[string]any{"replicas": float64(3), "serverConfig": map[string]any{"etcd": map[string]any{"backupConfig": map[string]any{"s3": map[string]any{
			"endpoint": "192.0.2.50:9000", "bucket": "snapshots", "folder": "c1", "enforceSslVerify": true,
			"s3CredentialSecret": map[string]any{"name": "c1-s3", "namespace": "tenant"}, "endpointCAsecret": map[string]any{"name": "c1-s3-ca"},
		}}}}},
		"status": map[string]any{"readyReplicas": float64(0)}})
	l.mgmt.put(Secrets, kube.Object{"metadata": map[string]any{"name": "c1-s3", "namespace": "tenant"},
		"data": map[string]any{"aws_access_key_id": b64("AK"), "aws_secret_access_key": b64("SK")}})
	l.mgmt.put(Secrets, kube.Object{"metadata": map[string]any{"name": "c1-s3-ca", "namespace": "tenant"}, "data": map[string]any{"ca.pem": b64("PEM")}})
	l.r.S3Head = func(_ context.Context, target s3check.Target, object string) (int, error) {
		l.heads = append(l.heads, object)
		l.target = target
		return l.code, l.headErr
	}
	return l
}

func (l *lostWorld) annotation(name string) string {
	return kube.Str(l.mgmt.objs[key(ControlPlanes, "tenant", "c1-cp")], "metadata", "annotations", name)
}

func (l *lostWorld) provider(phase, message string) {
	st, _ := json.Marshal(map[string]string{"id": l.status("r1").ID, "phase": phase, "message": message, "machine": "c1-cp-new"})
	cp := l.mgmt.objs[key(ControlPlanes, "tenant", "c1-cp")]
	merge(cp, map[string]any{"metadata": map[string]any{"annotations": map[string]any{StatusAnnotation: string(st)}}})
}

// toRebuilding lets the API stay away for longer than the grace and reconciles until the request is written.
func (l *lostWorld) toRebuilding() v1alpha1.EtcdRestoreStatus {
	l.run("r1", "none", 3)
	l.now = l.now.Add(apiDownGrace + time.Second)
	return l.run("r1", v1alpha1.PhaseRebuilding, 3)
}

func TestLostControlPlaneWaitsBeforeAskingForARebuild(t *testing.T) {
	l := newLostWorld(t)
	st := l.run("r1", "none", 4)
	if st.Phase != v1alpha1.PhaseValidating || st.APIDownSince == "" || l.annotation(RequestAnnotation) != "" || len(l.heads) != 0 {
		t.Fatalf("within the grace nothing may be asked: %+v annotation=%q heads=%v", st, l.annotation(RequestAnnotation), l.heads)
	}
	// The API comes back within the grace: the restore goes on in place, as if nothing had happened.
	l.wl.down = nil
	st = l.run("r1", "none", 2)
	if st.APIDownSince != "" || !st.CheckCreated || l.annotation(RequestAnnotation) != "" {
		t.Fatalf("an API that answers again must lead to the in-place restore: %+v", st)
	}
}

func TestLostControlPlaneRequestsARebuild(t *testing.T) {
	l := newLostWorld(t)
	st := l.toRebuilding()
	if st.Phase != v1alpha1.PhaseRebuilding || st.ControlPlane != "c1-cp" || st.SnapshotChecked != "found" || st.Source != v1alpha1.SourceS3 {
		t.Fatalf("status: %+v", st)
	}
	var req providerRequest
	if err := json.Unmarshal([]byte(l.annotation(RequestAnnotation)), &req); err != nil || req.ID != st.ID || req.SnapshotName != "snap-a" || req.ConfirmControlPlaneLost {
		t.Fatalf("request annotation %q (%v)", l.annotation(RequestAnnotation), err)
	}
	want := s3check.Target{Endpoint: "192.0.2.50:9000", Bucket: "snapshots", Folder: "c1", AccessKey: "AK", SecretKey: "SK", CA: []byte("PEM")}
	if len(l.heads) != 1 || l.heads[0] != "snap-a" || l.target.Endpoint != want.Endpoint || l.target.Bucket != want.Bucket || l.target.Folder != want.Folder ||
		l.target.AccessKey != "AK" || l.target.SecretKey != "SK" || string(l.target.CA) != "PEM" || l.target.SkipVerify {
		t.Fatalf("the bucket must be asked once with the cluster's own settings: %v %+v", l.heads, l.target)
	}
	if l.paused() {
		t.Fatal("the Cluster must not be paused: the control plane provider has to reconcile it")
	}
	if len(l.wl.patches) != 0 || len(l.jobs()) != 0 {
		t.Fatal("nothing can have been written to a cluster that does not answer")
	}
	fin, _ := kube.Nested(l.mgmt.objs[key(Restores, "tenant", "r1")], "metadata", "finalizers").([]any)
	if len(fin) != 1 {
		t.Fatalf("the finalizer keeps the object while its request is on the control plane: %v", fin)
	}
}

func TestLostControlPlaneConfirmationIsPassedOn(t *testing.T) {
	l := newLostWorld(t)
	l.mgmt.objs[key(Restores, "tenant", "r1")]["spec"].(map[string]any)["controlPlaneLost"] = true
	l.toRebuilding()
	var req providerRequest
	_ = json.Unmarshal([]byte(l.annotation(RequestAnnotation)), &req)
	if !req.ConfirmControlPlaneLost {
		t.Fatalf("controlPlaneLost must become confirmControlPlaneLost: %q", l.annotation(RequestAnnotation))
	}
}

func TestLostControlPlaneFailsBeforeAnythingIsAsked(t *testing.T) {
	for name, c := range map[string]struct {
		change func(l *lostWorld)
		want   string
		heads  int
	}{
		"wrong snapshot name": {func(l *lostWorld) { l.code = 404 }, "has no object for snapshot", 1},
		"S3 unreachable":      {func(l *lostWorld) { l.headErr = errors.New("dial tcp 192.0.2.50:9000: connect: connection refused") }, "connection refused", 1},
		"S3 refuses":          {func(l *lostWorld) { l.code = 403 }, "refuses the cluster's credentials", 1},
		"source local": {func(l *lostWorld) {
			l.mgmt.objs[key(Restores, "tenant", "r1")]["spec"].(map[string]any)["source"] = "local"
		}, "source is local", 0},
		"no S3 target": {func(l *lostWorld) {
			delete(l.mgmt.objs[key(ControlPlanes, "tenant", "c1-cp")]["spec"].(map[string]any), "serverConfig")
		}, "no S3 target", 0},
		"no credentials Secret": {func(l *lostWorld) { delete(l.mgmt.objs, key(Secrets, "tenant", "c1-s3")) }, "c1-s3", 0},
		"provider busy with another restore": {func(l *lostWorld) {
			merge(l.mgmt.objs[key(ControlPlanes, "tenant", "c1-cp")], map[string]any{"metadata": map[string]any{"annotations": map[string]any{
				StatusAnnotation: `{"id":"other","phase":"Restoring"}`}}})
		}, "busy with restore", 0},
	} {
		t.Run(name, func(t *testing.T) {
			l := newLostWorld(t)
			l.t = t
			c.change(l)
			st := l.toRebuilding()
			l.mustFail(st, c.want)
			if !strings.Contains(st.Message, "Nothing on the cluster was changed") {
				t.Errorf("message: %s", st.Message)
			}
			if l.annotation(RequestAnnotation) != "" || len(l.heads) != c.heads {
				t.Errorf("no request may be written (annotation %q), heads %d want %d", l.annotation(RequestAnnotation), len(l.heads), c.heads)
			}
		})
	}
}

func TestLostControlPlaneSkipSnapshotCheck(t *testing.T) {
	l := newLostWorld(t)
	l.headErr = errors.New("no route")
	l.mgmt.objs[key(Restores, "tenant", "r1")]["spec"].(map[string]any)["skipSnapshotCheck"] = true
	st := l.toRebuilding()
	if st.Phase != v1alpha1.PhaseRebuilding || st.SnapshotChecked != "skipped" || len(l.heads) != 0 {
		t.Fatalf("%+v heads=%v", st, l.heads)
	}
}

func TestProviderWithoutRestoreSupport(t *testing.T) {
	l := newLostWorld(t)
	l.toRebuilding()
	st := l.run("r1", "none", 3)
	if st.Phase != v1alpha1.PhaseRebuilding {
		t.Fatalf("must wait for the provider: %+v", st)
	}
	l.now = l.now.Add(providerAcceptLimit + time.Second)
	l.mustFail(l.run("r1", "none", 3), "no restore support")
	if l.annotation(RequestAnnotation) != "" {
		t.Fatal("the request must be removed from the control plane")
	}
}

func TestProviderRefuses(t *testing.T) {
	l := newLostWorld(t)
	l.toRebuilding()
	l.provider("Checking", "probe 2 of at least 5")
	st := l.run("r1", "none", 2)
	if st.Phase != v1alpha1.PhaseRebuilding || st.Rebuild == nil || st.Rebuild.Phase != "Checking" || !strings.Contains(st.Message, "probe 2") {
		t.Fatalf("the provider's progress must be mirrored: %+v", st)
	}
	l.provider("Refused", "the API server of the cluster answers at 192.0.2.10:6443: a control plane that answers is never rebuilt. Nothing was changed.")
	l.mustFail(l.run("r1", "none", 3), "never rebuilt")
	if l.annotation(RequestAnnotation) != "" {
		t.Fatal("the request must be removed from the control plane")
	}
}

func TestProviderFails(t *testing.T) {
	l := newLostWorld(t)
	l.toRebuilding()
	l.provider("Failed", "machine c1-cp-new did not bring up the restored cluster within 30m0s")
	l.mustFail(l.run("r1", "none", 3), "did not bring up")
}

func TestRebuiltClusterIsVerified(t *testing.T) {
	l := newLostWorld(t)
	l.toRebuilding()
	l.provider("Restoring", "machine c1-cp-new restores snapshot snap-a")
	l.run("r1", "none", 2)
	l.provider("Completed", "snapshot snap-a was restored on machine c1-cp-new")
	st := l.run("r1", v1alpha1.PhaseVerifying, 3)
	if st.Phase != v1alpha1.PhaseVerifying || !st.Rebuilt || l.annotation(RequestAnnotation) != "" {
		t.Fatalf("after Completed: %+v annotation=%q", st, l.annotation(RequestAnnotation))
	}
	// The restored cluster: the old servers' Nodes are in the snapshot but their Machines are gone; one new server;
	// the worker has not come back yet.
	l.wl.down = nil
	old := func(n kube.Object) kube.Object {
		n["metadata"].(map[string]any)["creationTimestamp"] = "2026-12-02T09:00:00Z"
		return n
	}
	lease := func(name string, renewed time.Time) {
		l.wl.put(Leases, kube.Object{"metadata": map[string]any{"name": name, "namespace": "kube-node-lease"},
			"spec": map[string]any{"renewTime": renewed.UTC().Format("2006-01-02T15:04:05.000000Z")}})
	}
	for _, n := range []string{"cp-a", "cp-b", "cp-c"} {
		l.wl.put(Nodes, old(node(n, "10.0.0.9", true, false)))
		delete(l.mgmt.objs, key(Machines, "tenant", "m-"+n))
	}
	l.wl.put(Nodes, node("cp-new", "10.0.0.20", true, true))
	// The worker's Node is Ready in the snapshot, but its kubelet has not found the new servers yet: the lease is old.
	l.wl.put(Nodes, old(node("w-a", "10.0.0.4", false, true)))
	lease("w-a", l.now.Add(-30*time.Minute))
	// A server that is joining: its Node exists, not Ready, and its Machine has no node reference yet.
	joining := node("cp-join", "10.0.0.21", true, false)
	joining["metadata"].(map[string]any)["creationTimestamp"] = l.now.Add(time.Minute).UTC().Format(time.RFC3339)
	l.wl.put(Nodes, joining)
	l.mgmt.put(Machines, kube.Object{"metadata": map[string]any{"name": "c1-cp-new", "namespace": "tenant", "labels": map[string]any{"cluster.x-k8s.io/cluster-name": "c1"}},
		"status": map[string]any{"nodeRef": map[string]any{"name": "cp-new"}}})
	st = l.run("r1", "none", 2)
	if !strings.Contains(st.Message, "have not come back yet: w-a") || len(l.jobs()) != 0 {
		t.Fatalf("no Job for an agent whose kubelet has not renewed its lease since the rebuild: %s %v", st.Message, l.jobs())
	}
	l.now = l.now.Add(5 * time.Minute)
	lease("w-a", l.now)
	st = l.run("r1", "none", 2)
	if len(l.jobs()) != 1 || st.AgentsRestarted || len(st.Agents) != 1 || st.Agents[0] != "w-a" {
		t.Fatalf("one Job restarts rke2-agent on the worker: %v %+v", l.jobs(), st)
	}
	job := l.wl.objs[l.jobs()[0]]
	script, _ := json.Marshal(job)
	if d, _ := kube.Nested(job, "spec", "activeDeadlineSeconds").(int); d != agentRestartDeadline {
		t.Fatalf("deadline of the Job: %v", kube.Nested(job, "spec", "activeDeadlineSeconds"))
	}
	if !strings.Contains(string(script), "systemctl restart rke2-agent") || kube.Str(job, "spec", "template", "spec", "nodeName") != "w-a" {
		t.Fatalf("job: %s", script)
	}
	// A Job that does not start: the kubelet of the kept worker is behind a revision of the cluster that is gone. The
	// Job is replaced by a new one, and the controller writes to move the revision forward until one is started.
	first := l.jobs()[0]
	l.wl.rev = 3000
	l.now = l.now.Add(agentRetryEvery + time.Second)
	if st = l.run("r1", "none", 1); !strings.Contains(st.Message, "moves the revision forward (from 3001 to ") || !strings.Contains(st.Message, "w-a: Job 2") ||
		st.Pump == nil || st.Pump.Mode != "observed" || st.Pump.Target != 0 || st.Pump.Writes < 2 || st.Pump.Revision <= 3001 {
		t.Fatalf("message: %s pump: %+v", st.Message, st.Pump)
	}
	if st = l.run("r1", "none", 1); len(l.jobs()) != 1 || l.jobs()[0] == first || !strings.HasSuffix(l.jobs()[0], "-agent-restart-0-2") || st.AgentRestarts["w-a"].Attempt != 2 {
		t.Fatalf("the Job that did not start is replaced by a second one: %v %+v", l.jobs(), st.AgentRestarts["w-a"])
	}
	observed := st.Pump.Revision
	// The kubelet starts the second Job: its revision is passed. A margin more is written for the other clients on the
	// node, then the kube-apiserver of the restore machine (started before that) is restarted.
	l.finishJobs(true)
	l.wl.put(Pods, kube.Object{"metadata": map[string]any{"name": "kube-apiserver-cp-new", "namespace": Namespace},
		"status": map[string]any{"containerStatuses": []any{map[string]any{"name": "kube-apiserver", "state": map[string]any{"running": map[string]any{"startedAt": l.now.Add(-10 * time.Minute).UTC().Format(time.RFC3339)}}}}}})
	for i := 0; i < 50 && (st.Pump.Result == "" || len(st.APIServerRestarts) == 0); i++ {
		st = l.run("r1", "none", 1)
	}
	if !st.AgentsRestarted || st.Pump.Result != "reached" || st.Pump.Target < observed+pumpMarginObserved || st.Pump.Revision < st.Pump.Target || st.Pump.DoneAt == "" {
		t.Fatalf("a margin is written after the kubelet answered: %+v", st.Pump)
	}
	if ar := st.APIServerRestarts["cp-new"]; ar == nil || ar.Done || !strings.Contains(st.Message, "kube-apiserver is restarted on cp-new") || len(l.jobs()) != 2 {
		t.Fatalf("the API server from before the revision was moved is restarted: %+v %s %v", st.APIServerRestarts, st.Message, l.jobs())
	}
	for _, k := range l.jobs() {
		if strings.Contains(k, "-apiserver-") {
			j, _ := json.Marshal(l.wl.objs[k])
			if !strings.Contains(string(j), "kill -TERM") || !strings.Contains(string(j), "/readyz") || kube.Str(l.wl.objs[k], "spec", "template", "spec", "nodeName") != "cp-new" {
				t.Fatalf("job: %s", j)
			}
		}
	}
	l.finishJobs(true)
	st = l.run("r1", "none", 3)
	if !st.APIServerRestarts["cp-new"].Done || st.Phase != v1alpha1.PhaseVerifying || !strings.Contains(st.Message, "not Ready: cp-join") {
		t.Fatalf("waits for the node that is joining: %+v", st)
	}
	for _, n := range []string{"cp-a", "cp-b", "cp-c"} {
		if _, ok := l.wl.objs[key(Nodes, "", n)]; ok {
			t.Fatalf("node %s of a machine that is gone must be removed", n)
		}
	}
	if _, ok := l.wl.objs[key(Nodes, "", "cp-join")]; !ok {
		t.Fatal("the node of a machine that is joining must not be removed")
	}
	l.wl.put(Nodes, node("cp-join", "10.0.0.21", true, true))
	if st = l.run("r1", "none", 2); st.Phase != v1alpha1.PhaseVerifying || !strings.Contains(st.Message, "0 of 3 control plane machines") {
		t.Fatalf("waits for the whole control plane: %+v", st)
	}
	merge(l.mgmt.objs[key(ControlPlanes, "tenant", "c1-cp")], map[string]any{"status": map[string]any{"readyReplicas": float64(3)}})
	l.mgmt.put(Machines, kube.Object{"metadata": map[string]any{"name": "c1-cp-join", "namespace": "tenant", "labels": map[string]any{"cluster.x-k8s.io/cluster-name": "c1"}}})
	if st = l.run("r1", "none", 2); st.Phase != v1alpha1.PhaseVerifying || !strings.Contains(st.Message, "c1-cp-join has no node") {
		t.Fatalf("a machine without a node is waited for: %+v", st)
	}
	delete(l.mgmt.objs, key(Machines, "tenant", "c1-cp-join"))
	st = l.run("r1", "none", 3)
	if st.Phase != v1alpha1.PhaseSucceeded || !strings.Contains(st.Message, "rebuilt from snap-a") || !strings.Contains(st.Message, "c1-cp-new") || len(st.RemovedNodes) != 3 {
		t.Fatalf("end: %+v", st)
	}
	if !strings.Contains(st.Message, "the revision was moved from 3001 to ") || !strings.Contains(st.Message, "until the kubelet of every kept node started a new pod") {
		t.Fatalf("the end must say what happened to the revision: %s", st.Message)
	}
	for k := range l.wl.objs {
		if strings.Contains(k, "e3-restore-pump-") {
			t.Fatalf("the ConfigMaps the writes went to must be removed: %s", k)
		}
	}
}

func TestRebuiltAgentRestartFails(t *testing.T) {
	l := newLostWorld(t)
	l.toRebuilding()
	l.provider("Completed", "done")
	l.run("r1", v1alpha1.PhaseVerifying, 3)
	l.wl.down = nil
	l.now = l.now.Add(time.Minute)
	l.wl.put(Leases, kube.Object{"metadata": map[string]any{"name": "w-a", "namespace": "kube-node-lease"},
		"spec": map[string]any{"renewTime": l.now.UTC().Format("2006-01-02T15:04:05.000000Z")}})
	l.run("r1", "none", 2)
	l.finishJobs(false)
	l.mustFail(l.run("r1", "none", 3), "by hand")
}

// A worker that was kept through the loss: its kubelet does not see the first Jobs (lab, 2026-12-03). Each Job whose
// pod is not started is replaced; a Job whose pod the kubelet has taken up is left alone; after the limit the restore
// fails and says what to do by hand.
func TestRebuiltAgentRestartIsTriedAgainUntilTheKubeletStartsAJob(t *testing.T) {
	l := newLostWorld(t)
	l.toRebuilding()
	l.provider("Completed", "done")
	l.run("r1", v1alpha1.PhaseVerifying, 3)
	l.wl.down = nil
	l.now = l.now.Add(time.Minute)
	l.wl.put(Leases, kube.Object{"metadata": map[string]any{"name": "w-a", "namespace": "kube-node-lease"},
		"spec": map[string]any{"renewTime": l.now.UTC().Format("2006-01-02T15:04:05.000000Z")}})
	pod := func(job string, status map[string]any) {
		l.wl.put(Pods, kube.Object{"metadata": map[string]any{"name": job + "-x", "namespace": Namespace, "labels": map[string]any{"job-name": job}}, "status": status})
	}
	name := func(k string) string { return strings.TrimPrefix(k, "jobs/"+Namespace+"/") }
	st := l.run("r1", "none", 2)
	if len(l.jobs()) != 1 || !strings.HasSuffix(l.jobs()[0], "-agent-restart-0-1") {
		t.Fatalf("first Job: %v", l.jobs())
	}
	pod(name(l.jobs()[0]), map[string]any{"phase": "Pending"})
	// Not yet: the Job is younger than the retry interval
	l.now = l.now.Add(agentRetryEvery - 5*time.Second)
	if st = l.run("r1", "none", 1); st.AgentRestarts["w-a"].Attempt != 1 || len(l.jobs()) != 1 {
		t.Fatalf("a young Job is left alone: %+v %v", st.AgentRestarts["w-a"], l.jobs())
	}
	for want := 2; want <= 4; want++ {
		l.now = l.now.Add(agentRetryEvery + time.Second)
		st = l.run("r1", "none", 2)
		if st.AgentRestarts["w-a"].Attempt != want || len(l.jobs()) != 1 || !strings.HasSuffix(l.jobs()[0], fmt.Sprintf("-agent-restart-0-%d", want)) {
			t.Fatalf("Job %d replaces the one that did not start: %+v %v", want, st.AgentRestarts["w-a"], l.jobs())
		}
		if !strings.Contains(st.Message, fmt.Sprintf("w-a: Job %d", want)) || st.Phase != v1alpha1.PhaseVerifying {
			t.Fatalf("message: %s", st.Message)
		}
		pod(name(l.jobs()[0]), map[string]any{"phase": "Pending"})
	}
	// The kubelet has taken up the pod of the fourth Job: it is not replaced, however long it runs
	pod(name(l.jobs()[0]), map[string]any{"phase": "Pending", "startTime": "2026-12-03T09:30:00Z"})
	l.now = l.now.Add(3 * agentRetryEvery)
	if st = l.run("r1", "none", 2); st.AgentRestarts["w-a"].Attempt != 4 || len(l.jobs()) != 1 {
		t.Fatalf("a Job whose pod was started is left alone: %+v %v", st.AgentRestarts["w-a"], l.jobs())
	}
	script, _ := json.Marshal(l.wl.objs[l.jobs()[0]])
	if !strings.Contains(string(script), "agent-restarted-$ID") {
		t.Fatalf("the restart is marked on the node, so that a second pod does not restart the agent again: %s", script)
	}
	l.finishJobs(true)
	if st = l.run("r1", "none", 2); !st.AgentsRestarted || !st.AgentRestarts["w-a"].Done {
		t.Fatalf("restarted: %+v", st)
	}
}

func TestRebuiltAgentRestartGivesUpAndSaysWhatToDo(t *testing.T) {
	l := newLostWorld(t)
	l.toRebuilding()
	l.provider("Completed", "done")
	l.run("r1", v1alpha1.PhaseVerifying, 3)
	l.wl.down = nil
	l.now = l.now.Add(time.Minute)
	l.wl.put(Leases, kube.Object{"metadata": map[string]any{"name": "w-a", "namespace": "kube-node-lease"},
		"spec": map[string]any{"renewTime": l.now.UTC().Format("2006-01-02T15:04:05.000000Z")}})
	l.run("r1", "none", 2)
	l.now = l.now.Add(agentRestartGiveUp)
	st := l.run("r1", "none", 2)
	l.mustFail(st, "by hand")
	if !strings.HasPrefix(st.Message, "the control plane was rebuilt from snap-a, but rke2-agent could not be restarted on w-a: its kubelet started none of 1 Jobs") || !strings.Contains(st.Message, "replace the worker machine") {
		t.Fatalf("message: %s", st.Message)
	}
}

func TestDeletedWhileRebuildingWithdrawsTheRequest(t *testing.T) {
	l := newLostWorld(t)
	l.toRebuilding()
	o := l.mgmt.objs[key(Restores, "tenant", "r1")]
	o["metadata"].(map[string]any)["deletionTimestamp"] = "2026-12-02T12:30:00Z"
	if _, err := l.r.Reconcile(context.Background(), o); err != nil {
		t.Fatal(err)
	}
	fin, _ := kube.Nested(o, "metadata", "finalizers").([]any)
	if l.annotation(RequestAnnotation) != "" || len(fin) != 0 {
		t.Fatalf("after deletion: annotation=%q finalizers=%v", l.annotation(RequestAnnotation), fin)
	}
}
