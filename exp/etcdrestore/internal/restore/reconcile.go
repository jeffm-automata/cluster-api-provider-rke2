// Package restore is the logic of an in-place etcd restore of an RKE2 cluster that Cluster API manages: a state
// machine over the EtcdRestore object. It sees the management cluster and the workload cluster only through
// kube.Client, so that it can move into a controller-runtime reconciler (and is tested with fakes here).
package restore

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/api/v1alpha1"
	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/internal/kube"
)

// Resources used.
var (
	Restores     = kube.Resource{Group: v1alpha1.Group, Version: v1alpha1.Version, Plural: v1alpha1.Plural}
	Clusters     = kube.Resource{Group: "cluster.x-k8s.io", Version: "v1beta2", Plural: "clusters"}
	Machines     = kube.Resource{Group: "cluster.x-k8s.io", Version: "v1beta2", Plural: "machines"}
	Secrets      = kube.Resource{Version: "v1", Plural: "secrets"}
	Nodes        = kube.Resource{Version: "v1", Plural: "nodes"}
	ConfigMaps   = kube.Resource{Version: "v1", Plural: "configmaps"}
	Pods         = kube.Resource{Version: "v1", Plural: "pods"}
	Jobs         = kube.Resource{Group: "batch", Version: "v1", Plural: "jobs"}
	SnapshotFile = kube.Resource{Group: "k3s.cattle.io", Version: "v1", Plural: "etcdsnapshotfiles"}
)

// Limits of the controller's own waits.
const (
	validateLimit = 3 * time.Minute  // workload API and check Job
	armLimit      = 5 * time.Minute  // every server armed
	verifyLimit   = 15 * time.Minute // every node Ready after the restore
	slack         = 5 * time.Minute
	// initReportGrace: how long a failed restore waits for the init server's own report after another server's.
	initReportGrace = 3 * time.Minute
)

var snapshotName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)

// Reconciler runs restores.
type Reconciler struct {
	Mgmt kube.Client
	// Workload builds a client for a workload cluster from its kubeconfig.
	Workload func(kubeconfig []byte) (kube.Client, error)
	Now      func() time.Time
	Image    string
	Log      func(format string, args ...any)
	// S3Head asks the S3 store for a snapshot object before a rebuild; nil means s3check.Head.
	S3Head S3Head
	// Seen returns the last revision the controller read from a cluster while it answered (record.go); nil, or
	// false, when there is none.
	Seen func(namespace, cluster string) (Seen, bool)
}

func (r *Reconciler) logf(format string, args ...any) {
	if r.Log != nil {
		r.Log(format, args...)
	}
}

// Defaults fills in the timeouts.
func Defaults(t v1alpha1.Timeouts) v1alpha1.Timeouts {
	def := func(v *int, d int) {
		if *v <= 0 {
			*v = d
		}
	}
	def(&t.Arm, 600)
	def(&t.Peer, 300)
	def(&t.Reset, 600)
	def(&t.Join, 1500)
	def(&t.Ready, 900)
	return t
}

// Reconcile moves one restore one step and writes its status when it changed. It returns after how long to look again
// (zero: never, the restore is final).
func (r *Reconciler) Reconcile(ctx context.Context, obj kube.Object) (time.Duration, error) {
	var er v1alpha1.EtcdRestore
	raw, _ := json.Marshal(obj)
	if err := json.Unmarshal(raw, &er); err != nil {
		return 0, err
	}
	if er.Metadata.DeletionTimestamp != "" {
		return r.deleted(ctx, &er)
	}
	if er.Final() {
		return 0, nil
	}
	before, _ := json.Marshal(er.Status)
	again := r.step(ctx, &er)
	after, _ := json.Marshal(er.Status)
	if string(before) != string(after) {
		var st kube.Object
		_ = json.Unmarshal(after, &st)
		// A merge patch does not remove keys that became empty; none of the status fields is ever cleared but
		// pausedCluster, which is written explicitly.
		// pausedCluster, which is written explicitly (as is apiDownSince, cleared when the API answers again).
		st["pausedCluster"] = er.Status.PausedCluster
		st["apiDownSince"] = er.Status.APIDownSince
		// The same for what is set back when a recorded revision proved too low after a rebuild (rebuild.go).
		if p, pm := er.Status.Pump, kube.Nested(st, "pump"); p != nil && pm != nil {
			m := pm.(map[string]any)
			m["result"], m["target"], m["doneAt"] = p.Result, p.Target, p.DoneAt
		}
		if er.Status.APIServerRestarts == nil {
			st["apiServerRestarts"] = nil
		}
		if _, err := r.Mgmt.MergePatch(ctx, Restores, er.Metadata.Namespace, er.Metadata.Name, "status", kube.Object{"status": st}); err != nil {
			return 5 * time.Second, fmt.Errorf("write status: %w", err)
		}
		r.logf("%s/%s: %s: %s", er.Metadata.Namespace, er.Metadata.Name, er.Status.Phase, er.Status.Message)
	}
	return again, nil
}

// deleted handles a restore object that is being deleted: a restore that has not ended is not stopped by that (the
// node units cannot be called back once they have started), but units that still wait are told to leave and the
// Cluster is unpaused before the object goes.
func (r *Reconciler) deleted(ctx context.Context, er *v1alpha1.EtcdRestore) (time.Duration, error) {
	has := false
	for _, f := range er.Metadata.Finalizers {
		has = has || f == v1alpha1.Finalizer
	}
	if !has {
		return 0, nil
	}
	ns := er.Metadata.Namespace
	if !er.Final() {
		if er.Status.Phase == v1alpha1.PhaseArming {
			if wl, err := r.workload(ctx, er); err == nil {
				_, _ = wl.MergePatch(ctx, ConfigMaps, Namespace, ConfigMapName(er.Status.ID), "", kube.Object{"data": kube.Object{"abort": "true"}})
			}
		}
		if er.Status.PausedCluster {
			if _, err := r.Mgmt.MergePatch(ctx, Clusters, ns, er.Spec.ClusterName, "", kube.Object{"spec": kube.Object{"paused": false}}); err != nil && !kube.IsNotFound(err) {
				return 10 * time.Second, fmt.Errorf("unpause before deletion: %w", err)
			}
		}
		if er.Status.Phase == v1alpha1.PhaseRebuilding {
			// The control plane provider finishes a rebuild that has created its machine; a request it is still
			// checking ends here.
			if err := r.withdraw(ctx, er); err != nil {
				return 10 * time.Second, fmt.Errorf("remove the rebuild request before deletion: %w", err)
			}
		}
		r.logf("%s/%s: deleted in phase %s; the Cluster is unpaused, node units that already started go on by themselves", ns, er.Metadata.Name, er.Status.Phase)
	}
	var keep []any
	for _, f := range er.Metadata.Finalizers {
		if f != v1alpha1.Finalizer {
			keep = append(keep, f)
		}
	}
	if _, err := r.Mgmt.MergePatch(ctx, Restores, ns, er.Metadata.Name, "", kube.Object{"metadata": kube.Object{"finalizers": keep}}); err != nil && !kube.IsNotFound(err) {
		return 10 * time.Second, fmt.Errorf("remove finalizer: %w", err)
	}
	return 0, nil
}

func (r *Reconciler) stamp() string { return r.Now().UTC().Format(time.RFC3339) }

func (r *Reconciler) enter(er *v1alpha1.EtcdRestore, phase, msg string) {
	er.Status.Phase, er.Status.Message, er.Status.PhaseStartedAt = phase, msg, r.stamp()
}

func (r *Reconciler) since(er *v1alpha1.EtcdRestore) time.Duration {
	t, err := time.Parse(time.RFC3339, er.Status.PhaseStartedAt)
	if err != nil {
		return 0
	}
	return r.Now().Sub(t)
}

// finish ends the restore; the Cluster is unpaused first when this restore paused it (retried until it works).
func (r *Reconciler) finish(ctx context.Context, er *v1alpha1.EtcdRestore, phase, msg string) time.Duration {
	if er.Status.PausedCluster {
		if _, err := r.Mgmt.MergePatch(ctx, Clusters, er.Metadata.Namespace, er.Spec.ClusterName, "", kube.Object{"spec": kube.Object{"paused": false}}); err != nil && !kube.IsNotFound(err) {
			er.Status.Message = fmt.Sprintf("ending as %s (%s), but the Cluster could not be unpaused yet: %v", phase, msg, err)
			return 10 * time.Second
		}
		er.Status.PausedCluster = false
	}
	er.Status.Phase, er.Status.Message, er.Status.CompletedAt = phase, msg, r.stamp()
	c := v1alpha1.Condition{Type: "Restored", Status: "True", Reason: "Restored", Message: msg, LastTransitionTime: r.stamp()}
	if phase == v1alpha1.PhaseFailed {
		c.Status, c.Reason = "False", "Failed"
	}
	er.Status.Conditions = []v1alpha1.Condition{c}
	return 0
}

func (r *Reconciler) step(ctx context.Context, er *v1alpha1.EtcdRestore) time.Duration {
	switch er.Status.Phase {
	case "":
		id := strings.ReplaceAll(er.Metadata.UID, "-", "")
		if len(id) > 10 {
			id = id[:10]
		}
		er.Status.ID = id
		r.enter(er, v1alpha1.PhaseValidating, "checking the request; nothing is changed yet")
		return time.Second
	case v1alpha1.PhaseValidating:
		return r.validate(ctx, er)
	case v1alpha1.PhaseArming:
		return r.arm(ctx, er)
	case v1alpha1.PhaseRestoring:
		return r.restoring(ctx, er)
	case v1alpha1.PhaseRebuilding:
		return r.rebuilding(ctx, er)
	case v1alpha1.PhaseVerifying:
		if er.Status.Rebuilt {
			return r.verifyRebuilt(ctx, er)
		}
		return r.verify(ctx, er)
	}
	return 0
}

func (r *Reconciler) workload(ctx context.Context, er *v1alpha1.EtcdRestore) (kube.Client, error) {
	sec, err := r.Mgmt.Get(ctx, Secrets, er.Metadata.Namespace, er.Spec.ClusterName+"-kubeconfig")
	if err != nil {
		return nil, fmt.Errorf("kubeconfig Secret %s-kubeconfig: %w", er.Spec.ClusterName, err)
	}
	data, err := decodeKubeconfig(sec)
	if err != nil {
		return nil, fmt.Errorf("kubeconfig Secret %s-kubeconfig has no usable key \"value\"", er.Spec.ClusterName)
	}
	return r.Workload(data)
}

func decodeKubeconfig(sec kube.Object) ([]byte, error) {
	data, err := base64.StdEncoding.DecodeString(kube.Str(sec, "data", "value"))
	if err == nil && len(data) == 0 {
		err = fmt.Errorf("empty")
	}
	return data, err
}

func (r *Reconciler) validate(ctx context.Context, er *v1alpha1.EtcdRestore) time.Duration {
	fail := func(format string, a ...any) time.Duration {
		return r.finish(ctx, er, v1alpha1.PhaseFailed, fmt.Sprintf(format, a...)+" Nothing on the cluster was changed.")
	}
	ns := er.Metadata.Namespace
	if !snapshotName.MatchString(er.Spec.SnapshotName) {
		return fail("snapshotName %q is not a snapshot name (letters, digits, dot, dash, underscore).", er.Spec.SnapshotName)
	}
	src := er.Spec.Source
	if src == "" {
		src = v1alpha1.SourceAuto
	}
	if src != v1alpha1.SourceAuto && src != v1alpha1.SourceLocal && src != v1alpha1.SourceS3 {
		return fail("source %q is not one of auto, local, s3.", src)
	}
	cluster, err := r.Mgmt.Get(ctx, Clusters, ns, er.Spec.ClusterName)
	if kube.IsNotFound(err) {
		return fail("there is no Cluster %q in namespace %q.", er.Spec.ClusterName, ns)
	} else if err != nil {
		return r.retryOrFail(er, fail, "reading the Cluster: %v.", err)
	}
	if k := kube.Str(cluster, "spec", "controlPlaneRef", "kind"); k != "RKE2ControlPlane" {
		return fail("the control plane of Cluster %q is a %q; only RKE2ControlPlane is supported.", er.Spec.ClusterName, k)
	}
	// One restore per cluster at a time: the older request wins.
	others, err := r.Mgmt.List(ctx, Restores, ns, "")
	if err != nil {
		return r.retryOrFail(er, fail, "listing restores: %v.", err)
	}
	for _, o := range others {
		name := kube.Str(o, "metadata", "name")
		ph := kube.Str(o, "status", "phase")
		if name == er.Metadata.Name || kube.Str(o, "spec", "clusterName") != er.Spec.ClusterName || ph == v1alpha1.PhaseSucceeded || ph == v1alpha1.PhaseFailed {
			continue
		}
		oc := kube.Str(o, "metadata", "creationTimestamp")
		if oc < er.Metadata.CreationTimestamp || (oc == er.Metadata.CreationTimestamp && name < er.Metadata.Name) {
			return fail("restore %q of the same cluster is still running.", name)
		}
	}
	if !er.Status.CheckCreated {
		wl, err := r.workload(ctx, er)
		if err != nil {
			return r.retryOrFail(er, fail, "%v.", err)
		}
		nodes, err := wl.List(ctx, Nodes, "", "")
		if err != nil {
			// No API: nothing can be restored in place. The control plane provider is asked to rebuild the control
			// plane from the snapshot; it does so only if the control plane is really gone.
			return r.requestRebuild(ctx, er, cluster, err)
		}
		er.Status.APIDownSince = ""
		var servers []v1alpha1.Server
		var agents []string
		for _, n := range nodes {
			if kube.Str(n, "metadata", "labels", "node-role.kubernetes.io/etcd") != "true" {
				// A node that is not Ready cannot be prepared; it is left alone and named in the result.
				if nodeReady(n) {
					agents = append(agents, kube.Str(n, "metadata", "name"))
				}
				continue
			}
			name := kube.Str(n, "metadata", "name")
			if !nodeReady(n) {
				return fail("server node %q is not Ready; an in-place restore needs every server (replace the machine first).", name)
			}
			servers = append(servers, v1alpha1.Server{Name: name, IP: internalIP(n), Role: "joiner"})
		}
		if len(servers) == 0 {
			return fail("the cluster has no node with the etcd role.")
		}
		sort.Slice(servers, func(i, j int) bool { return servers[i].Name < servers[j].Name })
		for _, s := range servers {
			if s.IP == "" {
				return fail("server node %q has no InternalIP.", s.Name)
			}
		}
		files, err := wl.List(ctx, SnapshotFile, "", "")
		if err != nil {
			return r.retryOrFail(er, fail, "listing the cluster's snapshots (ETCDSnapshotFile): %v.", err)
		}
		initNode, source, location := pickSnapshot(files, servers, er.Spec.SnapshotName, src)
		if source == "" {
			return fail("the cluster lists no snapshot named %q for source %q (%d snapshots listed).", er.Spec.SnapshotName, src, len(files))
		}
		for i := range servers {
			if servers[i].Name == initNode {
				servers[i].Role = "init"
			}
		}
		sort.Strings(agents)
		er.Status.Servers, er.Status.Agents, er.Status.Source, er.Status.Location = servers, agents, source, location
		if _, err := wl.Create(ctx, Jobs, Namespace, checkJob(&er.Status, r.Image)); err != nil && !kube.IsAlreadyExists(err) {
			er.Status.Servers = nil
			return r.retryOrFail(er, fail, "creating the check Job: %v.", err)
		}
		er.Status.CheckCreated = true
		er.Status.Message = fmt.Sprintf("checking that snapshot %s (%s) can be read on %s", er.Spec.SnapshotName, source, initNode)
		return 3 * time.Second
	}
	wl, err := r.workload(ctx, er)
	if err != nil {
		return r.retryOrFail(er, fail, "%v.", err)
	}
	done, ok, log := jobResult(ctx, wl, jobName(er.Status.ID, "check"))
	switch {
	case !done:
		if r.since(er) > validateLimit {
			return fail("the check Job on %s did not finish within %s.", initServer(&er.Status).Name, validateLimit)
		}
		return 3 * time.Second
	case !ok:
		return fail("%s.", strings.TrimRight(log, ". \n"))
	}
	r.enter(er, v1alpha1.PhaseArming, "snapshot readable; preparing the server nodes")
	return time.Second
}

// retryOrFail keeps a phase waiting until its limit, then fails with the last reason.
func (r *Reconciler) retryOrFail(er *v1alpha1.EtcdRestore, fail func(string, ...any) time.Duration, format string, a ...any) time.Duration {
	if r.since(er) > validateLimit {
		return fail(format, a...)
	}
	er.Status.Message = "waiting: " + fmt.Sprintf(format, a...)
	return 5 * time.Second
}

// pickSnapshot finds the snapshot among RKE2's ETCDSnapshotFile objects. A node file counts only on a server that is
// present. It returns the init server, the source and what the reset is given (file path or object name).
func pickSnapshot(files []kube.Object, servers []v1alpha1.Server, name, want string) (node, source, location string) {
	present := map[string]bool{}
	for _, s := range servers {
		present[s.Name] = true
	}
	var s3 bool
	var s3Node string
	for _, f := range files {
		if kube.Str(f, "spec", "snapshotName") != name {
			continue
		}
		loc, n := kube.Str(f, "spec", "location"), kube.Str(f, "spec", "nodeName")
		switch {
		case strings.HasPrefix(loc, "file://") && present[n] && want != v1alpha1.SourceS3 && node == "":
			node, source, location = n, v1alpha1.SourceLocal, strings.TrimPrefix(loc, "file://")
		case strings.HasPrefix(loc, "s3://"):
			s3 = true
			if present[n] {
				s3Node = n
			}
		}
	}
	if source == v1alpha1.SourceLocal {
		return node, source, location
	}
	if s3 && want != v1alpha1.SourceLocal {
		if s3Node == "" {
			s3Node = servers[0].Name
		}
		return s3Node, v1alpha1.SourceS3, name
	}
	return "", "", ""
}

func (r *Reconciler) arm(ctx context.Context, er *v1alpha1.EtcdRestore) time.Duration {
	ns, st := er.Metadata.Namespace, &er.Status
	wl, err := r.workload(ctx, er)
	if err != nil {
		return r.armFailed(ctx, er, nil, fmt.Sprintf("%v", err))
	}
	if !st.PausedCluster {
		cluster, err := r.Mgmt.Get(ctx, Clusters, ns, er.Spec.ClusterName)
		if err != nil {
			return r.armFailed(ctx, er, wl, fmt.Sprintf("reading the Cluster: %v", err))
		}
		if p, _ := kube.Nested(cluster, "spec", "paused").(bool); !p {
			// The finalizer first: the object must not disappear while the Cluster is paused for it.
			if _, err := r.Mgmt.MergePatch(ctx, Restores, ns, er.Metadata.Name, "", kube.Object{"metadata": kube.Object{"finalizers": []any{v1alpha1.Finalizer}}}); err != nil {
				return r.armFailed(ctx, er, wl, fmt.Sprintf("setting the finalizer: %v", err))
			}
			if _, err := r.Mgmt.MergePatch(ctx, Clusters, ns, er.Spec.ClusterName, "", kube.Object{"spec": kube.Object{"paused": true}}); err != nil {
				return r.armFailed(ctx, er, wl, fmt.Sprintf("pausing the Cluster: %v", err))
			}
			st.PausedCluster = true
			return time.Second // persist "paused by this restore" before anything else happens
		}
	}
	cm := kube.Object{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": ConfigMapName(st.ID), "namespace": Namespace, "labels": map[string]any{Label: st.ID}}}
	if _, err := wl.Create(ctx, ConfigMaps, Namespace, cm); err != nil && !kube.IsAlreadyExists(err) {
		return r.armFailed(ctx, er, wl, fmt.Sprintf("creating ConfigMap %s: %v", ConfigMapName(st.ID), err))
	}
	jobs := armJobs(st, Defaults(er.Spec.Timeouts), r.Image)
	armed := 0
	for _, j := range jobs {
		name := kube.Str(j, "metadata", "name")
		if _, err := wl.Create(ctx, Jobs, Namespace, j); err != nil && !kube.IsAlreadyExists(err) {
			return r.armFailed(ctx, er, wl, fmt.Sprintf("creating the Job %s: %v", name, err))
		}
		done, ok, log := jobResult(ctx, wl, name)
		if done && !ok {
			return r.finishArmFailed(ctx, er, wl, fmt.Sprintf("node %s could not be prepared: %s", kube.Str(j, "spec", "template", "spec", "nodeName"), log))
		}
		if done {
			armed++
		}
	}
	if armed < len(jobs) {
		st.Message = fmt.Sprintf("%d of %d nodes prepared", armed, len(jobs))
		if r.since(er) > armLimit {
			return r.finishArmFailed(ctx, er, wl, fmt.Sprintf("only %d of %d nodes were prepared within %s", armed, len(jobs), armLimit))
		}
		return 3 * time.Second
	}
	started, err := wl.MergePatch(ctx, ConfigMaps, Namespace, ConfigMapName(st.ID), "", kube.Object{"data": kube.Object{"go": "true"}})
	if err != nil {
		return r.armFailed(ctx, er, wl, fmt.Sprintf("starting the restore (ConfigMap): %v", err))
	}
	// The cluster's revision now: clients have seen at least this much (the init server reads the exact value when
	// the other servers have stopped).
	st.RevisionAtGo = revisionOf(started)
	st.StartedAt = r.stamp()
	r.enter(er, v1alpha1.PhaseRestoring, fmt.Sprintf("the servers stop; %s restores %s; the cluster's API is away meanwhile", initServer(st).Name, er.Spec.SnapshotName))
	return 10 * time.Second
}

// armFailed retries a transient error until the arm limit.
func (r *Reconciler) armFailed(ctx context.Context, er *v1alpha1.EtcdRestore, wl kube.Client, why string) time.Duration {
	if r.since(er) > armLimit {
		return r.finishArmFailed(ctx, er, wl, why)
	}
	er.Status.Message = "waiting: " + why
	return 5 * time.Second
}

// finishArmFailed tells the units that wait to leave, and fails. No server has stopped anything at this point.
func (r *Reconciler) finishArmFailed(ctx context.Context, er *v1alpha1.EtcdRestore, wl kube.Client, why string) time.Duration {
	note := " The waiting node units were told to leave; nothing on the cluster was changed."
	if wl != nil {
		if _, err := wl.MergePatch(ctx, ConfigMaps, Namespace, ConfigMapName(er.Status.ID), "", kube.Object{"data": kube.Object{"abort": "true"}}); err != nil && !kube.IsNotFound(err) {
			note = fmt.Sprintf(" The waiting node units could not be told to leave (%v); they leave by themselves after their limit. Nothing on the cluster was changed.", err)
		}
	}
	r.markAgents(ctx, wl, &er.Status, "abort-"+er.Status.ID)
	return r.finish(ctx, er, v1alpha1.PhaseFailed, strings.TrimRight(why, ". \n")+"."+note)
}

// markAgents writes the restore annotation on the agents' Nodes (nil removes it). It returns the first error.
func (r *Reconciler) markAgents(ctx context.Context, wl kube.Client, st *v1alpha1.EtcdRestoreStatus, value any) error {
	if wl == nil {
		return nil
	}
	var first error
	for _, a := range st.Agents {
		if _, err := wl.MergePatch(ctx, Nodes, "", a, "", kube.Object{"metadata": kube.Object{"annotations": kube.Object{Annotation: value}}}); err != nil && !kube.IsNotFound(err) && first == nil {
			first = err
		}
	}
	return first
}

func (r *Reconciler) restoring(ctx context.Context, er *v1alpha1.EtcdRestore) time.Duration {
	st, t := &er.Status, Defaults(er.Spec.Timeouts)
	limit := time.Duration(t.Peer+t.Reset+2*t.Join+2*t.Ready)*time.Second + pumpLimit + slack
	last := "the cluster's API does not answer"
	wl, err := r.workload(ctx, er)
	var cm kube.Object
	if err == nil {
		cm, err = wl.Get(ctx, ConfigMaps, Namespace, ConfigMapName(st.ID))
	}
	if err != nil {
		if kube.IsNotFound(err) {
			last = "the cluster's API answers but has no result of the restore yet"
		}
	} else {
		data, _ := kube.Nested(cm, "data").(map[string]any)
		reset := data["resetDone"] == st.ID
		reported, failed := 0, ""
		for i := range st.Servers {
			res, _ := data["node."+st.Servers[i].Name].(string)
			st.Servers[i].Result = res
			if res != "" {
				reported++
			}
			if strings.HasPrefix(res, "failed") && (failed == "" || st.Servers[i].Role == "init") {
				failed = fmt.Sprintf("%s: %s", st.Servers[i].Name, res)
			}
		}
		if seen, _ := data["pumpSeen"].(string); reset && seen != "" && seen != st.ID {
			// The init server went on without a moved revision, or could not restart its kube-apiserver.
			if st.Pump == nil {
				st.Pump = &v1alpha1.Pump{}
			}
			if st.Pump.Result == "" || st.Pump.Result == "reached" {
				st.Pump.Result = "the init server reported: " + seen
			}
		}
		if data["restored"] == st.ID && !reset && failed == "" {
			// The init server serves the snapshot's data and waits: the revision is moved past what clients had seen
			// before the other servers rejoin (pump.go).
			return r.pumpInPlace(ctx, er, wl, data)
		}
		switch {
		case reset && reported == len(st.Servers) && failed == "":
			r.enter(er, v1alpha1.PhaseVerifying, "etcd restored on every server; waiting for the nodes")
			return 5 * time.Second
		case reset && reported == len(st.Servers):
			return r.finish(ctx, er, v1alpha1.PhaseFailed, fmt.Sprintf("etcd was restored from %s, but not every server came back: %s", er.Spec.SnapshotName, failed))
		case !reset && failed != "":
			// The init server gave up (or a unit left) and an API with the data from before answers again. The
			// init server knows why; it reports when its own node is back, so it is given a moment.
			if init := initServer(st); init.Result == "" {
				if st.FailureSeenAt == "" {
					st.FailureSeenAt = r.stamp()
				}
				if t, err := time.Parse(time.RFC3339, st.FailureSeenAt); err == nil && r.Now().Sub(t) < initReportGrace {
					st.Message = fmt.Sprintf("the restore did not happen (%s); waiting for the report of %s", failed, init.Name)
					return 10 * time.Second
				}
			}
			_ = r.markAgents(ctx, wl, st, "abort-"+st.ID)
			return r.finish(ctx, er, v1alpha1.PhaseFailed, fmt.Sprintf("the restore did not happen: %s. The cluster runs with the data from before.", failed))
		case reset:
			last = fmt.Sprintf("etcd restored on %s; %d of %d servers have reported", initServer(st).Name, reported, len(st.Servers))
		default:
			last = "the cluster's API answers with the data from before; the servers have not stopped yet"
		}
	}
	if r.since(er) > limit {
		return r.finish(ctx, er, v1alpha1.PhaseFailed, fmt.Sprintf("no result within %s; last seen: %s. The node units log to /var/lib/rancher/e3-restore/%s/log on each server.", limit, last, st.ID))
	}
	st.Message = last
	return 10 * time.Second
}

func (r *Reconciler) verify(ctx context.Context, er *v1alpha1.EtcdRestore) time.Duration {
	st := &er.Status
	wait := func(why string) time.Duration {
		if r.since(er) > verifyLimit {
			return r.finish(ctx, er, v1alpha1.PhaseFailed, fmt.Sprintf("etcd was restored from %s, but after %s: %s", er.Spec.SnapshotName, verifyLimit, why))
		}
		st.Message = "etcd restored; " + why
		return 10 * time.Second
	}
	wl, err := r.workload(ctx, er)
	if err != nil {
		return wait(err.Error())
	}
	nodes, err := wl.List(ctx, Nodes, "", "")
	if err != nil {
		return wait(fmt.Sprintf("the cluster's API does not answer (%v)", err))
	}
	// The agents' kubelets still watch from a resource version of the future: their units restart rke2-agent when the
	// Node carries the mark, and answer "done-<id>".
	if !st.AgentsMarked {
		if err := r.markAgents(ctx, wl, st, st.ID); err != nil {
			return wait(fmt.Sprintf("marking the agent nodes: %v", err))
		}
		st.AgentsMarked = true
		st.Message = "etcd restored; the agent nodes restart rke2-agent"
		return 5 * time.Second
	}
	var pending []string
	for _, a := range st.Agents {
		for _, n := range nodes {
			if kube.Str(n, "metadata", "name") == a && kube.Str(n, "metadata", "annotations", Annotation) != "done-"+st.ID {
				pending = append(pending, a)
			}
		}
	}
	if len(pending) > 0 {
		return wait("rke2-agent not restarted yet on: " + strings.Join(pending, ", ") + " (restart it there by hand if this stays)")
	}
	machines, err := r.Mgmt.List(ctx, Machines, er.Metadata.Namespace, "cluster.x-k8s.io/cluster-name="+er.Spec.ClusterName)
	if err != nil {
		return wait(fmt.Sprintf("listing Machines: %v", err))
	}
	claimed := map[string]bool{}
	for _, m := range machines {
		claimed[kube.Str(m, "status", "nodeRef", "name")] = true
	}
	var notReady []string
	ready := 0
	for _, n := range nodes {
		name := kube.Str(n, "metadata", "name")
		if nodeReady(n) {
			ready++
			continue
		}
		if !claimed[name] {
			// A node of the snapshot whose machine was replaced since: nothing will ever make it Ready.
			if err := wl.Delete(ctx, Nodes, "", name); err != nil {
				return wait(fmt.Sprintf("removing node %s that no Machine claims: %v", name, err))
			}
			st.RemovedNodes = append(st.RemovedNodes, name)
			continue
		}
		notReady = append(notReady, name)
	}
	if len(notReady) > 0 {
		sort.Strings(notReady)
		return wait("not Ready: " + strings.Join(notReady, ", "))
	}
	_ = wl.Delete(ctx, ConfigMaps, Namespace, ConfigMapName(st.ID))
	_ = r.markAgents(ctx, wl, st, nil)
	pumpCleanup(ctx, wl, st.ID)
	msg := fmt.Sprintf("restored from %s (%s); %d nodes Ready", er.Spec.SnapshotName, st.Source, ready)
	if len(st.RemovedNodes) > 0 {
		msg += "; removed nodes that no Machine claims: " + strings.Join(st.RemovedNodes, ", ")
	}
	if st.Pump == nil {
		// a init server unit from before this controller: it did not wait for the revision to be moved
		st.Pump = &v1alpha1.Pump{Result: "the init server did not ask for it"}
	}
	msg += pumpNote(st)
	return r.finish(ctx, er, v1alpha1.PhaseSucceeded, msg)
}

// jobResult reads a Job: finished or not, succeeded or not, and for a failed one the last lines its pod wrote.
func jobResult(ctx context.Context, wl kube.Client, name string) (done, ok bool, log string) {
	j, err := wl.Get(ctx, Jobs, Namespace, name)
	if err != nil {
		return false, false, ""
	}
	if n, _ := kube.Nested(j, "status", "succeeded").(float64); n >= 1 {
		return true, true, ""
	}
	failed := false
	if n, _ := kube.Nested(j, "status", "failed").(float64); n >= 1 {
		failed = true
	}
	for _, c := range kube.Slice(j, "status", "conditions") {
		if kube.Str(c, "type") == "Failed" && kube.Str(c, "status") == "True" {
			failed = true
			log = kube.Str(c, "message")
		}
	}
	if !failed {
		return false, false, ""
	}
	pods, _ := wl.List(ctx, Pods, Namespace, "job-name="+name)
	for _, p := range pods {
		if l, err := wl.PodLog(ctx, Namespace, kube.Str(p, "metadata", "name"), 5); err == nil && strings.TrimSpace(l) != "" {
			log = strings.Join(strings.Fields(strings.ReplaceAll(l, "\n", " ")), " ")
		}
	}
	if log == "" {
		log = "the Job failed without output"
	}
	if len(log) > 700 {
		log = log[:700]
	}
	return true, false, log
}

func nodeReady(n kube.Object) bool {
	for _, c := range kube.Slice(n, "status", "conditions") {
		if kube.Str(c, "type") == "Ready" {
			return kube.Str(c, "status") == "True"
		}
	}
	return false
}

func internalIP(n kube.Object) string {
	for _, a := range kube.Slice(n, "status", "addresses") {
		if kube.Str(a, "type") == "InternalIP" {
			return kube.Str(a, "address")
		}
	}
	return ""
}

func itoa(i int) string { return strconv.Itoa(i) }

func sortedKeys(m map[string]string) []string {
	k := make([]string, 0, len(m))
	for s := range m {
		k = append(k, s)
	}
	sort.Strings(k)
	return k
}
