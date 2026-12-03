package restore

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/api/v1alpha1"
	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/internal/kube"
	"github.com/rancher/cluster-api-provider-rke2/exp/etcdrestore/internal/s3check"
)

// Case B: the cluster's API does not answer. The servers cannot be reached through it, so nothing here can restore
// in place. The control plane provider (CAPRKE2 with restore support) can rebuild the control plane from the snapshot
// in the S3 store; it is asked with an annotation on the RKE2ControlPlane and decides by its own checks whether the
// control plane is really gone. This controller checks the snapshot in the bucket first, passes the request on,
// mirrors the provider's answer, and afterwards restarts rke2-agent on the agents and waits for the whole cluster.

// ControlPlanes is the control plane object of the cluster.
var ControlPlanes = kube.Resource{Group: "controlplane.cluster.x-k8s.io", Version: "v1beta2", Plural: "rke2controlplanes"}

// Leases are the nodes' heartbeats (namespace kube-node-lease).
var Leases = kube.Resource{Group: "coordination.k8s.io", Version: "v1", Plural: "leases"}

// heartbeatSince says whether the node's kubelet has renewed its lease since t. The Ready condition of a Node does
// not say that after a restore: it is the snapshot's until the node controller notices that nobody renews it.
func heartbeatSince(ctx context.Context, wl kube.Client, node string, t time.Time) bool {
	lease, err := wl.Get(ctx, Leases, "kube-node-lease", node)
	if err != nil {
		return false
	}
	renewed, err := time.Parse(time.RFC3339Nano, kube.Str(lease, "spec", "renewTime"))
	return err == nil && renewed.After(t)
}

const (
	// RequestAnnotation and StatusAnnotation are the control plane provider's interface.
	RequestAnnotation = "controlplane.cluster.x-k8s.io/rke2-etcd-restore"
	StatusAnnotation  = "controlplane.cluster.x-k8s.io/rke2-etcd-restore-status"

	// apiDownGrace: how long the API must not answer in Validating before a rebuild is asked for.
	apiDownGrace = time.Minute
	// providerAcceptLimit: how long the provider may take to answer the request at all.
	providerAcceptLimit = 3 * time.Minute
	// rebuildLimit: the provider's own limit is 30 minutes for the restore machine, after 3 minutes of checks.
	rebuildLimit = 50 * time.Minute
	// rebuiltVerifyLimit: the agents and two more servers join after the rebuild.
	rebuiltVerifyLimit = 180 * time.Minute
	// agentRestartLimit: how long a Job that restarts rke2-agent may take before the message says what to do by hand.
	agentRestartLimit = 6 * time.Minute
	// agentRestartDeadline: the Job's own limit, in seconds.
	agentRestartDeadline = 900
	// agentRetryEvery: a restart Job whose pod the kubelet has not started after this long is replaced by a new Job.
	// A kubelet that was kept through the loss of the control plane goes on watching from the resource version it
	// had reached in the cluster that is gone. The restored cluster is behind that version by everything that was
	// written between the snapshot and the loss, and the API server does not refuse such a watch: it delivers
	// nothing until the cluster has passed that version, and what was created before is never delivered. A Job
	// created too early is therefore never started (seen in the lab on 2026-12-03). Only a pod created later reaches
	// the node. Since RESTOREFIX the controller does not wait for the cluster to get there by itself: while a Job
	// is not started it writes to the cluster (pump.go), and the Job that is started tells it that the kubelet's
	// version is passed. The interval is short because it decides how soon that is noticed.
	agentRetryEvery = 15 * time.Second
	// agentRestartGiveUp: after this long in Verifying without a started pod the restore ends as Failed and says what
	// to do by hand.
	agentRestartGiveUp = 130 * time.Minute
)

// S3Head asks the store for an object; it returns the HTTP status, or an error when the store gave no answer.
type S3Head func(ctx context.Context, target s3check.Target, object string) (int, error)

// restartAgent restarts rke2-agent from a unit of its own, a moment after the Job's pod has ended.
const restartAgent = hostPath + `
M=/var/lib/rancher/e3-restore/agent-restarted-$ID
if [ -e "$M" ]; then echo "rke2-agent was already restarted for $ID on $(hostname)"; exit 0; fi
systemctl is-active --quiet rke2-agent || { echo "rke2-agent is not active on $(hostname)"; exit 1; }
mkdir -p /var/lib/rancher/e3-restore; chmod 700 /var/lib/rancher/e3-restore; : > "$M"
systemd-run --quiet --collect --unit "e3-restore-agent-$ID" /bin/sh -c 'sleep 5; systemctl restart rke2-agent'
echo "restart of rke2-agent scheduled on $(hostname)"
`

type providerRequest struct {
	ID                      string `json:"id"`
	SnapshotName            string `json:"snapshotName"`
	ConfirmControlPlaneLost bool   `json:"confirmControlPlaneLost,omitempty"`
}

type providerStatus struct {
	ID      string `json:"id"`
	Phase   string `json:"phase"`
	Message string `json:"message"`
	Machine string `json:"machine"`
}

func parseProviderStatus(cp kube.Object) providerStatus {
	var st providerStatus
	_ = json.Unmarshal([]byte(kube.Str(cp, "metadata", "annotations", StatusAnnotation)), &st)
	return st
}

func (r *Reconciler) secretValue(ctx context.Context, defaultNamespace string, ref any, key string) ([]byte, error) {
	m, _ := ref.(map[string]any)
	name, _ := m["name"].(string)
	ns, _ := m["namespace"].(string)
	if name == "" {
		return nil, nil
	}
	if ns == "" {
		ns = defaultNamespace
	}
	sec, err := r.Mgmt.Get(ctx, Secrets, ns, name)
	if err != nil {
		return nil, fmt.Errorf("Secret %s/%s: %w", ns, name, err)
	}
	v, err := base64.StdEncoding.DecodeString(kube.Str(sec, "data", key))
	if err != nil || len(v) == 0 {
		return nil, fmt.Errorf("Secret %s/%s has no key %q", ns, name, key)
	}
	return v, nil
}

// s3Target reads the S3 settings of the control plane the way the bootstrap provider turns them into etcd-s3-*.
func (r *Reconciler) s3Target(ctx context.Context, ns string, cp kube.Object) (s3check.Target, error) {
	s3, _ := kube.Nested(cp, "spec", "serverConfig", "etcd", "backupConfig", "s3").(map[string]any)
	if s3 == nil {
		return s3check.Target{}, fmt.Errorf("the control plane has no S3 target for etcd snapshots")
	}
	str := func(k string) string { v, _ := s3[k].(string); return v }
	enforce, _ := s3["enforceSslVerify"].(bool)
	t := s3check.Target{Endpoint: str("endpoint"), Region: str("region"), Bucket: str("bucket"), Folder: str("folder"), SkipVerify: !enforce}
	access, err := r.secretValue(ctx, ns, s3["s3CredentialSecret"], "aws_access_key_id")
	if err != nil {
		return t, err
	}
	secret, err := r.secretValue(ctx, ns, s3["s3CredentialSecret"], "aws_secret_access_key")
	if err != nil {
		return t, err
	}
	t.AccessKey, t.SecretKey = string(access), string(secret)
	if t.CA, err = r.secretValue(ctx, ns, s3["endpointCAsecret"], "ca.pem"); err != nil {
		return t, err
	}
	return t, nil
}

// requestRebuild is the end of Validating when the cluster's API does not answer. It changes nothing on the cluster:
// it checks the request and the snapshot, and writes the request for the control plane provider.
func (r *Reconciler) requestRebuild(ctx context.Context, er *v1alpha1.EtcdRestore, cluster kube.Object, apiErr error) time.Duration {
	st, ns := &er.Status, er.Metadata.Namespace
	fail := func(format string, a ...any) time.Duration {
		return r.finish(ctx, er, v1alpha1.PhaseFailed, fmt.Sprintf(format, a...)+" Nothing on the cluster was changed.")
	}
	if st.APIDownSince == "" {
		st.APIDownSince = r.stamp()
	}
	downSince, _ := time.Parse(time.RFC3339, st.APIDownSince)
	if r.Now().Sub(downSince) < apiDownGrace {
		st.Message = fmt.Sprintf("waiting: the cluster's API does not answer (%v)", apiErr)
		return 5 * time.Second
	}
	if er.Spec.Source == v1alpha1.SourceLocal {
		return fail("the cluster's API does not answer (%v). Without a running control plane only a snapshot in the S3 store can be restored, and source is local.", apiErr)
	}
	cpName := kube.Str(cluster, "spec", "controlPlaneRef", "name")
	cp, err := r.Mgmt.Get(ctx, ControlPlanes, ns, cpName)
	if err != nil {
		return r.retryOrFail(er, fail, "the cluster's API does not answer, and reading RKE2ControlPlane %q: %v.", cpName, err)
	}
	if ps := parseProviderStatus(cp); ps.ID != "" && ps.ID != st.ID && (ps.Phase == "Checking" || ps.Phase == "RemovingMachines" || ps.Phase == "Restoring") {
		return fail("the cluster's API does not answer, and the control plane provider is busy with restore %q (%s).", ps.ID, ps.Phase)
	}
	target, err := r.s3Target(ctx, ns, cp)
	if err != nil {
		return fail("the cluster's API does not answer (%v), and the control plane cannot be rebuilt from a snapshot: %v.", apiErr, err)
	}
	if er.Spec.SkipSnapshotCheck {
		st.SnapshotChecked = "skipped"
	} else {
		head := r.S3Head
		if head == nil {
			head = s3check.Head
		}
		where := fmt.Sprintf("s3://%s at %s", strings.TrimPrefix(s3check.ObjectPath(target, er.Spec.SnapshotName), "/"), target.Endpoint)
		code, err := head(ctx, target, er.Spec.SnapshotName)
		switch {
		case err != nil:
			return fail("the cluster's API does not answer, and the S3 store does not answer from the management cluster either (%v). "+
				"If only the nodes can reach the store, request the restore with skipSnapshotCheck.", err)
		case code == 404:
			return fail("the cluster's API does not answer, and the S3 bucket has no object for snapshot %q (%s).", er.Spec.SnapshotName, where)
		case code == 401 || code == 403:
			return fail("the cluster's API does not answer, and the S3 store refuses the cluster's credentials (HTTP %d for %s).", code, where)
		case code < 200 || code > 299:
			return fail("the cluster's API does not answer, and the S3 store answers HTTP %d for %s.", code, where)
		}
		st.SnapshotChecked = "found"
	}
	// The finalizer first: the request must not stay on the control plane when this object is deleted.
	if _, err := r.Mgmt.MergePatch(ctx, Restores, ns, er.Metadata.Name, "", kube.Object{"metadata": kube.Object{"finalizers": []any{v1alpha1.Finalizer}}}); err != nil {
		return r.retryOrFail(er, fail, "setting the finalizer: %v.", err)
	}
	req, _ := json.Marshal(providerRequest{ID: st.ID, SnapshotName: er.Spec.SnapshotName, ConfirmControlPlaneLost: er.Spec.ControlPlaneLost})
	if _, err := r.Mgmt.MergePatch(ctx, ControlPlanes, ns, cpName, "", kube.Object{"metadata": kube.Object{"annotations": kube.Object{RequestAnnotation: string(req)}}}); err != nil {
		return r.retryOrFail(er, fail, "writing the rebuild request on RKE2ControlPlane %q: %v.", cpName, err)
	}
	st.ControlPlane, st.Source, st.Location = cpName, v1alpha1.SourceS3, er.Spec.SnapshotName
	// What the controller last read from the cluster while it answered is the best knowledge of the revision the lost
	// cluster had reached. It is taken now, while the API is silent: the restored cluster will answer with a lower one.
	if r.Seen != nil {
		if seen, ok := r.Seen(ns, er.Spec.ClusterName); ok && seen.Revision > 0 {
			margin := pumpMarginObserved
			if m := 10 * seen.MaxStep; m > margin {
				margin = m
			}
			st.Pump = &v1alpha1.Pump{Mode: "recorded", RevisionBefore: seen.Revision, SeenAt: seen.At.UTC().Format(time.RFC3339), Target: seen.Revision + margin}
		}
	}
	st.StartedAt = r.stamp()
	r.enter(er, v1alpha1.PhaseRebuilding, "the cluster's API does not answer; the control plane provider was asked to rebuild the control plane from the snapshot (it checks first that the control plane is gone)")
	return 10 * time.Second
}

// withdraw removes the request from the control plane. The provider finishes a rebuild that has created its machine.
func (r *Reconciler) withdraw(ctx context.Context, er *v1alpha1.EtcdRestore) error {
	if er.Status.ControlPlane == "" {
		return nil
	}
	_, err := r.Mgmt.MergePatch(ctx, ControlPlanes, er.Metadata.Namespace, er.Status.ControlPlane, "", kube.Object{"metadata": kube.Object{"annotations": kube.Object{RequestAnnotation: nil}}})
	if kube.IsNotFound(err) {
		return nil
	}
	return err
}

func (r *Reconciler) rebuilding(ctx context.Context, er *v1alpha1.EtcdRestore) time.Duration {
	st, ns := &er.Status, er.Metadata.Namespace
	end := func(phase, msg string) time.Duration {
		if err := r.withdraw(ctx, er); err != nil {
			st.Message = fmt.Sprintf("ending as %s, but the request could not be removed from the control plane yet: %v", phase, err)
			return 10 * time.Second
		}
		return r.finish(ctx, er, phase, msg)
	}
	cp, err := r.Mgmt.Get(ctx, ControlPlanes, ns, st.ControlPlane)
	if err != nil {
		if r.since(er) > rebuildLimit {
			return end(v1alpha1.PhaseFailed, fmt.Sprintf("reading RKE2ControlPlane %q: %v", st.ControlPlane, err))
		}
		st.Message = fmt.Sprintf("waiting: reading RKE2ControlPlane %q: %v", st.ControlPlane, err)
		return 10 * time.Second
	}
	ps := parseProviderStatus(cp)
	if ps.ID != st.ID {
		if r.since(er) > providerAcceptLimit {
			return end(v1alpha1.PhaseFailed, fmt.Sprintf("the control plane provider did not answer the rebuild request within %s: "+
				"it has no restore support (CAPRKE2 without it ignores the request), or it does not reconcile this control plane (paused?). Nothing on the cluster was changed.", providerAcceptLimit))
		}
		st.Message = "waiting for the control plane provider to take the rebuild request"
		return 10 * time.Second
	}
	st.Rebuild = &v1alpha1.RebuildStatus{Phase: ps.Phase, Message: ps.Message, Machine: ps.Machine}
	switch ps.Phase {
	case "Refused":
		return end(v1alpha1.PhaseFailed, "the control plane provider refused to rebuild the control plane: "+ps.Message)
	case "Failed":
		return end(v1alpha1.PhaseFailed, "the rebuild of the control plane failed: "+ps.Message)
	case "Completed":
		if err := r.withdraw(ctx, er); err != nil {
			st.Message = fmt.Sprintf("the control plane is rebuilt; removing the request: %v", err)
			return 10 * time.Second
		}
		st.Rebuilt = true
		r.enter(er, v1alpha1.PhaseVerifying, "the control plane is rebuilt from the snapshot; waiting for the agents and the other servers")
		return 5 * time.Second
	}
	if r.since(er) > rebuildLimit {
		return end(v1alpha1.PhaseFailed, fmt.Sprintf("the control plane provider did not finish within %s; last: %s: %s", rebuildLimit, ps.Phase, ps.Message))
	}
	st.Message = fmt.Sprintf("control plane provider: %s: %s", ps.Phase, ps.Message)
	return 10 * time.Second
}

// verifyRebuilt is Verifying after a rebuild: rke2-agent is restarted on the agents (their kubelets watched a
// cluster that is gone), nodes that no Machine claims are removed, and the control plane has to be whole again.
func (r *Reconciler) verifyRebuilt(ctx context.Context, er *v1alpha1.EtcdRestore) time.Duration {
	st, ns := &er.Status, er.Metadata.Namespace
	wait := func(why string) time.Duration {
		if r.since(er) > rebuiltVerifyLimit {
			return r.finish(ctx, er, v1alpha1.PhaseFailed, fmt.Sprintf("the control plane was rebuilt from %s, but after %s: %s", er.Spec.SnapshotName, rebuiltVerifyLimit, why))
		}
		st.Message = "control plane rebuilt; " + why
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
	machines, err := r.Mgmt.List(ctx, Machines, ns, "cluster.x-k8s.io/cluster-name="+er.Spec.ClusterName)
	if err != nil {
		return wait(fmt.Sprintf("listing Machines: %v", err))
	}
	claimed := map[string]bool{}
	for _, m := range machines {
		claimed[kube.Str(m, "status", "nodeRef", "name")] = true
	}
	rebuiltAt, _ := time.Parse(time.RFC3339, st.PhaseStartedAt)
	// The controller had read the cluster's revision shortly before the loss: the restored cluster is moved past it
	// at once, before the kept nodes have found the new servers. Their clients are then answered "too old resource
	// version" at their first watch and list again.
	if p := st.Pump; p != nil && p.Mode == "recorded" && p.Result == "" {
		if p.RevisionRestored == 0 {
			if err := r.pumpProbe(ctx, wl, st); err != nil {
				return wait(fmt.Sprintf("the first write that moves the revision forward failed: %v", err))
			}
		}
		switch {
		case r.pumpStep(ctx, wl, st, p.Target):
			p.Result, p.DoneAt = "reached", r.stamp()
			pumpCleanup(ctx, wl, st.ID)
		case r.pumpTimedOut(p):
			p.Result, p.DoneAt = fmt.Sprintf("timeout: after %s the revision was at %d of %d", pumpLimit, p.Revision, p.Target), r.stamp()
			pumpCleanup(ctx, wl, st.ID)
		default:
			st.Message = fmt.Sprintf("control plane rebuilt; moving the revision past the one the lost cluster had reached (%d when the controller last read it, at %s): at %d, target %d (%d writes%s)",
				p.RevisionBefore, p.SeenAt, p.Revision, p.Target, p.Writes, pumpRate(p))
			return time.Second
		}
	}
	// Every kube-apiserver that started before the revision was moved is restarted once (also those of servers that
	// join later, looked at in every call): its watch cache then begins above the old versions.
	if st.Pump != nil && st.Pump.Result == "reached" {
		waitFor, failed := r.restartAPIServers(ctx, wl, st, nodes, claimed)
		if failed != "" {
			return r.finish(ctx, er, v1alpha1.PhaseFailed, fmt.Sprintf("the control plane was rebuilt from %s, but %s.", er.Spec.SnapshotName, failed))
		}
		if waitFor != "" {
			return wait(waitFor)
		}
	}
	if !st.AgentsRestarted {
		// The agents are the nodes without the etcd role that a Machine claims. They are fixed once all of them are
		// back, so that a Job is never created for a node that cannot run it. "Back" is a lease renewed after the
		// rebuild: an agent finds the new servers only minutes after they answer (4 min 39 s in the lab).
		if st.Agents == nil {
			var agents, notReady []string
			for _, n := range nodes {
				name := kube.Str(n, "metadata", "name")
				if kube.Str(n, "metadata", "labels", "node-role.kubernetes.io/etcd") == "true" || !claimed[name] {
					continue
				}
				agents = append(agents, name)
				if !nodeReady(n) || !heartbeatSince(ctx, wl, name, rebuiltAt) {
					notReady = append(notReady, name)
				}
			}
			if len(notReady) > 0 {
				sort.Strings(notReady)
				return wait("agent nodes have not come back yet: " + strings.Join(notReady, ", "))
			}
			sort.Strings(agents)
			if agents == nil {
				agents = []string{}
			}
			st.Agents = agents
		}
		if st.AgentRestarts == nil {
			st.AgentRestarts = map[string]*v1alpha1.AgentRestart{}
		}
		done := 0
		blind := false
		var retried []string
		for i, a := range st.Agents {
			ar := st.AgentRestarts[a]
			if ar == nil {
				ar = &v1alpha1.AgentRestart{Attempt: 1}
				st.AgentRestarts[a] = ar
			}
			if ar.Done {
				done++
				continue
			}
			name := jobName(st.ID, fmt.Sprintf("agent-restart-%d-%d", i, ar.Attempt))
			job := hostJob(name, st.ID, a, restartAgent, map[string]string{"ID": st.ID}, r.Image)
			job["spec"].(map[string]any)["activeDeadlineSeconds"] = agentRestartDeadline
			_, err := wl.Create(ctx, Jobs, Namespace, job)
			if err != nil && !kube.IsAlreadyExists(err) {
				return wait(fmt.Sprintf("creating the Job that restarts rke2-agent on %s: %v", a, err))
			}
			if err == nil || ar.Since == "" {
				ar.Since = r.stamp()
			}
			finished, ok, log := jobResult(ctx, wl, name)
			if finished && !ok {
				return r.finish(ctx, er, v1alpha1.PhaseFailed, fmt.Sprintf("the control plane was rebuilt from %s, but rke2-agent could not be restarted on %s: %s. Restart it there by hand (systemctl restart rke2-agent).", er.Spec.SnapshotName, a, log))
			}
			if finished {
				ar.Done = true
				done++
				continue
			}
			// The node's kubelet has not started the pod of this Job (see agentRetryEvery): a new Job, later.
			since, _ := time.Parse(time.RFC3339, ar.Since)
			if r.Now().Sub(since) > agentRetryEvery && !jobPodStarted(ctx, wl, name) {
				if r.since(er) > agentRestartGiveUp {
					wrote := ""
					if st.Pump != nil {
						wrote = fmt.Sprintf(" although the controller moved the revision from %d to %d with %d writes", st.Pump.RevisionRestored, st.Pump.Revision, st.Pump.Writes)
					}
					return r.finish(ctx, er, v1alpha1.PhaseFailed, fmt.Sprintf("the control plane was rebuilt from %s, but rke2-agent could not be restarted on %s: its kubelet started none of %d Jobs in %s%s. "+
						"A kubelet that was kept through the loss sees new pods only when the restored cluster has made up what was written between the snapshot and the loss. "+
						"Restart it there by hand (systemctl restart rke2-agent), or replace the worker machine.", er.Spec.SnapshotName, a, ar.Attempt, agentRestartGiveUp, wrote))
				}
				if err := wl.Delete(ctx, Jobs, Namespace, name); err != nil {
					return wait(fmt.Sprintf("replacing the Job that restarts rke2-agent on %s: %v", a, err))
				}
				ar.Attempt++
				ar.Since = ""
				blind = blind || ar.Attempt > blindAfter(st)
				retried = append(retried, fmt.Sprintf("%s: Job %d", a, ar.Attempt))
			} else if ar.Attempt > 1 {
				blind = blind || (ar.Attempt > blindAfter(st) && !jobPodStarted(ctx, wl, name))
				retried = append(retried, fmt.Sprintf("%s: Job %d", a, ar.Attempt))
			}
		}
		if done < len(st.Agents) {
			why := fmt.Sprintf("rke2-agent restarted on %d of %d agent nodes", done, len(st.Agents))
			if blind {
				// The kubelet of a kept node does not see new pods: the cluster is behind what that kubelet had seen.
				// Nobody knows by how much, so the controller writes until a Job is started.
				if st.Pump == nil {
					st.Pump = &v1alpha1.Pump{Mode: "observed"}
				}
				if st.Pump.Mode != "observed" {
					// The revision was moved past the recorded one and the kubelet still sees nothing: the record was
					// too low (the cluster wrote on while the controller could not read it). The kubelet decides now.
					st.Pump.Mode, st.Pump.Result, st.Pump.Target, st.Pump.DoneAt = "observed", "", 0, ""
					st.Pump.Round++
					st.APIServerRestarts = nil
				}
				st.Pump.Witness = "blind until the revision was moved"
				if st.Pump.RevisionRestored == 0 {
					if err := r.pumpProbe(ctx, wl, st); err != nil {
						return wait(fmt.Sprintf("%s; the first write that moves the revision forward failed: %v", why, err))
					}
				}
				r.pumpStep(ctx, wl, st, 0)
				st.Message = fmt.Sprintf("control plane rebuilt; %s (%s). The kubelet of a node that was kept does not see new pods until the restored cluster is past the revision that kubelet had seen: "+
					"the controller moves the revision forward (from %d to %d so far, %d writes%s) and creates the Job again every %s until it is started",
					why, strings.Join(retried, ", "), st.Pump.RevisionRestored, st.Pump.Revision, st.Pump.Writes, pumpRate(st.Pump), agentRetryEvery)
				return time.Second
			}
			if len(retried) > 0 {
				why += " (" + strings.Join(retried, ", ") + ")"
			}
			if r.since(er) > agentRestartLimit {
				why += " (a node whose Job does not start does not see new pods; if this stays: restart rke2-agent there by hand, or replace the worker machine)"
			}
			return wait(why)
		}
		st.AgentsRestarted = true
		return time.Second
	}
	// The kubelets of the kept nodes see new pods. Other clients on those nodes (the pods that kept running: the
	// network, kube-proxy, anything with a watch) are in the same position with a version of their own, a little
	// higher or lower. When the revision was moved past a recorded one, that is covered. When it was found by
	// writing until the kubelets answered, or not found at all (they answered at once and there was no record), a
	// margin more is written, and the API servers from before that are restarted (in the next call, above).
	if len(st.Agents) > 0 && (st.Pump == nil || st.Pump.Result == "") {
		if st.Pump == nil {
			st.Pump = &v1alpha1.Pump{Mode: "observed"}
		}
		p := st.Pump
		if p.Witness == "" {
			p.Witness = "saw new pods at once"
		}
		if p.RevisionRestored == 0 || p.Target == 0 {
			if err := r.pumpProbe(ctx, wl, st); err != nil {
				return wait(fmt.Sprintf("a write that moves the revision forward failed: %v", err))
			}
		}
		if p.Target == 0 {
			margin := pumpMarginObserved
			if m := uint64(p.Writes) / 10; m > margin {
				margin = m
			}
			p.Target = p.Revision + margin
		}
		switch {
		case r.pumpStep(ctx, wl, st, p.Target):
			p.Result, p.DoneAt = "reached", r.stamp()
			pumpCleanup(ctx, wl, st.ID)
		case r.pumpTimedOut(p):
			p.Result, p.DoneAt = fmt.Sprintf("timeout: after %s the revision was at %d of %d", pumpLimit, p.Revision, p.Target), r.stamp()
			pumpCleanup(ctx, wl, st.ID)
		default:
			st.Message = fmt.Sprintf("control plane rebuilt; the kubelets of the kept nodes see new pods again; moving the revision a margin further for the other clients on them: at %d, target %d (%d writes%s)",
				p.Revision, p.Target, p.Writes, pumpRate(p))
		}
		return time.Second
	}
	if st.Pump != nil && st.Pump.Witness == "" && len(st.Agents) > 0 {
		st.Pump.Witness = "saw new pods at once"
	}
	var notReady []string
	ready := 0
	for _, n := range nodes {
		name := kube.Str(n, "metadata", "name")
		if nodeReady(n) {
			ready++
			continue
		}
		// A node of the snapshot whose machine does not exist any more: nothing will ever make it Ready. A node that
		// was created after the rebuild began is a machine that is joining and has no node reference yet.
		created, _ := time.Parse(time.RFC3339, kube.Str(n, "metadata", "creationTimestamp"))
		requested, _ := time.Parse(time.RFC3339, st.StartedAt)
		if !claimed[name] && created.Before(requested) {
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
	cp, err := r.Mgmt.Get(ctx, ControlPlanes, ns, st.ControlPlane)
	if err != nil {
		return wait(fmt.Sprintf("reading RKE2ControlPlane %q: %v", st.ControlPlane, err))
	}
	want, _ := kube.Nested(cp, "spec", "replicas").(float64)
	have, _ := kube.Nested(cp, "status", "readyReplicas").(float64)
	if have < want {
		return wait(fmt.Sprintf("%d of %d control plane machines are ready (the others join one by one)", int(have), int(want)))
	}
	for _, m := range machines {
		if kube.Str(m, "status", "nodeRef", "name") == "" {
			return wait(fmt.Sprintf("machine %s has no node yet", kube.Str(m, "metadata", "name")))
		}
	}
	msg := fmt.Sprintf("the control plane was rebuilt from %s (s3) on machine %s; %d nodes Ready, %d control plane machines", er.Spec.SnapshotName, rebuildMachine(st), ready, int(have))
	if len(st.RemovedNodes) > 0 {
		msg += "; removed nodes that no Machine claims: " + strings.Join(st.RemovedNodes, ", ")
	}
	msg += pumpNote(st)
	return r.finish(ctx, er, v1alpha1.PhaseSucceeded, msg)
}

// jobPodStarted says whether the kubelet has taken up a pod of the Job: it has a start time, or a phase beyond Pending.
// When the pods cannot be listed the answer is yes: a Job is not replaced on a failed read.
func jobPodStarted(ctx context.Context, wl kube.Client, job string) bool {
	pods, err := wl.List(ctx, Pods, Namespace, "job-name="+job)
	if err != nil {
		return true
	}
	for _, p := range pods {
		if kube.Str(p, "status", "startTime") != "" {
			return true
		}
		if ph := kube.Str(p, "status", "phase"); ph != "" && ph != "Pending" {
			return true
		}
	}
	return false
}

func rebuildMachine(st *v1alpha1.EtcdRestoreStatus) string {
	if st.Rebuild != nil {
		return st.Rebuild.Machine
	}
	return ""
}

// blindAfter says after how many Jobs that were not started a kept node's kubelet counts as blind. Without a
// moved revision the second Job says so. After the revision was moved past a recorded one, the kubelet only has to
// start its watch again, which can take longer than one interval when a kube-apiserver has just been restarted: the
// fifth Job says so.
func blindAfter(st *v1alpha1.EtcdRestoreStatus) int {
	if st.Pump != nil && st.Pump.Mode == "recorded" && st.Pump.Result == "reached" {
		return 4
	}
	return 1
}
