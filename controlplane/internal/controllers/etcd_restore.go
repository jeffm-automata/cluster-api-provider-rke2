/*
Copyright 2026 SUSE.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controllers

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/collections"
	"sigs.k8s.io/cluster-api/util/conditions"

	bootstrapv1 "github.com/rancher/cluster-api-provider-rke2/bootstrap/api/v1beta2"
	controlplanev1 "github.com/rancher/cluster-api-provider-rke2/controlplane/api/v1beta2"
	"github.com/rancher/cluster-api-provider-rke2/pkg/rke2"
	"github.com/rancher/cluster-api-provider-rke2/pkg/secret"
	bsutil "github.com/rancher/cluster-api-provider-rke2/pkg/util"
)

// Restore of a control plane whose machines are all lost, from an etcd snapshot in the S3 store.
//
// Without this, a control plane that was initialized and lost every machine cannot come back: every reconcile
// first reads the workload cluster and returns the error, a new first machine would get a join configuration, and
// deleting a lost machine waits for an etcd member removal that nobody can perform.
//
// The request is an annotation on the RKE2ControlPlane (controlplanev1.EtcdRestoreAnnotation); the controller
// answers in controlplanev1.EtcdRestoreStatusAnnotation. The steps:
//
//	Checking          nothing is changed. The request is refused unless the control plane is verifiably gone.
//	RemovingMachines  the control plane Machines from before are deleted, without the etcd member removal and
//	                  without drain: the etcd cluster they were members of does not exist, and the reset of the
//	                  next step discards the member list. They go first, so that none of them (a machine that
//	                  still runs with lost data, or one the infrastructure provider built again from the old
//	                  bootstrap data) can join the restored cluster as a member nobody accounts for.
//	Restoring         ONE new Machine is created whose bootstrap restores the snapshot before RKE2 starts.
//	Completed         the restored API answers, carries the mark of this request, and the node is Ready. The Node
//	                  objects of the deleted machines, which came back with the snapshot, are deleted; ordinary
//	                  reconciliation scales the control plane up again with ordinary joins.

const (
	// etcdRestoreMinFailedProbes and etcdRestoreMinObservation: the control plane counts as not answering only
	// after this many consecutive probes over at least this time.
	etcdRestoreMinFailedProbes = 5
	etcdRestoreMinObservation  = 3 * time.Minute
	// etcdRestoreProbeInterval is the time between two probes.
	etcdRestoreProbeInterval = 30 * time.Second
	// etcdRestoreDefaultTimeout limits the time the restore machine may take to bring up the restored cluster.
	etcdRestoreDefaultTimeout = 30 * time.Minute
	// etcdRestoreNodeMargin is how much longer than the timeout the node may still start the restore.
	etcdRestoreNodeMargin = 5 * time.Minute
	// etcdRestoreRequeue is how often a running restore is looked at.
	etcdRestoreRequeue = 20 * time.Second
	// etcdRestoreProbeTimeout limits a single connection attempt of a probe.
	etcdRestoreProbeTimeout = 5 * time.Second

	rke2SupervisorPort = 9345
	rke2APIServerPort  = 6443
)

var etcdRestoreName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,252}$`)

// EtcdRestoreProbeResult is what a probe of the control plane saw.
type EtcdRestoreProbeResult struct {
	// APIServerAnswers is true if the control plane endpoint gave any HTTP answer.
	APIServerAnswers bool
	// MachinesAnswering lists the Machines of which an address accepted a connection on the API server or the
	// RKE2 supervisor port.
	MachinesAnswering []string
}

// EtcdRestoreProber probes the control plane endpoint and the addresses of the control plane machines.
type EtcdRestoreProber func(ctx context.Context, endpoint clusterv1.APIEndpoint, machineAddresses map[string][]string) EtcdRestoreProbeResult

// defaultEtcdRestoreProber is the prober used outside of tests. It needs no credentials: an API server that
// answers anything at all (also 401) is alive, and so is a machine that accepts a TCP connection on 6443 or 9345.
// Everything is asked at the same time, so that a probe of machines that are gone takes one timeout, not one each.
func defaultEtcdRestoreProber(ctx context.Context, endpoint clusterv1.APIEndpoint, machineAddresses map[string][]string) EtcdRestoreProbeResult {
	ctx, cancel := context.WithTimeout(ctx, etcdRestoreProbeTimeout)
	defer cancel()

	var (
		result EtcdRestoreProbeResult
		lock   sync.Mutex
		wait   sync.WaitGroup
	)

	wait.Go(func() {
		httpClient := &http.Client{
			Transport: &http.Transport{
				// The probe only asks whether something answers; it sends no credentials and trusts no answer.
				TLSClientConfig:   &tls.Config{InsecureSkipVerify: true}, //nolint:gosec
				DisableKeepAlives: true,
			},
		}

		url := "https://" + net.JoinHostPort(endpoint.Host, strconv.Itoa(int(endpoint.Port))) + "/version"

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return
		}

		resp, err := httpClient.Do(req)
		if err != nil {
			return
		}

		_ = resp.Body.Close()

		lock.Lock()
		defer lock.Unlock()

		result.APIServerAnswers = true
	})

	dialer := &net.Dialer{}

	for machine, addresses := range machineAddresses {
		for _, address := range addresses {
			for _, port := range []int{rke2APIServerPort, rke2SupervisorPort} {
				wait.Go(func() {
					conn, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(address, strconv.Itoa(port)))
					if err != nil {
						return
					}

					_ = conn.Close()

					lock.Lock()
					defer lock.Unlock()

					if !slices.Contains(result.MachinesAnswering, machine) {
						result.MachinesAnswering = append(result.MachinesAnswering, machine)
					}
				})
			}
		}
	}

	wait.Wait()
	sort.Strings(result.MachinesAnswering)

	return result
}

func (r *RKE2ControlPlaneReconciler) etcdRestoreNow() time.Time {
	if r.etcdRestoreClock != nil {
		return r.etcdRestoreClock()
	}

	return time.Now()
}

func (r *RKE2ControlPlaneReconciler) etcdRestoreProbe(ctx context.Context, controlPlane *rke2.ControlPlane) EtcdRestoreProbeResult {
	addresses := map[string][]string{}

	for _, machine := range controlPlane.Machines {
		for _, address := range machine.Status.Addresses {
			if address.Type == clusterv1.MachineInternalIP || address.Type == clusterv1.MachineExternalIP {
				addresses[machine.Name] = append(addresses[machine.Name], address.Address)
			}
		}
	}

	prober := r.etcdRestoreProber
	if prober == nil {
		prober = defaultEtcdRestoreProber
	}

	return prober(ctx, controlPlane.Cluster.Spec.ControlPlaneEndpoint, addresses)
}

// etcdRestoreRequested says whether a restore has to be looked at in this reconcile, and returns its status.
// A request that ended is not looked at again; a restore that has started to delete machines goes on even if the
// request annotation is removed meanwhile.
func etcdRestoreRequested(rcp *controlplanev1.RKE2ControlPlane, now time.Time) (*controlplanev1.EtcdRestoreStatus, bool) {
	status := &controlplanev1.EtcdRestoreStatus{}

	if value, ok := rcp.Annotations[controlplanev1.EtcdRestoreStatusAnnotation]; ok {
		if err := json.Unmarshal([]byte(value), status); err != nil {
			status = &controlplanev1.EtcdRestoreStatus{}
		}
	}

	running := status.Phase == controlplanev1.EtcdRestorePhaseRemovingMachines || status.Phase == controlplanev1.EtcdRestorePhaseRestoring

	value, requested := rcp.Annotations[controlplanev1.EtcdRestoreAnnotation]
	if !requested {
		if running {
			return status, true
		}

		// A request that was withdrawn while it was only being checked leaves nothing behind.
		if status.Phase == controlplanev1.EtcdRestorePhaseChecking {
			delete(rcp.Annotations, controlplanev1.EtcdRestoreStatusAnnotation)
		}

		return nil, false
	}

	request := &controlplanev1.EtcdRestoreRequest{}
	if err := json.Unmarshal([]byte(value), request); err != nil || !etcdRestoreName.MatchString(request.ID) {
		// Without a usable id the refusal is recorded under the id "invalid", once.
		if status.ID != "invalid" || status.Phase != controlplanev1.EtcdRestorePhaseRefused {
			if running {
				return status, true
			}

			status = &controlplanev1.EtcdRestoreStatus{
				ID:          "invalid",
				Phase:       controlplanev1.EtcdRestorePhaseRefused,
				Message:     "the annotation does not carry a JSON object with an id made of letters, digits, dot, dash and underscore. Nothing was changed.",
				StartedAt:   new(metav1.NewTime(now)),
				CompletedAt: new(metav1.NewTime(now)),
			}
			setEtcdRestoreStatus(rcp, status)
		}

		return nil, false
	}

	if status.ID == request.ID {
		return status, !status.Final()
	}

	// Another request while one is changing machines: the running one is finished first.
	if running {
		return status, true
	}

	return &controlplanev1.EtcdRestoreStatus{
		ID:                      request.ID,
		SnapshotName:            request.SnapshotName,
		ConfirmControlPlaneLost: request.ConfirmControlPlaneLost,
		TimeoutSeconds:          request.TimeoutSeconds,
		Phase:                   controlplanev1.EtcdRestorePhaseChecking,
		Message:                 "checking that the control plane is gone; nothing is changed",
		StartedAt:               new(metav1.NewTime(now)),
	}, true
}

func setEtcdRestoreStatus(rcp *controlplanev1.RKE2ControlPlane, status *controlplanev1.EtcdRestoreStatus) {
	value, err := json.Marshal(status)
	if err != nil {
		return
	}

	if rcp.Annotations == nil {
		rcp.Annotations = map[string]string{}
	}

	rcp.Annotations[controlplanev1.EtcdRestoreStatusAnnotation] = string(value)
}

// etcdRestoreRefresh replaces the two restore annotations of the object of this reconcile by what the API server
// holds now. The state of a restore lives in the status annotation; the object of a reconcile comes from a cache,
// and a reconcile that follows a write of that annotation at once would go on from the state before the write.
func (r *RKE2ControlPlaneReconciler) etcdRestoreRefresh(ctx context.Context, rcp *controlplanev1.RKE2ControlPlane) error {
	if r.etcdRestoreReader == nil {
		return nil
	}

	_, requested := rcp.Annotations[controlplanev1.EtcdRestoreAnnotation]
	_, answered := rcp.Annotations[controlplanev1.EtcdRestoreStatusAnnotation]

	if !requested && !answered {
		return nil
	}

	current := &controlplanev1.RKE2ControlPlane{}
	if err := r.etcdRestoreReader.Get(ctx, client.ObjectKeyFromObject(rcp), current); err != nil {
		return fmt.Errorf("etcd restore: reading the RKE2ControlPlane without the cache: %w", err)
	}

	for _, key := range []string{controlplanev1.EtcdRestoreAnnotation, controlplanev1.EtcdRestoreStatusAnnotation} {
		if value, ok := current.Annotations[key]; ok {
			rcp.Annotations[key] = value
		} else {
			delete(rcp.Annotations, key)
		}
	}

	return nil
}

// reconcileEtcdRestore runs a requested restore. It returns done=false when ordinary reconciliation has to go on
// (no request, or the request was refused in this call); done is true whenever an error is returned.
func (r *RKE2ControlPlaneReconciler) reconcileEtcdRestore(
	ctx context.Context,
	controlPlane *rke2.ControlPlane,
) (res ctrl.Result, done bool, err error) {
	rcp := controlPlane.RCP

	if err := r.etcdRestoreRefresh(ctx, rcp); err != nil {
		return ctrl.Result{}, true, err
	}

	now := r.etcdRestoreNow()

	status, active := etcdRestoreRequested(rcp, now)
	if !active {
		return ctrl.Result{}, false, nil
	}

	logger := ctrl.LoggerFrom(ctx).WithValues("etcdRestore", status.ID)
	ctx = ctrl.LoggerInto(ctx, logger)
	before := *status

	defer func() {
		setEtcdRestoreStatus(rcp, status)

		if before.Phase != status.Phase {
			logger.Info("etcd restore: "+string(status.Phase), "message", status.Message)

			if r.recorder != nil {
				eventType := corev1.EventTypeNormal
				if status.Phase == controlplanev1.EtcdRestorePhaseRefused || status.Phase == controlplanev1.EtcdRestorePhaseFailed {
					eventType = corev1.EventTypeWarning
				}

				r.recorder.Eventf(rcp, eventType, "EtcdRestore"+string(status.Phase), "etcd restore %s: %s", status.ID, status.Message)
			}
		}
	}()

	switch status.Phase {
	case controlplanev1.EtcdRestorePhaseChecking:
		res, err = r.etcdRestoreCheck(ctx, controlPlane, status, now)
	case controlplanev1.EtcdRestorePhaseRemovingMachines:
		res, err = r.etcdRestoreRemoveMachines(ctx, controlPlane, status, now)
	case controlplanev1.EtcdRestorePhaseRestoring:
		res, err = r.etcdRestoreRestore(ctx, controlPlane, status, now)
	case controlplanev1.EtcdRestorePhaseCompleted, controlplanev1.EtcdRestorePhaseRefused, controlplanev1.EtcdRestorePhaseFailed:
	}

	// A request that ended without having changed a machine in this call hands over to ordinary reconciliation at
	// once: for a control plane that answers this is what keeps it reconciled as if nothing had been asked.
	if status.Phase == controlplanev1.EtcdRestorePhaseRefused && err == nil {
		return ctrl.Result{}, false, nil
	}

	if err == nil && res.IsZero() {
		res = ctrl.Result{Requeue: true}
	}

	return res, true, err
}

func etcdRestoreEndf(status *controlplanev1.EtcdRestoreStatus, phase controlplanev1.EtcdRestorePhase, now time.Time, format string, args ...any) {
	status.Phase = phase
	status.Message = fmt.Sprintf(format, args...)
	status.CompletedAt = new(metav1.NewTime(now))
}

// etcdRestoreStaticChecks are the checks that need no observation. They return the reason of a refusal.
func (r *RKE2ControlPlaneReconciler) etcdRestoreStaticChecks(
	ctx context.Context,
	controlPlane *rke2.ControlPlane,
	status *controlplanev1.EtcdRestoreStatus,
) (string, error) {
	rcp, cluster := controlPlane.RCP, controlPlane.Cluster

	switch {
	case !etcdRestoreName.MatchString(status.SnapshotName):
		return fmt.Sprintf("snapshotName %q is not a snapshot name (letters, digits, dot, dash, underscore)", status.SnapshotName), nil
	case !ptr.Deref(rcp.Status.Initialization.ControlPlaneInitialized, false):
		return "the control plane was never initialized: there is nothing to restore, it initializes by itself", nil
	case !cluster.DeletionTimestamp.IsZero() || !rcp.DeletionTimestamp.IsZero():
		return "the cluster is being deleted", nil
	case !controlPlane.UsesEmbeddedEtcd():
		return "the control plane does not use the embedded etcd", nil
	case rcp.Spec.ServerConfig.Etcd.BackupConfig.S3 == nil:
		return "the control plane has no S3 target for etcd snapshots (spec.serverConfig.etcd.backupConfig.s3); " +
			"a new machine can restore from nowhere else", nil
	case rcp.Spec.AgentConfig.Format == bootstrapv1.Ignition:
		return "the Ignition bootstrap format is not supported for a restore", nil
	}

	if _, found := rcp.Annotations[controlplanev1.LegacyRKE2ControlPlane]; found {
		return "a legacy control plane is not supported for a restore", nil
	}

	// The token and the certificate authorities of the lost cluster: the snapshot is useless without them, and the
	// bootstrap provider never generates them for a restore.
	needed := []string{bsutil.TokenName(cluster.Name)}
	for _, certificate := range secret.NewCertificatesForInitialControlPlane() {
		needed = append(needed, secret.Name(cluster.Name, certificate.GetPurpose()))
	}

	for _, name := range needed {
		if err := r.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: name}, &corev1.Secret{}); err != nil {
			if apierrors.IsNotFound(err) {
				return fmt.Sprintf("Secret %s of the cluster does not exist; the snapshot cannot be used without it", name), nil
			}

			return "", fmt.Errorf("reading Secret %s: %w", name, err)
		}
	}

	return "", nil
}

// machineGoneEvidence says whether the infrastructure reports a control plane machine as gone, and why (not).
func machineGoneEvidence(machine *clusterv1.Machine, infra *unstructured.Unstructured) (bool, string) {
	if !machine.DeletionTimestamp.IsZero() {
		return true, "is being deleted"
	}

	if machine.Status.Phase == string(clusterv1.MachinePhaseFailed) {
		return true, "is in phase Failed"
	}

	if infra == nil {
		return true, "has no infrastructure object"
	}

	condition := conditions.Get(machine, clusterv1.MachineInfrastructureReadyCondition)
	if condition != nil && condition.Status == metav1.ConditionFalse {
		return true, "InfrastructureReady is False (" + condition.Reason + ")"
	}

	if provisioned, found, err := unstructured.NestedBool(infra.Object, "status", "initialization", "provisioned"); err == nil && found && !provisioned {
		return true, "its infrastructure object reports provisioned=false"
	}

	if ready, found, err := unstructured.NestedBool(infra.Object, "status", "ready"); err == nil && found && !ready {
		return true, "its infrastructure object reports ready=false"
	}

	return false, "the infrastructure provider reports it provisioned and ready"
}

// etcdRestoreCheck is the guard. It changes nothing but the status annotation.
func (r *RKE2ControlPlaneReconciler) etcdRestoreCheck(
	ctx context.Context,
	controlPlane *rke2.ControlPlane,
	status *controlplanev1.EtcdRestoreStatus,
	now time.Time,
) (ctrl.Result, error) {
	const unchanged = " Nothing was changed."

	reason, err := r.etcdRestoreStaticChecks(ctx, controlPlane, status)
	if err != nil {
		return ctrl.Result{}, err
	}

	if reason != "" {
		etcdRestoreEndf(status, controlplanev1.EtcdRestorePhaseRefused, now, "%s.%s", reason, unchanged)

		return ctrl.Result{}, nil
	}

	if status.LastProbe != nil {
		if wait := etcdRestoreProbeInterval - now.Sub(status.LastProbe.Time); wait > 0 {
			return ctrl.Result{RequeueAfter: wait}, nil
		}
	}

	probe := r.etcdRestoreProbe(ctx, controlPlane)
	// The interval counts from the end of a probe.
	status.LastProbe = new(metav1.NewTime(r.etcdRestoreNow()))

	if probe.APIServerAnswers {
		etcdRestoreEndf(status, controlplanev1.EtcdRestorePhaseRefused, now,
			"the API server of the cluster answers at %s: a control plane that answers is never rebuilt (restore it in place).%s",
			controlPlane.Cluster.Spec.ControlPlaneEndpoint.String(), unchanged)

		return ctrl.Result{}, nil
	}

	if len(probe.MachinesAnswering) > 0 && !status.ConfirmControlPlaneLost {
		etcdRestoreEndf(status, controlplanev1.EtcdRestorePhaseRefused, now,
			"control plane machines still accept connections on port %d or %d: %s. "+
				"If their etcd data is lost all the same, request the restore with confirmControlPlaneLost.%s",
			rke2APIServerPort, rke2SupervisorPort, strings.Join(probe.MachinesAnswering, ", "), unchanged)

		return ctrl.Result{}, nil
	}

	status.FailedProbes++
	if status.FirstFailedProbe == nil {
		status.FirstFailedProbe = new(metav1.NewTime(now))
	}

	observed := now.Sub(status.FirstFailedProbe.Time)
	if status.FailedProbes < etcdRestoreMinFailedProbes || observed < etcdRestoreMinObservation {
		status.Message = fmt.Sprintf(
			"neither the API server nor a control plane machine answers (probe %d of at least %d, for %s of at least %s); nothing is changed",
			status.FailedProbes, etcdRestoreMinFailedProbes, observed.Round(time.Second), etcdRestoreMinObservation)

		return ctrl.Result{RequeueAfter: etcdRestoreProbeInterval}, nil
	}

	// The infrastructure's view, judged at the end of the observation so that a provider has had time to notice.
	var present []string

	for _, machine := range controlPlane.Machines.SortedByCreationTimestamp() {
		if gone, why := machineGoneEvidence(machine, controlPlane.InfraResources[machine.Name]); !gone {
			present = append(present, fmt.Sprintf("%s (%s)", machine.Name, why))
		}
	}

	if len(present) > 0 && !status.ConfirmControlPlaneLost {
		etcdRestoreEndf(status, controlplanev1.EtcdRestorePhaseRefused, now,
			"the API server does not answer, but the infrastructure does not report these control plane machines as gone: %s. "+
				"A control plane that is only unreachable from here must not be rebuilt. "+
				"If the machines are lost or their etcd data is, request the restore with confirmControlPlaneLost.%s",
			strings.Join(present, ", "), unchanged)

		return ctrl.Result{}, nil
	}

	evidence := "the infrastructure reports every control plane machine as gone"
	if len(present) > 0 {
		evidence = fmt.Sprintf("the loss of the control plane was confirmed in the request (%d machines are not reported as gone)", len(present))
	}

	status.Phase = controlplanev1.EtcdRestorePhaseRemovingMachines
	status.Message = fmt.Sprintf("the API server did not answer in %d probes over %s and %s; "+
		"the control plane machines from before are deleted, then a new machine restores snapshot %s",
		status.FailedProbes, observed.Round(time.Second), evidence, status.SnapshotName)

	return ctrl.Result{Requeue: true}, nil
}

// etcdRestoreMarkerReader is implemented by a workload cluster that can read the mark a restored control plane
// carries (rke2.Workload does).
type etcdRestoreMarkerReader interface {
	EtcdRestoreMarker(ctx context.Context) (string, error)
}

func etcdRestoreMarker(ctx context.Context, workloadCluster rke2.WorkloadCluster) (string, error) {
	reader, ok := workloadCluster.(etcdRestoreMarkerReader)
	if !ok {
		return "", fmt.Errorf("the workload cluster client %T cannot read the mark of a restore", workloadCluster)
	}

	return reader.EtcdRestoreMarker(ctx)
}

// etcdRestoreNodeRemover is implemented by a workload cluster that can delete Node objects (rke2.Workload does).
type etcdRestoreNodeRemover interface {
	DeleteNodes(ctx context.Context, names []string) ([]string, error)
}

// etcdRestoreDeleteNodes deletes the Node objects of the machines that were deleted for the restore; never the node
// of the restore machine.
func etcdRestoreDeleteNodes(ctx context.Context, workloadCluster rke2.WorkloadCluster, nodes []string, keep string) ([]string, error) {
	names := make([]string, 0, len(nodes))

	for _, node := range nodes {
		if node != keep {
			names = append(names, node)
		}
	}

	if len(names) == 0 {
		return nil, nil
	}

	remover, ok := workloadCluster.(etcdRestoreNodeRemover)
	if !ok {
		return nil, fmt.Errorf("the workload cluster client %T cannot delete nodes", workloadCluster)
	}

	return remover.DeleteNodes(ctx, names)
}

func etcdRestoreMachine(machines collections.Machines, id string) *clusterv1.Machine {
	for _, machine := range machines {
		if machine.Annotations[controlplanev1.EtcdRestoreMachineAnnotation] == id {
			return machine
		}
	}

	return nil
}

// etcdRestoreRemoveMachines deletes the control plane machines from before the restore. The first deletion is the
// point of no return, so the API server is asked one last time before it.
func (r *RKE2ControlPlaneReconciler) etcdRestoreRemoveMachines(
	ctx context.Context,
	controlPlane *rke2.ControlPlane,
	status *controlplanev1.EtcdRestoreStatus,
	now time.Time,
) (ctrl.Result, error) {
	machines := controlPlane.Machines.SortedByCreationTimestamp()

	if controlPlane.Machines.Filter(collections.HasDeletionTimestamp).Len() == 0 && len(machines) > 0 {
		if probe := r.etcdRestoreProbe(ctx, controlPlane); probe.APIServerAnswers {
			etcdRestoreEndf(status, controlplanev1.EtcdRestorePhaseRefused, now,
				"the API server of the cluster answers again at %s: a control plane that answers is never rebuilt. Nothing was changed.",
				controlPlane.Cluster.Spec.ControlPlaneEndpoint.String())

			return ctrl.Result{}, nil
		}
	}

	remaining := make([]string, 0, len(machines))

	for _, machine := range machines {
		// Every control plane machine that exists now is from before the restore (or the restore machine of an
		// earlier request that failed): nothing creates control plane machines while a restore runs.
		if err := r.etcdRestoreDeleteMachine(ctx, machine); err != nil {
			return ctrl.Result{}, fmt.Errorf("etcd restore: %w", err)
		}

		// The Node of this machine comes back with the snapshot; it is deleted when the restored cluster answers.
		if node := machine.Status.NodeRef.Name; node != "" && !slices.Contains(status.RemovedNodes, node) {
			status.RemovedNodes = append(status.RemovedNodes, node)
		}

		remaining = append(remaining, machine.Name)
	}

	if len(remaining) > 0 {
		status.Message = "the control plane is gone; waiting for the machines from before to be deleted: " + strings.Join(remaining, ", ")

		return ctrl.Result{RequeueAfter: etcdRestoreRequeue}, nil
	}

	status.Phase = controlplanev1.EtcdRestorePhaseRestoring
	status.RestoreStartedAt = new(metav1.NewTime(now))
	status.Message = "no control plane machine from before is left; a new machine restores snapshot " + status.SnapshotName

	return ctrl.Result{Requeue: true}, nil
}

// etcdRestoreRestore creates the one machine that restores the snapshot and waits for the restored cluster.
func (r *RKE2ControlPlaneReconciler) etcdRestoreRestore(
	ctx context.Context,
	controlPlane *rke2.ControlPlane,
	status *controlplanev1.EtcdRestoreStatus,
	now time.Time,
) (ctrl.Result, error) {
	logger := ctrl.LoggerFrom(ctx)
	rcp, cluster := controlPlane.RCP, controlPlane.Cluster

	// The list of this reconcile may come from a cache; the machine must not be created twice.
	ownedMachines, err := r.managementClusterUncached.GetMachinesForCluster(
		ctx, cluster, collections.OwnedMachines(rcp, controlplanev1.GroupVersion.WithKind("RKE2ControlPlane").GroupKind()))
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("etcd restore: uncached read of control plane machines: %w", err)
	}

	machine := etcdRestoreMachine(ownedMachines, status.ID)

	if machine == nil && status.Machine == "" {
		if len(ownedMachines) > 0 {
			// Cannot happen while this controller is the only one that creates control plane machines.
			return ctrl.Result{}, fmt.Errorf("etcd restore: %d control plane machines exist before the restore machine was created: %s",
				len(ownedMachines), strings.Join(ownedMachines.Names(), ", "))
		}

		// The node restores only until this controller has given up on it: the bootstrap data stays as long as the
		// Machine, and a machine that is started again from it later must not restore the old snapshot again.
		timeout := etcdRestoreDefaultTimeout
		if status.TimeoutSeconds > 0 {
			timeout = time.Duration(status.TimeoutSeconds) * time.Second
		}

		restore, err := json.Marshal(bootstrapv1.EtcdRestoreBootstrap{
			ID:           status.ID,
			SnapshotName: status.SnapshotName,
			NotAfter:     new(metav1.NewTime(now.Add(timeout + etcdRestoreNodeMargin).UTC().Truncate(time.Second))),
		})
		if err != nil {
			return ctrl.Result{}, err
		}

		fd, err := controlPlane.NextFailureDomainForScaleUp(ctx)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("etcd restore: failed to determine failure domain: %w", err)
		}

		if err := r.cloneConfigsAndGenerateMachineWithAnnotations(ctx, cluster, rcp, controlPlane.InitialControlPlaneConfig(), fd,
			map[string]string{bootstrapv1.EtcdRestoreAnnotation: string(restore)},
			map[string]string{controlplanev1.EtcdRestoreMachineAnnotation: status.ID},
		); err != nil {
			return ctrl.Result{}, fmt.Errorf("etcd restore: failed to create the restore machine: %w", err)
		}

		ownedMachines, err = r.managementClusterUncached.GetMachinesForCluster(
			ctx, cluster, collections.OwnedMachines(rcp, controlplanev1.GroupVersion.WithKind("RKE2ControlPlane").GroupKind()))
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("etcd restore: uncached read of control plane machines: %w", err)
		}

		if machine = etcdRestoreMachine(ownedMachines, status.ID); machine != nil {
			status.Machine = machine.Name
		}

		status.Message = fmt.Sprintf("machine %s restores snapshot %s before RKE2 starts", status.Machine, status.SnapshotName)

		return ctrl.Result{RequeueAfter: etcdRestoreRequeue}, nil
	}

	if machine == nil {
		// The restore machine was deleted by somebody else.
		etcdRestoreEndf(status, controlplanev1.EtcdRestorePhaseFailed, now,
			"the restore machine %s does not exist any more; the control plane has no machine. Request the restore again", status.Machine)

		return ctrl.Result{}, nil
	}

	status.Machine = machine.Name

	timeout := etcdRestoreDefaultTimeout
	if status.TimeoutSeconds > 0 {
		timeout = time.Duration(status.TimeoutSeconds) * time.Second
	}

	started := now
	if status.RestoreStartedAt != nil {
		started = status.RestoreStartedAt.Time
	}

	waitingFor := "the API server of the restored cluster does not answer yet"

	if workloadCluster, err := controlPlane.GetWorkloadCluster(ctx); err == nil {
		marker, err := etcdRestoreMarker(ctx, workloadCluster)

		switch {
		case err != nil:
			waitingFor = "the API server does not answer yet (" + err.Error() + ")"
		case marker != status.ID:
			waitingFor = fmt.Sprintf("an API server answers, but it does not carry the mark of this restore (ConfigMap kube-system/%s has id %q)",
				bootstrapv1.EtcdRestoreMarkerName, marker)
		case !machine.Status.NodeRef.IsDefined():
			waitingFor = "etcd is restored; the restore machine has no node yet"
		case !conditions.IsTrue(machine, clusterv1.MachineNodeReadyCondition):
			waitingFor = "etcd is restored; the node of the restore machine is not Ready yet"
		default:
			// The Node objects of the machines that were deleted came back with the snapshot. Nothing will ever make
			// them Ready, and as control plane nodes without a Machine they keep the control plane reported unhealthy.
			removed, err := etcdRestoreDeleteNodes(ctx, workloadCluster, status.RemovedNodes, machine.Status.NodeRef.Name)
			if err != nil {
				waitingFor = "etcd is restored; removing the nodes of the machines from before: " + err.Error()

				break
			}

			note := ""
			if len(removed) > 0 {
				note = " The Node objects of the machines from before were deleted: " + strings.Join(removed, ", ") + "."
			}

			if method := rcp.Spec.RegistrationMethod; method != controlplanev1.RegistrationMethodControlPlaneEndpoint &&
				method != controlplanev1.RegistrationMethodAddress {
				note += " Agents registered with a machine address of the lost control plane (registrationMethod is not " +
					"control-plane-endpoint or address): roll out the worker machines so that they find the new servers."
			}

			etcdRestoreEndf(status, controlplanev1.EtcdRestorePhaseCompleted, now,
				"snapshot %s was restored on machine %s and its node is Ready; "+
					"the control plane is scaled up to its replicas by ordinary joins.%s",
				status.SnapshotName, machine.Name, note)

			return ctrl.Result{Requeue: true}, nil
		}
	}

	if !machine.DeletionTimestamp.IsZero() {
		etcdRestoreEndf(status, controlplanev1.EtcdRestorePhaseFailed, now,
			"the restore machine %s is being deleted before the restored cluster came up; the control plane has no machine. "+
				"Request the restore again", machine.Name)

		return ctrl.Result{}, nil
	}

	if now.Sub(started) > timeout {
		logger.Info("etcd restore timed out, deleting the restore machine", "machine", machine.Name, "waitingFor", waitingFor)

		if err := r.etcdRestoreDeleteMachine(ctx, machine); err != nil {
			return ctrl.Result{}, err
		}

		etcdRestoreEndf(status, controlplanev1.EtcdRestorePhaseFailed, now,
			"machine %s did not bring up the restored cluster within %s (%s). It was deleted; the control plane has no machine now. "+
				"The reason is in the journal of that machine (unit rke2-etcd-restore): typically the bucket has no object %s "+
				"or cannot be reached. Request the restore again (another id) when that is corrected",
			machine.Name, timeout, waitingFor, status.SnapshotName)

		return ctrl.Result{}, nil
	}

	status.Message = fmt.Sprintf("machine %s restores snapshot %s: %s (%s of at most %s)",
		machine.Name, status.SnapshotName, waitingFor, now.Sub(started).Round(time.Second), timeout)

	return ctrl.Result{RequeueAfter: etcdRestoreRequeue}, nil
}

// etcdRestoreDeleteMachine deletes a control plane Machine without the etcd member removal and without drain: used
// for machines of a control plane that is gone (there is no etcd cluster to remove a member from, and the reset
// discards the member list), and for a restore machine that never came up.
func (r *RKE2ControlPlaneReconciler) etcdRestoreDeleteMachine(ctx context.Context, machine *clusterv1.Machine) error {
	_, preTerminate := machine.Annotations[controlplanev1.PreTerminateHookCleanupAnnotation]
	_, preDrain := machine.Annotations[controlplanev1.PreDrainLoadbalancerExclusionAnnotation]

	if preTerminate || preDrain ||
		machine.Annotations[clusterv1.ExcludeNodeDrainingAnnotation] != trueString ||
		machine.Annotations[clusterv1.ExcludeWaitForNodeVolumeDetachAnnotation] != trueString {
		machineOriginal := machine.DeepCopy()

		if machine.Annotations == nil {
			machine.Annotations = map[string]string{}
		}

		// The hooks would wait for the etcd member removal and the load balancer exclusion in a cluster in which
		// this machine has no member and no node that could be drained.
		delete(machine.Annotations, controlplanev1.PreTerminateHookCleanupAnnotation)
		delete(machine.Annotations, controlplanev1.PreDrainLoadbalancerExclusionAnnotation)
		machine.Annotations[clusterv1.ExcludeNodeDrainingAnnotation] = trueString
		machine.Annotations[clusterv1.ExcludeWaitForNodeVolumeDetachAnnotation] = trueString

		if err := r.Patch(ctx, machine, client.MergeFrom(machineOriginal)); err != nil {
			return fmt.Errorf("removing the delete hooks from Machine %s: %w", machine.Name, err)
		}
	}

	if !machine.DeletionTimestamp.IsZero() {
		return nil
	}

	if err := r.Delete(ctx, machine); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("deleting Machine %s: %w", machine.Name, err)
	}

	return nil
}
