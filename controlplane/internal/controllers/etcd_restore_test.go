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
	"encoding/json"
	"errors"
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/collections"
	"sigs.k8s.io/cluster-api/util/test/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"

	bootstrapv1 "github.com/rancher/cluster-api-provider-rke2/bootstrap/api/v1beta2"
	controlplanev1 "github.com/rancher/cluster-api-provider-rke2/controlplane/api/v1beta2"
	"github.com/rancher/cluster-api-provider-rke2/pkg/rke2"
	"github.com/rancher/cluster-api-provider-rke2/pkg/secret"
	bsutil "github.com/rancher/cluster-api-provider-rke2/pkg/util"
)

// restoreTestManagement is a management cluster whose workload cluster is a fake: unreachable, or with a mark.
type restoreTestManagement struct {
	*rke2.Management

	unreachable  bool
	marker       string
	nodes        map[string]bool
	deletedNodes []string
}

func (m *restoreTestManagement) GetWorkloadCluster(_ context.Context, _ *clusterv1.Cluster) (rke2.WorkloadCluster, error) {
	if m.unreachable {
		return nil, &rke2.RemoteClusterConnectionError{Name: "test", Err: errors.New("connection refused")}
	}

	return &restoreTestWorkload{management: m}, nil
}

type restoreTestWorkload struct {
	rke2.WorkloadCluster

	management *restoreTestManagement
}

func (w *restoreTestWorkload) DeleteNodes(_ context.Context, names []string) ([]string, error) {
	deleted := []string{}

	for _, name := range names {
		if w.management.nodes[name] {
			delete(w.management.nodes, name)

			deleted = append(deleted, name)
		}
	}

	w.management.deletedNodes = append(w.management.deletedNodes, deleted...)

	return deleted, nil
}

func (w *restoreTestWorkload) EtcdRestoreMarker(_ context.Context) (string, error) {
	return w.management.marker, nil
}

var _ = Describe("Restore of a lost control plane from an etcd snapshot", func() {
	const (
		finalizer = "test/restore"
		snapshot  = "etcd-snapshot-cp-1-1796000000"
	)

	var (
		cl       client.Client
		ns       *corev1.Namespace
		cluster  *clusterv1.Cluster
		rcp      *controlplanev1.RKE2ControlPlane
		r        *RKE2ControlPlaneReconciler
		mgmt     *restoreTestManagement
		now      time.Time
		probe    EtcdRestoreProbeResult
		probes   int
		machines []*clusterv1.Machine
	)

	request := func(id string, confirm bool) {
		value, err := json.Marshal(controlplanev1.EtcdRestoreRequest{ID: id, SnapshotName: snapshot, ConfirmControlPlaneLost: confirm})
		Expect(err).ToNot(HaveOccurred())

		if rcp.Annotations == nil {
			rcp.Annotations = map[string]string{}
		}

		rcp.Annotations[controlplanev1.EtcdRestoreAnnotation] = string(value)
	}

	status := func() *controlplanev1.EtcdRestoreStatus {
		value, ok := rcp.Annotations[controlplanev1.EtcdRestoreStatusAnnotation]
		if !ok {
			return nil
		}

		st := &controlplanev1.EtcdRestoreStatus{}
		Expect(json.Unmarshal([]byte(value), st)).To(Succeed())

		return st
	}

	ownedMachines := func() collections.Machines {
		owned, err := collections.GetFilteredMachinesForCluster(ctx, cl, cluster,
			collections.OwnedMachines(rcp, controlplanev1.GroupVersion.WithKind("RKE2ControlPlane").GroupKind()))
		Expect(err).ToNot(HaveOccurred())

		return owned
	}

	// reconcile runs one pass of the restore with the objects as they are stored now.
	reconcile := func() bool {
		cp, err := rke2.NewControlPlane(ctx, mgmt, cl, cluster, rcp, ownedMachines())
		Expect(err).ToNot(HaveOccurred())

		_, done, err := r.reconcileEtcdRestore(ctx, cp)
		Expect(err).ToNot(HaveOccurred())

		return done
	}

	// observe runs the probes of the guard until the observation is long enough or the request ended.
	observe := func() {
		for range etcdRestoreMinFailedProbes + 3 {
			reconcile()

			now = now.Add(etcdRestoreProbeInterval + 15*time.Second)

			if st := status(); st == nil || st.Phase != controlplanev1.EtcdRestorePhaseChecking {
				return
			}
		}
	}

	infraMachine := func(name string, ready *bool) {
		obj := &unstructured.Unstructured{}
		obj.SetAPIVersion(builder.InfrastructureGroupVersion.String())
		obj.SetKind(builder.GenericInfrastructureMachineKind)
		obj.SetNamespace(ns.Name)
		obj.SetName(name)

		Expect(cl.Create(ctx, obj)).To(Succeed())

		if ready != nil {
			// The generic infrastructure machine has a status subresource.
			Expect(unstructured.SetNestedField(obj.Object, *ready, "status", "ready")).To(Succeed())
			Expect(cl.Status().Update(ctx, obj)).To(Succeed())
		}
	}

	BeforeEach(func() {
		var err error

		cl, err = client.New(testEnv.Config, client.Options{Scheme: testEnv.GetScheme()})
		Expect(err).ToNot(HaveOccurred())

		ns, err = testEnv.CreateNamespace(ctx, "etcd-restore")
		Expect(err).ToNot(HaveOccurred())

		cluster = &clusterv1.Cluster{
			ObjectMeta: metav1.ObjectMeta{Name: "lost", Namespace: ns.Name},
			Spec: clusterv1.ClusterSpec{
				ControlPlaneEndpoint: clusterv1.APIEndpoint{Host: "192.0.2.10", Port: 6443},
			},
		}
		Expect(cl.Create(ctx, cluster)).To(Succeed())

		template := &unstructured.Unstructured{}
		template.SetAPIVersion(builder.InfrastructureGroupVersion.String())
		template.SetKind(builder.GenericInfrastructureMachineTemplateKind)
		template.SetNamespace(ns.Name)
		template.SetName("cp")
		Expect(unstructured.SetNestedMap(template.Object, map[string]any{"size": "small"}, "spec", "template", "spec")).To(Succeed())
		Expect(cl.Create(ctx, template)).To(Succeed())

		rcp = &controlplanev1.RKE2ControlPlane{
			TypeMeta: metav1.TypeMeta{APIVersion: controlplanev1.GroupVersion.String(), Kind: rke2ControlPlaneKind},
			ObjectMeta: metav1.ObjectMeta{
				Name:      "lost-cp",
				Namespace: ns.Name,
			},
			Spec: controlplanev1.RKE2ControlPlaneSpec{
				Replicas:           ptr.To[int32](3),
				Version:            "v1.37.1+rke2r1",
				RegistrationMethod: controlplanev1.RegistrationMethodControlPlaneEndpoint,
				RolloutStrategy:    &controlplanev1.RolloutStrategy{Type: controlplanev1.RollingUpdateStrategyType},
				MachineTemplate: controlplanev1.RKE2ControlPlaneMachineTemplate{
					Spec: controlplanev1.RKE2ControlPlaneMachineTemplateSpec{
						InfrastructureRef: clusterv1.ContractVersionedObjectReference{
							APIGroup: builder.InfrastructureGroupVersion.Group,
							Kind:     builder.GenericInfrastructureMachineTemplateKind,
							Name:     "cp",
						},
					},
				},
				ServerConfig: controlplanev1.RKE2ServerConfig{
					Etcd: controlplanev1.EtcdConfig{
						BackupConfig: controlplanev1.EtcdBackupConfig{
							S3: &controlplanev1.EtcdS3{Endpoint: "s3.example.test:9000", Bucket: "snapshots"},
						},
					},
				},
			},
		}
		Expect(cl.Create(ctx, rcp)).To(Succeed())
		rcp.TypeMeta = metav1.TypeMeta{APIVersion: controlplanev1.GroupVersion.String(), Kind: rke2ControlPlaneKind}
		rcp.Status.Initialization.ControlPlaneInitialized = ptr.To(true)

		names := []string{bsutil.TokenName(cluster.Name)}
		for _, certificate := range secret.NewCertificatesForInitialControlPlane() {
			names = append(names, secret.Name(cluster.Name, certificate.GetPurpose()))
		}

		for _, name := range names {
			Expect(cl.Create(ctx, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns.Name},
				Data:       map[string][]byte{"value": []byte("x")},
			})).To(Succeed())
		}

		// Three control plane machines from before the loss. Their infrastructure objects do not exist: that is
		// what an infrastructure provider that noticed the loss looks like at its plainest.
		machines = nil

		for i := range 3 {
			machine := &clusterv1.Machine{
				ObjectMeta: metav1.ObjectMeta{
					Name:       fmt.Sprintf("lost-cp-%d", i),
					Namespace:  ns.Name,
					Finalizers: []string{finalizer},
					Labels:     rke2.ControlPlaneLabelsForCluster(cluster.Name),
					Annotations: map[string]string{
						controlplanev1.PreTerminateHookCleanupAnnotation: "",
					},
					OwnerReferences: []metav1.OwnerReference{
						*metav1.NewControllerRef(rcp, controlplanev1.GroupVersion.WithKind(rke2ControlPlaneKind)),
					},
				},
				Spec: clusterv1.MachineSpec{
					ClusterName: cluster.Name,
					Bootstrap:   clusterv1.Bootstrap{DataSecretName: ptr.To("dummy")},
					InfrastructureRef: clusterv1.ContractVersionedObjectReference{
						APIGroup: builder.InfrastructureGroupVersion.Group,
						Kind:     builder.GenericInfrastructureMachineKind,
						Name:     fmt.Sprintf("lost-cp-%d", i),
					},
				},
			}
			Expect(cl.Create(ctx, machine)).To(Succeed())

			machine.Status.Addresses = clusterv1.MachineAddresses{{Type: clusterv1.MachineInternalIP, Address: fmt.Sprintf("192.0.2.%d", 20+i)}}
			machine.Status.NodeRef = clusterv1.MachineNodeReference{Name: fmt.Sprintf("lost-node-%d", i)}
			Expect(cl.Status().Update(ctx, machine)).To(Succeed())

			machines = append(machines, machine)
		}

		now = time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
		probe = EtcdRestoreProbeResult{}
		probes = 0
		// The restored cluster: the nodes of two of the lost machines are in the snapshot, the third joined after it.
		mgmt = &restoreTestManagement{
			Management:  &rke2.Management{Client: cl},
			unreachable: true,
			nodes:       map[string]bool{"lost-node-0": true, "lost-node-1": true, "restored-node": true, "worker": true},
		}
		r = &RKE2ControlPlaneReconciler{
			Client:                    cl,
			Scheme:                    testEnv.GetScheme(),
			managementCluster:         mgmt,
			managementClusterUncached: &rke2.Management{Client: cl},
			etcdRestoreClock:          func() time.Time { return now },
			etcdRestoreProber: func(_ context.Context, endpoint clusterv1.APIEndpoint, addresses map[string][]string) EtcdRestoreProbeResult {
				defer GinkgoRecover()

				probes++

				Expect(endpoint.Host).To(Equal("192.0.2.10"))
				Expect(addresses).To(HaveLen(3), "every control plane machine with an address is probed")

				return probe
			},
		}
	})

	AfterEach(func() {
		for _, machine := range ownedMachines() {
			machine.Finalizers = nil
			Expect(cl.Update(ctx, machine)).To(Succeed())
		}

		Expect(testEnv.Cleanup(ctx, rcp, cluster, ns)).To(Succeed())
	})

	expectNothingTouched := func() {
		owned := ownedMachines()
		Expect(owned).To(HaveLen(3), "no machine may be created or removed")

		for _, machine := range owned {
			Expect(machine.DeletionTimestamp.IsZero()).To(BeTrue(), "machine %s must not be deleted", machine.Name)
			Expect(machine.Annotations).To(HaveKey(controlplanev1.PreTerminateHookCleanupAnnotation))
		}

		configs := &bootstrapv1.RKE2ConfigList{}
		Expect(cl.List(ctx, configs, client.InNamespace(ns.Name))).To(Succeed())
		Expect(configs.Items).To(BeEmpty(), "no bootstrap configuration may be created")
	}

	It("does nothing without a request", func() {
		Expect(reconcile()).To(BeFalse())
		Expect(status()).To(BeNil())
		Expect(probes).To(BeZero())
		expectNothingTouched()
	})

	It("refuses a request it cannot read, once, and reconciles on", func() {
		rcp.Annotations = map[string]string{controlplanev1.EtcdRestoreAnnotation: "restore please"}

		Expect(reconcile()).To(BeFalse())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRefused))
		Expect(reconcile()).To(BeFalse())
		Expect(probes).To(BeZero())
		expectNothingTouched()
	})

	It("never rebuilds a control plane whose API server answers (the guard)", func() {
		probe.APIServerAnswers = true
		// Even with the operator's confirmation, and with machines the infrastructure reports as gone.
		request("r1", true)

		Expect(reconcile()).To(BeFalse(), "a refused request hands over to ordinary reconciliation in the same pass")

		st := status()
		Expect(st.Phase).To(Equal(controlplanev1.EtcdRestorePhaseRefused))
		Expect(st.Message).To(ContainSubstring("answers"))
		Expect(st.Message).To(ContainSubstring("Nothing was changed"))
		expectNothingTouched()

		By("not looking at a request that ended again, even when the cluster is gone later")
		probe.APIServerAnswers = false
		before := probes

		observe()
		Expect(probes).To(Equal(before))
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRefused))
		expectNothingTouched()
	})

	It("refuses when the API server answers once during the observation", func() {
		request("r1", false)

		Expect(reconcile()).To(BeTrue())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseChecking))

		now = now.Add(time.Minute)
		Expect(reconcile()).To(BeTrue())
		Expect(status().FailedProbes).To(BeEquivalentTo(2))

		now = now.Add(time.Minute)
		probe.APIServerAnswers = true
		Expect(reconcile()).To(BeFalse())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRefused))
		expectNothingTouched()
	})

	It("observes for at least five probes over three minutes before anything is created", func() {
		request("r1", false)

		for i := range etcdRestoreMinFailedProbes - 1 {
			Expect(reconcile()).To(BeTrue())
			Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseChecking), "probe %d", i+1)

			By("not probing again before the interval is over")
			before := probes
			Expect(reconcile()).To(BeTrue())
			Expect(probes).To(Equal(before))

			now = now.Add(etcdRestoreProbeInterval)
		}

		// Five probes, but only two minutes: not long enough.
		Expect(reconcile()).To(BeTrue())
		Expect(status().FailedProbes).To(BeEquivalentTo(etcdRestoreMinFailedProbes))
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseChecking))
		expectNothingTouched()

		now = now.Add(2 * time.Minute)
		Expect(reconcile()).To(BeTrue())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRemovingMachines))
		expectNothingTouched()
	})

	It("refuses when a control plane machine still accepts connections, unless the loss is confirmed", func() {
		probe.MachinesAnswering = []string{"lost-cp-1"}
		request("r1", false)

		Expect(reconcile()).To(BeFalse())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRefused))
		Expect(status().Message).To(ContainSubstring("lost-cp-1"))
		expectNothingTouched()

		request("r2", true)
		observe()
		Expect(status().ID).To(Equal("r2"))
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRemovingMachines))
		expectNothingTouched()
	})

	It("refuses when the infrastructure still reports a machine, unless the loss is confirmed", func() {
		// An unreachable but healthy cluster looks like this: nothing answers from here, the provider sees its machines.
		infraMachine("lost-cp-0", ptr.To(true))
		infraMachine("lost-cp-1", ptr.To(false))
		request("r1", false)

		observe()

		st := status()
		Expect(st.Phase).To(Equal(controlplanev1.EtcdRestorePhaseRefused))
		Expect(st.FailedProbes).To(BeEquivalentTo(etcdRestoreMinFailedProbes), "the infrastructure is judged at the end of the observation")
		Expect(st.Message).To(ContainSubstring("lost-cp-0"))
		Expect(st.Message).ToNot(ContainSubstring("lost-cp-1 ("))
		Expect(st.Message).ToNot(ContainSubstring("lost-cp-2 ("))
		expectNothingTouched()

		request("r2", true)
		observe()
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRemovingMachines))
		Expect(status().Message).To(ContainSubstring("confirmed"))
		expectNothingTouched()
	})

	DescribeTable("refuses a control plane that cannot be restored this way",
		func(change func(), want string) {
			request("r1", true)
			change()

			Expect(reconcile()).To(BeFalse())
			Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRefused))
			Expect(status().Message).To(ContainSubstring(want))
			Expect(probes).To(BeZero())
			expectNothingTouched()
		},
		Entry("never initialized", func() { rcp.Status.Initialization.ControlPlaneInitialized = nil }, "never initialized"),
		Entry("no S3 target", func() { rcp.Spec.ServerConfig.Etcd.BackupConfig.S3 = nil }, "no S3 target"),
		Entry("Ignition", func() { rcp.Spec.AgentConfig.Format = bootstrapv1.Ignition }, "Ignition"),
		Entry("no token", func() {
			Expect(cl.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: bsutil.TokenName(cluster.Name), Namespace: ns.Name}})).To(Succeed())
		}, "-token"),
		Entry("no certificate authority", func() {
			Expect(cl.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: secret.Name(cluster.Name, secret.ClusterCA), Namespace: ns.Name}})).To(Succeed())
		}, "-ca"),
		Entry("a snapshot name with shell characters", func() {
			value, _ := json.Marshal(controlplanev1.EtcdRestoreRequest{ID: "r0", SnapshotName: "x; rm -rf /"})
			rcp.Annotations = map[string]string{controlplanev1.EtcdRestoreAnnotation: string(value)}
		}, "not a snapshot name"),
	)

	It("drops the status of a request that is withdrawn while it is checked", func() {
		request("r1", false)
		Expect(reconcile()).To(BeTrue())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseChecking))

		delete(rcp.Annotations, controlplanev1.EtcdRestoreAnnotation)
		Expect(reconcile()).To(BeFalse())
		Expect(status()).To(BeNil())
		expectNothingTouched()
	})

	It("goes on from the state the API server holds, not from the object of a cache that has not seen it yet", func() {
		request("r1", false)
		Expect(reconcile()).To(BeTrue())
		now = now.Add(time.Minute)
		Expect(reconcile()).To(BeTrue())
		Expect(status().FailedProbes).To(BeEquivalentTo(2))

		// What the API server holds: the request and the state after two probes.
		stored := &controlplanev1.RKE2ControlPlane{}
		Expect(cl.Get(ctx, client.ObjectKeyFromObject(rcp), stored)).To(Succeed())
		stored.Annotations = map[string]string{
			controlplanev1.EtcdRestoreAnnotation:       rcp.Annotations[controlplanev1.EtcdRestoreAnnotation],
			controlplanev1.EtcdRestoreStatusAnnotation: rcp.Annotations[controlplanev1.EtcdRestoreStatusAnnotation],
		}
		Expect(cl.Update(ctx, stored)).To(Succeed())

		// What a reconcile gets that follows the write at once: the object from before it.
		delete(rcp.Annotations, controlplanev1.EtcdRestoreStatusAnnotation)
		r.etcdRestoreReader = cl

		now = now.Add(time.Minute)
		Expect(reconcile()).To(BeTrue())
		Expect(status().FailedProbes).To(BeEquivalentTo(3), "the count must not start again")
		Expect(status().FirstFailedProbe.Time).To(BeTemporally("==", now.Add(-2*time.Minute)))

		By("a request that was withdrawn at the API server is withdrawn, whatever the cache says")
		stored.Annotations = nil
		Expect(cl.Update(ctx, stored)).To(Succeed())

		before := probes
		Expect(reconcile()).To(BeFalse())
		Expect(probes).To(Equal(before))
		Expect(rcp.Annotations).ToNot(HaveKey(controlplanev1.EtcdRestoreAnnotation))
		expectNothingTouched()
	})

	It("deletes no machine when the API server answers at the last look", func() {
		request("r1", false)
		observe()
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRemovingMachines))

		probe.APIServerAnswers = true
		Expect(reconcile()).To(BeFalse())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRefused))
		expectNothingTouched()
	})

	restoreMachine := func(id string) *clusterv1.Machine {
		return etcdRestoreMachine(ownedMachines(), id)
	}

	// removeMachines runs a request through the guard and the deletion of the machines from before.
	removeMachines := func(id string) {
		request(id, false)
		observe()
		Expect(status().ID).To(Equal(id))
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRemovingMachines))

		Expect(reconcile()).To(BeTrue())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRemovingMachines))

		for _, machine := range ownedMachines() {
			Expect(machine.DeletionTimestamp.IsZero()).To(BeFalse(), "machine %s", machine.Name)
			// Nothing may wait for an etcd member removal or a drain in a cluster that is gone.
			Expect(machine.Annotations).ToNot(HaveKey(controlplanev1.PreTerminateHookCleanupAnnotation))
			Expect(machine.Annotations).ToNot(HaveKey(controlplanev1.PreDrainLoadbalancerExclusionAnnotation))
			Expect(machine.Annotations).To(HaveKeyWithValue(clusterv1.ExcludeNodeDrainingAnnotation, "true"))
			Expect(machine.Annotations).To(HaveKeyWithValue(clusterv1.ExcludeWaitForNodeVolumeDetachAnnotation, "true"))
		}

		By("creating nothing while a machine from before still exists")
		now = now.Add(time.Minute)
		Expect(reconcile()).To(BeTrue())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRemovingMachines))
		Expect(restoreMachine(id)).To(BeNil())

		configs := &bootstrapv1.RKE2ConfigList{}
		Expect(cl.List(ctx, configs, client.InNamespace(ns.Name))).To(Succeed())

		for _, config := range configs.Items {
			Expect(config.Annotations[bootstrapv1.EtcdRestoreAnnotation]).ToNot(ContainSubstring(`"id":"` + id + `"`))
		}

		for _, machine := range ownedMachines() {
			machine.Finalizers = nil
			Expect(cl.Update(ctx, machine)).To(Succeed())
		}

		Expect(reconcile()).To(BeTrue())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRestoring))
		Expect(ownedMachines()).To(BeEmpty())
	}

	startRestore := func(id string) *clusterv1.Machine {
		removeMachines(id)
		Expect(reconcile()).To(BeTrue())

		machine := restoreMachine(id)
		Expect(machine).ToNot(BeNil())
		Expect(status().Machine).To(Equal(machine.Name))
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRestoring))

		// The Machine controller of Cluster API is not running here; keep the machine like it would.
		machine.Finalizers = []string{finalizer}
		Expect(cl.Update(ctx, machine)).To(Succeed())

		return machine
	}

	It("goes on deleting when the request annotation is removed after the first deletion", func() {
		request("r1", false)
		observe()
		Expect(reconcile()).To(BeTrue())

		delete(rcp.Annotations, controlplanev1.EtcdRestoreAnnotation)
		// From here on the API server is not asked any more: with machines deleted nothing of the old cluster can answer.
		probe.APIServerAnswers = true

		Expect(reconcile()).To(BeTrue())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRemovingMachines))
	})

	It("deletes the machines from before first, then creates exactly one machine that restores the snapshot", func() {
		machine := startRestore("r1")

		Expect(machine.Annotations[controlplanev1.EtcdRestoreMachineAnnotation]).To(Equal("r1"))
		Expect(machine.Annotations).To(HaveKey(controlplanev1.PreTerminateHookCleanupAnnotation), "the new machine is an ordinary control plane machine")
		Expect(machine.Spec.InfrastructureRef.Kind).To(Equal(builder.GenericInfrastructureMachineKind))

		config := &bootstrapv1.RKE2Config{}
		Expect(cl.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: machine.Spec.Bootstrap.ConfigRef.Name}, config)).To(Succeed())

		restore := &bootstrapv1.EtcdRestoreBootstrap{}
		Expect(json.Unmarshal([]byte(config.Annotations[bootstrapv1.EtcdRestoreAnnotation]), restore)).To(Succeed())
		Expect(restore.ID).To(Equal("r1"))
		Expect(restore.SnapshotName).To(Equal(snapshot))
		// The node may start the restore until the controller has given up on it, and a little longer.
		Expect(restore.NotAfter).ToNot(BeNil())
		Expect(restore.NotAfter.Time).To(BeTemporally(">", now.Add(etcdRestoreDefaultTimeout)))
		Expect(restore.NotAfter.Time).To(BeTemporally("<=", now.Add(etcdRestoreDefaultTimeout+etcdRestoreNodeMargin)))

		By("not creating a second machine in later passes")
		for range 3 {
			now = now.Add(time.Minute)
			Expect(reconcile()).To(BeTrue())
		}

		Expect(ownedMachines()).To(HaveLen(1))
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRestoring))

		By("going on when the request annotation is removed")
		delete(rcp.Annotations, controlplanev1.EtcdRestoreAnnotation)
		Expect(reconcile()).To(BeTrue())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRestoring))

		By("keeping the mark of the restore machine when its metadata is synced")
		updated, err := r.UpdateMachine(ctx, machine, rcp, cluster)
		Expect(err).ToNot(HaveOccurred())
		Expect(updated.Annotations[controlplanev1.EtcdRestoreMachineAnnotation]).To(Equal("r1"))
	})

	It("fails after the time limit, removes the restore machine, never repeats the request, and takes a new one", func() {
		machine := startRestore("r1")

		By("an API server that answers without the mark of this request is not the restored cluster")
		mgmt.unreachable = false
		mgmt.marker = "some-older-restore"
		now = now.Add(10 * time.Minute)
		Expect(reconcile()).To(BeTrue())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRestoring))
		Expect(status().Message).To(ContainSubstring("does not carry the mark"))

		mgmt.unreachable = true
		now = now.Add(etcdRestoreDefaultTimeout)
		Expect(reconcile()).To(BeTrue())

		st := status()
		Expect(st.Phase).To(Equal(controlplanev1.EtcdRestorePhaseFailed))
		Expect(st.Message).To(ContainSubstring("Request the restore again"))

		current := &clusterv1.Machine{}
		Expect(cl.Get(ctx, client.ObjectKeyFromObject(machine), current)).To(Succeed())
		Expect(current.DeletionTimestamp.IsZero()).To(BeFalse(), "the restore machine is deleted")
		Expect(current.Annotations).ToNot(HaveKey(controlplanev1.PreTerminateHookCleanupAnnotation))
		Expect(current.Annotations).To(HaveKeyWithValue(clusterv1.ExcludeNodeDrainingAnnotation, "true"))

		before := probes
		Expect(reconcile()).To(BeFalse(), "a request that ended hands over to ordinary reconciliation")
		Expect(probes).To(Equal(before))
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseFailed))

		By("a new request restores again: the failed restore machine is removed like a machine from before")
		probe = EtcdRestoreProbeResult{}
		r.etcdRestoreProber = func(context.Context, clusterv1.APIEndpoint, map[string][]string) EtcdRestoreProbeResult {
			probes++

			return probe
		}

		second := startRestore("r2")
		Expect(second.Name).ToNot(Equal(machine.Name))
		Expect(second.Annotations[controlplanev1.EtcdRestoreMachineAnnotation]).To(Equal("r2"))
		Expect(ownedMachines()).To(HaveLen(1))
	})

	It("completes only when the restored cluster carries the mark of the request and its node is Ready", func() {
		machine := startRestore("r1")

		mgmt.unreachable = false
		mgmt.marker = "r1"
		now = now.Add(5 * time.Minute)

		Expect(reconcile()).To(BeTrue())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRestoring))
		Expect(status().Message).To(ContainSubstring("has no node yet"))

		machine.Status.NodeRef = clusterv1.MachineNodeReference{Name: "restored-node"}
		Expect(cl.Status().Update(ctx, machine)).To(Succeed())
		Expect(reconcile()).To(BeTrue())
		Expect(status().Phase).To(Equal(controlplanev1.EtcdRestorePhaseRestoring))
		Expect(status().Message).To(ContainSubstring("not Ready yet"))
		Expect(mgmt.deletedNodes).To(BeEmpty(), "no node is deleted before the restore is verified")

		machine.Status.Conditions = []metav1.Condition{{
			Type: clusterv1.MachineNodeReadyCondition, Status: metav1.ConditionTrue, Reason: "Ready", LastTransitionTime: metav1.Now(),
		}}
		Expect(cl.Status().Update(ctx, machine)).To(Succeed())

		Expect(reconcile()).To(BeTrue())

		st := status()
		Expect(st.Phase).To(Equal(controlplanev1.EtcdRestorePhaseCompleted))
		Expect(st.CompletedAt).ToNot(BeNil())
		Expect(st.Machine).To(Equal(machine.Name))

		By("deleting the Node objects of the machines from before, which came back with the snapshot, and no other")
		Expect(st.RemovedNodes).To(ConsistOf("lost-node-0", "lost-node-1", "lost-node-2"))
		Expect(mgmt.deletedNodes).To(ConsistOf("lost-node-0", "lost-node-1"))
		Expect(mgmt.nodes).To(Equal(map[string]bool{"restored-node": true, "worker": true}))
		Expect(st.Message).To(ContainSubstring("lost-node-0, lost-node-1"))

		current := &clusterv1.Machine{}
		Expect(cl.Get(ctx, client.ObjectKeyFromObject(machine), current)).To(Succeed())
		Expect(current.DeletionTimestamp.IsZero()).To(BeTrue(), "the restore machine stays")

		By("handing over to ordinary reconciliation and never running the same request again")
		mgmt.unreachable = true
		before := probes

		Expect(reconcile()).To(BeFalse())
		Expect(probes).To(Equal(before))
		Expect(ownedMachines()).To(HaveLen(1))
	})
})

var _ = Describe("Evidence that a control plane machine is gone", func() {
	infra := func(fields ...any) *unstructured.Unstructured {
		obj := &unstructured.Unstructured{Object: map[string]any{}}

		if len(fields) > 0 {
			value := fields[0]
			path, _ := fields[1].([]string)
			Expect(unstructured.SetNestedField(obj.Object, value, path...)).To(Succeed())
		}

		return obj
	}

	DescribeTable("machineGoneEvidence",
		func(machine *clusterv1.Machine, infra *unstructured.Unstructured, gone bool) {
			got, why := machineGoneEvidence(machine, infra)
			Expect(got).To(Equal(gone), why)
			Expect(why).ToNot(BeEmpty())
		},
		Entry("provisioned and nothing else known: present", &clusterv1.Machine{}, infra(), false),
		Entry("ready: present", &clusterv1.Machine{}, infra(true, []string{"status", "ready"}), false),
		Entry("no infrastructure object: gone", &clusterv1.Machine{}, nil, true),
		Entry("ready=false: gone", &clusterv1.Machine{}, infra(false, []string{"status", "ready"}), true),
		Entry("provisioned=false: gone", &clusterv1.Machine{}, infra(false, []string{"status", "initialization", "provisioned"}), true),
		Entry("phase Failed: gone", &clusterv1.Machine{Status: clusterv1.MachineStatus{Phase: string(clusterv1.MachinePhaseFailed)}}, infra(), true),
		Entry("deleting: gone", &clusterv1.Machine{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: ptr.To(metav1.Now())}}, infra(), true),
		Entry("InfrastructureReady false: gone", &clusterv1.Machine{Status: clusterv1.MachineStatus{Conditions: []metav1.Condition{
			{Type: clusterv1.MachineInfrastructureReadyCondition, Status: metav1.ConditionFalse, Reason: "NotFound"},
		}}}, infra(true, []string{"status", "ready"}), true),
	)
})
