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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	clusterv1 "sigs.k8s.io/cluster-api/api/core/v1beta2"
	"sigs.k8s.io/cluster-api/util/conditions"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	bootstrapv1 "github.com/rancher/cluster-api-provider-rke2/bootstrap/api/v1beta2"
	controlplanev1 "github.com/rancher/cluster-api-provider-rke2/controlplane/api/v1beta2"
	"github.com/rancher/cluster-api-provider-rke2/pkg/secret"
)

// noInitLock fails the test if the init lock is touched: a restore never takes it.
type noInitLock struct{}

func (noInitLock) Unlock(_ context.Context, _ *clusterv1.Cluster) bool { return true }

func (noInitLock) Lock(_ context.Context, _ *clusterv1.Cluster, _ *clusterv1.Machine) bool {
	defer GinkgoRecover()
	Fail("the init lock must not be taken")

	return false
}

var _ = Describe("Bootstrap of a control plane machine that restores etcd", func() {
	const (
		namespace = "default"
		token     = "the-token-of-the-lost-cluster"
		restore   = `{"id":"r1","snapshotName":"etcd-snapshot-cp-1-1796000000","notAfter":"2026-12-02T12:40:00Z"}`
	)

	var (
		ctx        context.Context
		cl         client.Client
		r          *RKE2ConfigReconciler
		cluster    *clusterv1.Cluster
		rcp        *controlplanev1.RKE2ControlPlane
		machine    *clusterv1.Machine
		config     *bootstrapv1.RKE2Config
		caPurposes = []secret.Purpose{secret.ClusterCA, secret.ClientClusterCA, secret.EtcdCA, secret.EtcdServerCA}
	)

	secretNames := func() []string {
		list := &corev1.SecretList{}
		Expect(cl.List(ctx, list, client.InNamespace(namespace))).To(Succeed())

		names := []string{}
		for _, s := range list.Items {
			names = append(names, s.Name)
		}

		return names
	}

	reconcile := func() ctrl.Result {
		res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(config)})
		Expect(err).ToNot(HaveOccurred())
		Expect(cl.Get(ctx, client.ObjectKeyFromObject(config), config)).To(Succeed())

		return res
	}

	userData := func() string {
		data := &corev1.Secret{}
		Expect(cl.Get(ctx, types.NamespacedName{Namespace: namespace, Name: config.Name}, data)).To(Succeed())

		return string(data.Data["value"])
	}

	BeforeEach(func() {
		ctx = context.Background()

		scheme := runtime.NewScheme()
		Expect(corev1.AddToScheme(scheme)).To(Succeed())
		Expect(clusterv1.AddToScheme(scheme)).To(Succeed())
		Expect(bootstrapv1.AddToScheme(scheme)).To(Succeed())
		Expect(controlplanev1.AddToScheme(scheme)).To(Succeed())

		// The Cluster was initialized long ago: without the restore annotation a control plane machine joins.
		cluster = &clusterv1.Cluster{
			ObjectMeta: metav1.ObjectMeta{Name: "lost", Namespace: namespace},
			Spec:       clusterv1.ClusterSpec{ControlPlaneEndpoint: clusterv1.APIEndpoint{Host: "192.0.2.10", Port: 6443}},
			Status: clusterv1.ClusterStatus{
				Initialization: clusterv1.ClusterInitializationStatus{InfrastructureProvisioned: ptr.To(true), ControlPlaneInitialized: ptr.To(true)},
				Conditions: []metav1.Condition{{
					Type: clusterv1.ClusterControlPlaneInitializedCondition, Status: metav1.ConditionTrue, Reason: "Initialized", LastTransitionTime: metav1.Now(),
				}},
			},
		}

		rcp = &controlplanev1.RKE2ControlPlane{
			ObjectMeta: metav1.ObjectMeta{Name: "lost-cp", Namespace: namespace},
			Spec: controlplanev1.RKE2ControlPlaneSpec{
				RegistrationMethod: controlplanev1.RegistrationMethodControlPlaneEndpoint,
				ServerConfig: controlplanev1.RKE2ServerConfig{
					Etcd: controlplanev1.EtcdConfig{BackupConfig: controlplanev1.EtcdBackupConfig{
						S3: &controlplanev1.EtcdS3{Endpoint: "s3.example.test:9000", Bucket: "snapshots", Folder: "lost"},
					}},
				},
			},
			Status: controlplanev1.RKE2ControlPlaneStatus{AvailableServerIPs: []string{"192.0.2.10"}},
		}

		machine = &clusterv1.Machine{
			ObjectMeta: metav1.ObjectMeta{
				Name: "lost-cp-new", Namespace: namespace,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: controlplanev1.GroupVersion.String(), Kind: "RKE2ControlPlane", Name: rcp.Name, UID: "cp",
				}},
			},
			Spec: clusterv1.MachineSpec{ClusterName: cluster.Name, Version: "v1.37.1+rke2r1"},
		}

		config = &bootstrapv1.RKE2Config{
			ObjectMeta: metav1.ObjectMeta{
				Name: "lost-cp-new", Namespace: namespace,
				Annotations: map[string]string{bootstrapv1.EtcdRestoreAnnotation: restore},
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: clusterv1.GroupVersion.String(), Kind: "Machine", Name: machine.Name, UID: "m",
				}},
			},
			Spec: bootstrapv1.RKE2ConfigSpec{AgentConfig: bootstrapv1.RKE2AgentConfig{AirGapped: true}},
		}

		objects := []client.Object{cluster, rcp, machine, config, &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: cluster.Name + "-token", Namespace: namespace},
			Data:       map[string][]byte{"value": []byte(token)},
		}}

		for _, purpose := range caPurposes {
			objects = append(objects, &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: secret.Name(cluster.Name, purpose), Namespace: namespace},
				Data: map[string][]byte{
					secret.TLSCrtDataName: []byte("CERTIFICATE-OF-" + string(purpose)),
					secret.TLSKeyDataName: []byte("KEY-OF-" + string(purpose)),
				},
			})
		}

		cl = fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).
			WithStatusSubresource(&bootstrapv1.RKE2Config{}).Build()
		r = &RKE2ConfigReconciler{Client: cl, Scheme: scheme, RKE2InitLock: noInitLock{}}
	})

	It("writes an init configuration with the token and the authorities of the lost cluster, and the restore", func() {
		before := secretNames()

		reconcile()

		Expect(ptr.Deref(config.Status.Initialization.DataSecretCreated, false)).To(BeTrue())
		Expect(secretNames()).To(ConsistOf(append(before, config.Name)), "nothing but the bootstrap data is created")

		data := userData()
		Expect(data).To(ContainSubstring("token: " + token))
		Expect(data).ToNot(ContainSubstring("server: https://"), "a restore is refused by RKE2 when a server URL is set")
		Expect(data).To(ContainSubstring("etcd-s3: true"))
		Expect(data).To(ContainSubstring("etcd-s3-bucket: snapshots"))
		Expect(data).To(ContainSubstring("  - \"/opt/rke2-etcd-restore.sh r1 etcd-snapshot-cp-1-1796000000 /var/lib/rancher/rke2 1796215200\"\n  - 'mkdir -p /run/cluster-api'"))
		Expect(data).ToNot(ContainSubstring("  - 'systemctl start rke2-server.service'"), "only the restore script starts rke2-server")
		Expect(data).To(ContainSubstring("path: /opt/rke2-etcd-restore.sh"))

		for _, purpose := range caPurposes {
			Expect(data).To(ContainSubstring("CERTIFICATE-OF-"+string(purpose)), "the authority %s of the lost cluster is written to the node", purpose)
		}

		stored := &corev1.Secret{}
		Expect(cl.Get(ctx, types.NamespacedName{Namespace: namespace, Name: cluster.Name + "-token"}, stored)).To(Succeed())
		Expect(string(stored.Data["value"])).To(Equal(token))
	})

	It("joins as before without the annotation", func() {
		delete(config.Annotations, bootstrapv1.EtcdRestoreAnnotation)
		Expect(cl.Update(ctx, config)).To(Succeed())

		reconcile()

		data := userData()
		Expect(data).To(ContainSubstring("server: https://192.0.2.10:9345"))
		Expect(data).ToNot(ContainSubstring("etcd-restore"))
	})

	expectRefused := func(reason string) {
		before := secretNames()

		res := reconcile()
		Expect(res.RequeueAfter).ToNot(BeZero())

		Expect(ptr.Deref(config.Status.Initialization.DataSecretCreated, false)).To(BeFalse())
		Expect(secretNames()).To(ConsistOf(before), "no token, no certificate and no bootstrap data may be generated")

		condition := conditions.Get(config, bootstrapv1.RKE2ConfigDataSecretAvailableCondition)
		Expect(condition).ToNot(BeNil())
		Expect(condition.Status).To(Equal(metav1.ConditionFalse))
		Expect(condition.Message).To(ContainSubstring(reason))
	}

	It("never generates a token", func() {
		Expect(cl.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: cluster.Name + "-token", Namespace: namespace}})).To(Succeed())
		expectRefused("token Secret")

		err := cl.Get(ctx, types.NamespacedName{Namespace: namespace, Name: cluster.Name + "-token"}, &corev1.Secret{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue())
	})

	It("never generates a certificate authority", func() {
		name := secret.Name(cluster.Name, secret.EtcdCA)
		Expect(cl.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace}})).To(Succeed())
		expectRefused(name)
	})

	It("refuses a control plane without an S3 target", func() {
		rcp.Spec.ServerConfig.Etcd.BackupConfig.S3 = nil
		Expect(cl.Update(ctx, rcp)).To(Succeed())
		expectRefused("no S3 target")
	})

	It("refuses Ignition", func() {
		config.Spec.AgentConfig.Format = bootstrapv1.Ignition
		Expect(cl.Update(ctx, config)).To(Succeed())
		expectRefused("Ignition")
	})

	It("refuses an annotation without a snapshot name", func() {
		config.Annotations[bootstrapv1.EtcdRestoreAnnotation] = `{"id":"r1"}`
		Expect(cl.Update(ctx, config)).To(Succeed())
		expectRefused("does not carry")
	})

	It("refuses a snapshot name that is not a plain name", func() {
		config.Annotations[bootstrapv1.EtcdRestoreAnnotation] = `{"id":"r1","snapshotName":"x; reboot"}`
		Expect(cl.Update(ctx, config)).To(Succeed())

		_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(config)})
		Expect(err).To(MatchError(ContainSubstring("not a plain name")))
		Expect(secretNames()).ToNot(ContainElement(config.Name))
	})

	It("refuses a worker machine that carries the annotation", func() {
		machine.OwnerReferences = nil
		Expect(cl.Update(ctx, machine)).To(Succeed())
		expectRefused("does not belong to a control plane Machine")
	})
})
