/*
Copyright 2026.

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

package controller

// These tests run against envtest: a real API server + etcd, but NO built-in
// controllers. So Deployments never get pods, and deleting an owner doesn't
// delete its children (no garbage collector). We call Reconcile ourselves and
// fake the Deployment's status where we need "pods are ready".

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	servingv1alpha1 "github.com/AnshulDekate/tokenfactory/operator/api/v1alpha1"
)

const ns = "default"

var nameCounter int

// Each test gets its own name, since without a garbage collector the children
// of a previous test's ModelEndpoint stay around.
func uniqueName() string {
	nameCounter++
	return fmt.Sprintf("model-%d", nameCounter)
}

func newModelEndpoint(name string) *servingv1alpha1.ModelEndpoint {
	return &servingv1alpha1.ModelEndpoint{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: servingv1alpha1.ModelEndpointSpec{
			Model:   "org/test-model",
			Image:   "mocklm:dev",
			Pricing: servingv1alpha1.Pricing{InputMicrosPer1K: 100, OutputMicrosPer1K: 400},
			// port, replicas, healthPath left empty: the API server fills the defaults
		},
	}
}

func reconcileOnce(name string) {
	r := &ModelEndpointReconciler{Client: k8sClient, Scheme: k8sClient.Scheme()}
	_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: ns}})
	Expect(err).NotTo(HaveOccurred())
}

// get reads an object fresh from the API server (k8sClient has no cache).
func get[T client.Object](name string, obj T) T {
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, obj)).To(Succeed())
	return obj
}

var _ = Describe("ModelEndpoint controller", func() {
	var name string

	BeforeEach(func() {
		name = uniqueName()
		Expect(k8sClient.Create(ctx, newModelEndpoint(name))).To(Succeed())
		reconcileOnce(name)
	})

	It("creates a Deployment from the spec", func() {
		dep := get(name, &appsv1.Deployment{})

		Expect(*dep.Spec.Replicas).To(Equal(int32(1)), "default replicas")
		Expect(dep.Spec.Selector.MatchLabels).To(Equal(map[string]string{labelEndpoint: name}))
		Expect(dep.Spec.Template.Labels).To(HaveKeyWithValue(labelEndpoint, name))

		c := dep.Spec.Template.Spec.Containers[0]
		Expect(c.Image).To(Equal("mocklm:dev"))
		Expect(c.Ports[0].ContainerPort).To(Equal(int32(8000)), "default port")
		Expect(c.ReadinessProbe.HTTPGet.Path).To(Equal("/health"), "default healthPath")
		Expect(c.Env).To(ContainElement(corev1.EnvVar{Name: "MODEL_ID", Value: "org/test-model"}))

		Expect(dep.OwnerReferences).To(HaveLen(1))
		Expect(dep.OwnerReferences[0].Name).To(Equal(name))
		Expect(*dep.OwnerReferences[0].Controller).To(BeTrue())
	})

	It("creates a ClusterIP Service pointing at the pods", func() {
		svc := get(name, &corev1.Service{})

		Expect(svc.Spec.Type).To(Equal(corev1.ServiceTypeClusterIP))
		Expect(svc.Spec.Selector).To(Equal(map[string]string{labelEndpoint: name}))
		Expect(svc.Spec.Ports[0].Port).To(Equal(int32(8000)))
		Expect(svc.Spec.Ports[0].TargetPort).To(Equal(intstr.FromString("http")))
		Expect(svc.OwnerReferences[0].Name).To(Equal(name))
	})

	It("sets the endpoint and a Pending status while no pods are ready", func() {
		me := get(name, &servingv1alpha1.ModelEndpoint{})

		Expect(me.Status.Endpoint).To(Equal(fmt.Sprintf("http://%s.default.svc.cluster.local:8000", name)))
		Expect(me.Status.Phase).To(Equal(servingv1alpha1.PhasePending))
		Expect(me.Status.ObservedGeneration).To(Equal(me.Generation))
		Expect(meta.IsStatusConditionFalse(me.Status.Conditions, servingv1alpha1.ConditionAvailable)).To(BeTrue())
	})

	It("updates the Deployment when spec.replicas changes", func() {
		me := get(name, &servingv1alpha1.ModelEndpoint{})
		me.Spec.Replicas = new(int32(3))
		Expect(k8sClient.Update(ctx, me)).To(Succeed())

		reconcileOnce(name)

		Expect(*get(name, &appsv1.Deployment{}).Spec.Replicas).To(Equal(int32(3)))
	})

	It("reverts hand edits to the Deployment (drift)", func() {
		dep := get(name, &appsv1.Deployment{})
		dep.Spec.Replicas = new(int32(5))
		dep.Spec.Template.Spec.Containers[0].Image = "hacked:latest"
		Expect(k8sClient.Update(ctx, dep)).To(Succeed())

		reconcileOnce(name)

		dep = get(name, &appsv1.Deployment{})
		Expect(*dep.Spec.Replicas).To(Equal(int32(1)))
		Expect(dep.Spec.Template.Spec.Containers[0].Image).To(Equal("mocklm:dev"))
	})

	It("keeps the Service's clusterIP across reconciles", func() {
		ip := get(name, &corev1.Service{}).Spec.ClusterIP
		Expect(ip).NotTo(BeEmpty())

		reconcileOnce(name)

		Expect(get(name, &corev1.Service{}).Spec.ClusterIP).To(Equal(ip))
	})

	It("reports Ready once the Deployment says all pods are ready", func() {
		// No real controllers here, so pretend the pod came up.
		dep := get(name, &appsv1.Deployment{})
		dep.Status = appsv1.DeploymentStatus{
			ObservedGeneration: dep.Generation,
			Replicas:           1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1,
		}
		Expect(k8sClient.Status().Update(ctx, dep)).To(Succeed())

		reconcileOnce(name)

		me := get(name, &servingv1alpha1.ModelEndpoint{})
		Expect(me.Status.Phase).To(Equal(servingv1alpha1.PhaseReady))
		Expect(me.Status.ReadyReplicas).To(Equal(int32(1)))
		Expect(meta.IsStatusConditionTrue(me.Status.Conditions, servingv1alpha1.ConditionAvailable)).To(BeTrue())
		Expect(meta.IsStatusConditionFalse(me.Status.Conditions, servingv1alpha1.ConditionDegraded)).To(BeTrue())
	})

	It("does nothing and returns no error for a deleted ModelEndpoint", func() {
		Expect(k8sClient.Delete(ctx, get(name, &servingv1alpha1.ModelEndpoint{}))).To(Succeed())
		reconcileOnce(name) // must not error
	})
})

var _ = Describe("ModelEndpoint validation (CRD schema)", func() {
	It("rejects replicas above 10 and negative prices", func() {
		me := newModelEndpoint(uniqueName())
		me.Spec.Replicas = new(int32(50))
		me.Spec.Pricing.InputMicrosPer1K = -1

		err := k8sClient.Create(ctx, me)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("spec.replicas"))
		Expect(err.Error()).To(ContainSubstring("spec.pricing.inputMicrosPer1K"))
	})
})
