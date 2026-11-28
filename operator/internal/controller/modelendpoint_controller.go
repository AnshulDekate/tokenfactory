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

import (
	"context"
	"fmt"
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	servingv1alpha1 "github.com/AnshulDekate/tokenfactory/operator/api/v1alpha1"
)

const (
	containerName = "model"
	portName      = "http"

	labelName      = "app.kubernetes.io/name"
	labelManagedBy = "app.kubernetes.io/managed-by"
	labelEndpoint  = "serving.tokenfactory.dev/endpoint"
	managedByValue = "tokenfactory-operator"
)

// ModelEndpointReconciler reconciles a ModelEndpoint object
type ModelEndpointReconciler struct {
	client.Client
	Scheme *runtime.Scheme
}

// Least privilege: our own CRD (+status), and the two children we create.
// +kubebuilder:rbac:groups=serving.tokenfactory.dev,resources=modelendpoints,verbs=get;list;watch
// +kubebuilder:rbac:groups=serving.tokenfactory.dev,resources=modelendpoints/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=core,resources=services,verbs=get;list;watch;create;update;patch

// Reconcile makes the cluster match one ModelEndpoint: desired (spec) vs actual
// (Deployment + Service), then writes what it observed into status.
// It is told only WHICH object, never what changed, so every run checks everything.
func (r *ModelEndpointReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	// 1. Read the ModelEndpoint (from the cache).
	me := &servingv1alpha1.ModelEndpoint{}
	if err := r.Get(ctx, req.NamespacedName, me); err != nil {
		// Deleted: owner references make Kubernetes delete the children for us.
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// 2. Deployment: create it, or put our fields back if they differ (drift fix).
	dep := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: me.Name, Namespace: me.Namespace}}
	op, err := controllerutil.CreateOrUpdate(ctx, r.Client, dep, func() error {
		return r.mutateDeployment(me, dep)
	})
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("reconciling Deployment: %w", err)
	}
	if op != controllerutil.OperationResultNone {
		log.Info("Reconciled Deployment", "name", dep.Name, "operation", op)
	}

	// 3. Service: same pattern.
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: me.Name, Namespace: me.Namespace}}
	op, err = controllerutil.CreateOrUpdate(ctx, r.Client, svc, func() error {
		return r.mutateService(me, svc)
	})
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("reconciling Service: %w", err)
	}
	if op != controllerutil.OperationResultNone {
		log.Info("Reconciled Service", "name", svc.Name, "operation", op)
	}

	// 4. Compute status from what we observed, 5. write it only if it changed.
	before := me.DeepCopy()
	computeStatus(me, dep)
	if equality.Semantic.DeepEqual(before.Status, me.Status) {
		return ctrl.Result{}, nil
	}
	// Patch through the /status subresource. Only the operator writes status,
	// so a merge patch (no resourceVersion check) is safe and avoids the
	// conflict errors an Update gets when the object changed since we read it.
	if err := r.Status().Patch(ctx, me, client.MergeFrom(before)); err != nil {
		return ctrl.Result{}, fmt.Errorf("updating status: %w", err)
	}
	log.Info("Updated ModelEndpoint status", "phase", me.Status.Phase,
		"ready", me.Status.ReadyReplicas, "desired", desiredReplicas(me))
	return ctrl.Result{}, nil
}

// mutateDeployment sets ONLY the fields we own on the Deployment. It edits the
// existing object in place so fields Kubernetes filled in (defaults) are kept.
func (r *ModelEndpointReconciler) mutateDeployment(me *servingv1alpha1.ModelEndpoint, dep *appsv1.Deployment) error {
	labels := labelsFor(me)
	dep.Labels = mergeLabels(dep.Labels, labels)

	replicas := desiredReplicas(me)
	dep.Spec.Replicas = &replicas

	// The selector can never change after creation, so set it only once and
	// keep it to the single stable label.
	if dep.Spec.Selector == nil {
		dep.Spec.Selector = &metav1.LabelSelector{MatchLabels: selectorFor(me)}
	}
	dep.Spec.Template.Labels = mergeLabels(dep.Spec.Template.Labels, labels)

	// Find our container (or add it), then set its fields one by one.
	pod := &dep.Spec.Template.Spec
	idx := -1
	for i := range pod.Containers {
		if pod.Containers[i].Name == containerName {
			idx = i
		}
	}
	if idx == -1 {
		pod.Containers = append(pod.Containers, corev1.Container{Name: containerName})
		idx = len(pod.Containers) - 1
	}
	c := &pod.Containers[idx]

	c.Image = me.Spec.Image
	c.ImagePullPolicy = corev1.PullIfNotPresent // images built locally are used directly
	c.Ports = []corev1.ContainerPort{{Name: portName, ContainerPort: me.Spec.Port, Protocol: corev1.ProtocolTCP}}
	// The probe lists Kubernetes' default timings explicitly; otherwise every
	// reconcile would see "0 != 10" and issue a pointless update.
	c.ReadinessProbe = &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{
			Path:   me.Spec.HealthPath,
			Port:   intstr.FromString(portName),
			Scheme: corev1.URISchemeHTTP,
		}},
		TimeoutSeconds:   1,
		PeriodSeconds:    10,
		SuccessThreshold: 1,
		FailureThreshold: 3,
	}
	// Our env first (the server needs to know its model ID and port), then the user's.
	c.Env = append([]corev1.EnvVar{
		{Name: "MODEL_ID", Value: me.Spec.Model},
		{Name: "PORT", Value: strconv.Itoa(int(me.Spec.Port))},
	}, me.Spec.Env...)
	c.Resources = me.Spec.Resources

	// Owner reference: deleting the ModelEndpoint deletes this Deployment, and
	// changes to it are routed back to the ModelEndpoint (see SetupWithManager).
	return controllerutil.SetControllerReference(me, dep, r.Scheme)
}

// mutateService sets only our fields. Never touch spec.clusterIP: Kubernetes
// assigns it and it can't be changed.
func (r *ModelEndpointReconciler) mutateService(me *servingv1alpha1.ModelEndpoint, svc *corev1.Service) error {
	svc.Labels = mergeLabels(svc.Labels, labelsFor(me))
	svc.Spec.Type = corev1.ServiceTypeClusterIP
	svc.Spec.Selector = selectorFor(me)
	svc.Spec.Ports = []corev1.ServicePort{{
		Name:       portName,
		Port:       me.Spec.Port,
		TargetPort: intstr.FromString(portName),
		Protocol:   corev1.ProtocolTCP,
	}}
	return controllerutil.SetControllerReference(me, svc, r.Scheme)
}

// computeStatus turns the Deployment's status into our simpler status.
func computeStatus(me *servingv1alpha1.ModelEndpoint, dep *appsv1.Deployment) {
	desired := desiredReplicas(me)
	ready := dep.Status.ReadyReplicas
	stuck := rolloutStuck(dep)

	me.Status.ObservedGeneration = me.Generation
	me.Status.Replicas = dep.Status.Replicas
	me.Status.ReadyReplicas = ready
	me.Status.Endpoint = fmt.Sprintf("http://%s.%s.svc.cluster.local:%d", me.Name, me.Namespace, me.Spec.Port)

	switch {
	case desired > 0 && ready >= desired:
		me.Status.Phase = servingv1alpha1.PhaseReady
	case stuck || (ready > 0 && ready < desired):
		me.Status.Phase = servingv1alpha1.PhaseDegraded
	default: // nothing ready yet, or scaled to 0
		me.Status.Phase = servingv1alpha1.PhasePending
	}

	gen := me.Generation
	setCond := func(t string, ok bool, reason, msg string) {
		s := metav1.ConditionFalse
		if ok {
			s = metav1.ConditionTrue
		}
		// Only bumps lastTransitionTime when the status actually flips.
		meta.SetStatusCondition(&me.Status.Conditions, metav1.Condition{
			Type: t, Status: s, Reason: reason, Message: msg, ObservedGeneration: gen,
		})
	}

	readyMsg := fmt.Sprintf("%d/%d replicas ready", ready, desired)
	if ready > 0 {
		setCond(servingv1alpha1.ConditionAvailable, true, "ReplicasReady", readyMsg)
	} else {
		setCond(servingv1alpha1.ConditionAvailable, false, "NoReplicasReady", readyMsg)
	}

	switch {
	case stuck:
		setCond(servingv1alpha1.ConditionProgressing, false, "ProgressDeadlineExceeded", "Deployment rollout is stuck")
	case ready != desired || dep.Status.UpdatedReplicas != desired || dep.Status.ObservedGeneration < dep.Generation:
		setCond(servingv1alpha1.ConditionProgressing, true, "RollingOut", readyMsg)
	default:
		setCond(servingv1alpha1.ConditionProgressing, false, "RolloutComplete", readyMsg)
	}

	if me.Status.Phase == servingv1alpha1.PhaseDegraded {
		setCond(servingv1alpha1.ConditionDegraded, true, "NotAllReplicasReady", readyMsg)
	} else {
		setCond(servingv1alpha1.ConditionDegraded, false, "AsExpected", readyMsg)
	}
}

// rolloutStuck reports whether the Deployment controller gave up waiting
// (e.g. image can't be pulled, pod keeps crashing).
func rolloutStuck(dep *appsv1.Deployment) bool {
	for _, c := range dep.Status.Conditions {
		if c.Type == appsv1.DeploymentProgressing && c.Reason == "ProgressDeadlineExceeded" {
			return true
		}
	}
	return false
}

func desiredReplicas(me *servingv1alpha1.ModelEndpoint) int32 {
	if me.Spec.Replicas == nil { // the API server defaults it, but be safe
		return 1
	}
	return *me.Spec.Replicas
}

// selectorFor is the one label pods are matched by. Selectors are immutable,
// so it must never change.
func selectorFor(me *servingv1alpha1.ModelEndpoint) map[string]string {
	return map[string]string{labelEndpoint: me.Name}
}

func labelsFor(me *servingv1alpha1.ModelEndpoint) map[string]string {
	return map[string]string{
		labelName:      me.Name,
		labelManagedBy: managedByValue,
		labelEndpoint:  me.Name,
	}
}

// mergeLabels adds ours without deleting labels other tools put there.
func mergeLabels(existing, ours map[string]string) map[string]string {
	if existing == nil {
		existing = map[string]string{}
	}
	for k, v := range ours {
		existing[k] = v
	}
	return existing
}

// SetupWithManager says what triggers Reconcile: any ModelEndpoint change, plus
// any change to a Deployment or Service it owns (mapped back via owner reference).
func (r *ModelEndpointReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&servingv1alpha1.ModelEndpoint{}).
		Owns(&appsv1.Deployment{}).
		Owns(&corev1.Service{}).
		Named("modelendpoint").
		Complete(r)
}
