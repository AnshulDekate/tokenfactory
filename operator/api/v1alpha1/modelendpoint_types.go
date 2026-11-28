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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// ModelEndpointSpec is what the platform admin asks for: which model to serve,
// how to run it, and what it costs. The routing key clients use is metadata.name.
type ModelEndpointSpec struct {
	// model is the backend model ID passed to the server (e.g. "meta-llama/Llama-3.1-8B").
	// +kubebuilder:validation:MinLength=1
	// +required
	Model string `json:"model"`

	// image is the container image that serves the model.
	// +kubebuilder:validation:MinLength=1
	// +required
	Image string `json:"image"`

	// port the server listens on inside the container.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +kubebuilder:default=8000
	// +optional
	Port int32 `json:"port,omitempty"`

	// replicas is the number of model pods. A pointer so that 0 (scaled down)
	// is different from "not set" (defaulted to 1).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10
	// +kubebuilder:default=1
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`

	// healthPath is the HTTP path used for the readiness probe.
	// +kubebuilder:validation:Pattern=`^/`
	// +kubebuilder:default="/health"
	// +optional
	HealthPath string `json:"healthPath,omitempty"`

	// resources are the CPU/memory requests and limits of the model container.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// env holds extra environment variables for the model container.
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`

	// pricing is read by the gateway for metering; the operator does not use it.
	// +required
	Pricing Pricing `json:"pricing"`
}

// Pricing is in integer micro-USD per 1K tokens (no floats for money).
type Pricing struct {
	// +kubebuilder:validation:Minimum=0
	// +required
	InputMicrosPer1K int64 `json:"inputMicrosPer1K"`

	// +kubebuilder:validation:Minimum=0
	// +required
	OutputMicrosPer1K int64 `json:"outputMicrosPer1K"`
}

// Phase is a one-word summary of the endpoint for humans.
// +kubebuilder:validation:Enum=Pending;Ready;Degraded
type Phase string

const (
	PhasePending  Phase = "Pending"  // no pods ready yet
	PhaseReady    Phase = "Ready"    // all wanted pods ready
	PhaseDegraded Phase = "Degraded" // some but not all ready, or rollout stuck
)

// Condition types used in status.conditions.
const (
	ConditionAvailable   = "Available"
	ConditionProgressing = "Progressing"
	ConditionDegraded    = "Degraded"
)

// ModelEndpointStatus is what the operator observed. Only the operator writes it.
type ModelEndpointStatus struct {
	// observedGeneration is the metadata.generation this status was computed for.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// phase is Pending, Ready or Degraded.
	// +optional
	Phase Phase `json:"phase,omitempty"`

	// replicas is the number of pods that exist.
	// +optional
	Replicas int32 `json:"replicas,omitempty"`

	// readyReplicas is the number of pods passing the readiness probe.
	// +optional
	ReadyReplicas int32 `json:"readyReplicas,omitempty"`

	// endpoint is the in-cluster URL the gateway sends requests to.
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// conditions: Available, Progressing, Degraded.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=me
// +kubebuilder:printcolumn:name="Model",type=string,JSONPath=`.spec.model`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyReplicas`
// +kubebuilder:printcolumn:name="Desired",type=integer,JSONPath=`.spec.replicas`
// +kubebuilder:printcolumn:name="Endpoint",type=string,JSONPath=`.status.endpoint`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ModelEndpoint is the Schema for the modelendpoints API
type ModelEndpoint struct {
	metav1.TypeMeta `json:",inline"`

	// metadata is a standard object metadata
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// spec defines the desired state of ModelEndpoint
	// +required
	Spec ModelEndpointSpec `json:"spec"`

	// status defines the observed state of ModelEndpoint
	// +optional
	Status ModelEndpointStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ModelEndpointList contains a list of ModelEndpoint
type ModelEndpointList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ModelEndpoint `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ModelEndpoint{}, &ModelEndpointList{})
		return nil
	})
}
