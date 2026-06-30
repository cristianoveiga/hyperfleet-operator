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
	hypershiftv1beta1 "github.com/openshift/hypershift/api/hypershift/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// ClusterPhase represents the lifecycle phase of a Cluster.
// +kubebuilder:validation:Enum=WaitingForPlacement;Provisioning;Ready;Deleting
type ClusterPhase string

const (
	ClusterPhaseWaitingForPlacement ClusterPhase = "WaitingForPlacement"
	ClusterPhaseProvisioning        ClusterPhase = "Provisioning"
	ClusterPhaseReady               ClusterPhase = "Ready"
	ClusterPhaseDeleting            ClusterPhase = "Deleting"
)

// ClusterSpec defines the desired state of a GCP HCP cluster.
// +kubebuilder:validation:XValidation:rule="self.gcpProjectId == oldSelf.gcpProjectId",message="spec.gcpProjectId is immutable"
// +kubebuilder:validation:XValidation:rule="self.region == oldSelf.region",message="spec.region is immutable"
// +kubebuilder:validation:XValidation:rule="self.network == oldSelf.network",message="spec.network is immutable"
type ClusterSpec struct {
	// Name is the human-readable display name for the cluster (3-53 characters).
	// +kubebuilder:validation:MinLength=3
	// +kubebuilder:validation:MaxLength=53
	Name string `json:"name"`

	// GCPProjectID is the GCP project ID that owns this cluster's worker nodes.
	// +kubebuilder:validation:MinLength=6
	// +kubebuilder:validation:MaxLength=30
	GCPProjectID string `json:"gcpProjectId"`

	// Region is the GCP region (e.g. us-central1).
	// +kubebuilder:validation:MinLength=1
	Region string `json:"region"`

	// Network is the GCP VPC network name for the cluster.
	// +kubebuilder:validation:MinLength=1
	Network string `json:"network"`

	// PSCSubnet is the Private Service Connect subnet name for the cluster.
	// +kubebuilder:validation:MinLength=1
	PSCSubnet string `json:"pscSubnet"`

	// EndpointAccess controls API server endpoint visibility.
	// +kubebuilder:validation:Enum=PublicAndPrivate;Private
	// +kubebuilder:default=PublicAndPrivate
	EndpointAccess string `json:"endpointAccess,omitempty"`

	// IssuerURL is the OIDC issuer URL for this cluster's service account token verification.
	// +kubebuilder:validation:Pattern=`^https://`
	IssuerURL string `json:"issuerURL"`

	// Release specifies the OpenShift release image to use for the control plane.
	Release hypershiftv1beta1.Release `json:"release"`

	// Networking configures cluster networking CIDRs.
	Networking NetworkingSpec `json:"networking"`

	// WIF contains GCP Workload Identity Federation configuration.
	WIF WIFSpec `json:"wif"`
}

// WIFSpec holds all Workload Identity Federation parameters for a cluster.
type WIFSpec struct {
	// ProjectNumber is the GCP project number (numeric) hosting the WIF pool.
	// +kubebuilder:validation:MinLength=1
	ProjectNumber string `json:"projectNumber"`

	// PoolID is the Workload Identity Pool ID.
	// +kubebuilder:validation:MinLength=1
	PoolID string `json:"poolID"`

	// ProviderID is the Workload Identity Provider ID within the pool.
	// +kubebuilder:validation:MinLength=1
	ProviderID string `json:"providerID"`

	// ServiceAccounts holds the GCP service account emails for each HCP component.
	ServiceAccounts WIFServiceAccountsSpec `json:"serviceAccounts"`
}

// WIFServiceAccountsSpec holds per-component GCP service account emails.
type WIFServiceAccountsSpec struct {
	// ControlPlaneEmail is the SA email for the HCP control plane operator.
	// +kubebuilder:validation:MinLength=1
	ControlPlaneEmail string `json:"controlPlaneEmail"`

	// NodePoolEmail is the SA email for node pool management.
	// +kubebuilder:validation:MinLength=1
	NodePoolEmail string `json:"nodePoolEmail"`

	// CloudControllerEmail is the SA email for the GCP cloud controller manager.
	// +kubebuilder:validation:MinLength=1
	CloudControllerEmail string `json:"cloudControllerEmail"`

	// StorageEmail is the SA email for the GCP PD CSI driver.
	// +kubebuilder:validation:MinLength=1
	StorageEmail string `json:"storageEmail"`

	// ImageRegistryEmail is the SA email for the image registry operator.
	// +kubebuilder:validation:MinLength=1
	ImageRegistryEmail string `json:"imageRegistryEmail"`

	// NetworkEmail is the SA email for the GCP network operator.
	// +kubebuilder:validation:MinLength=1
	NetworkEmail string `json:"networkEmail"`
}

// NetworkingSpec configures cluster network CIDRs.
type NetworkingSpec struct {
	// ClusterNetwork is the CIDR block(s) for pod IPs.
	// +kubebuilder:validation:MinItems=1
	ClusterNetwork []NetworkEntry `json:"clusterNetwork"`

	// ServiceNetwork is the CIDR block(s) for service ClusterIPs.
	// +kubebuilder:validation:MinItems=1
	ServiceNetwork []NetworkEntry `json:"serviceNetwork"`

	// MachineNetwork is the CIDR block(s) for node IPs.
	// +kubebuilder:validation:MinItems=1
	MachineNetwork []NetworkEntry `json:"machineNetwork"`
}

// NetworkEntry is a single CIDR block.
type NetworkEntry struct {
	// CIDR is an IPv4 or IPv6 CIDR block (e.g. "10.128.0.0/14").
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=43
	CIDR string `json:"cidr"`
}

// ClusterStatus defines the observed state of a Cluster.
type ClusterStatus struct {
	// Conditions represent the latest observations of the cluster's state.
	// Known condition types: Synced, Available, Degraded.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Phase summarizes the cluster's lifecycle state.
	// +optional
	Phase ClusterPhase `json:"phase,omitempty"`

	// ControlPlaneEndpoint is the API server endpoint for the hosted cluster.
	// +optional
	ControlPlaneEndpoint hypershiftv1beta1.APIEndpoint `json:"controlPlaneEndpoint,omitempty"`

	// Version is the running OpenShift version.
	// +optional
	Version string `json:"version,omitempty"`

	// PlacementRef references the Placement that assigned this cluster to a management cluster.
	// +optional
	PlacementRef *PlacementReference `json:"placementRef,omitempty"`

	// ObservedGeneration is the most recent generation observed by the controller.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// PlacementReference identifies the management cluster assignment.
type PlacementReference struct {
	// Name is the Placement CR name.
	Name string `json:"name"`

	// ManagementCluster is the target management cluster ID (e.g. mc01).
	ManagementCluster string `json:"managementCluster"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=hfc
// +kubebuilder:printcolumn:name="Display Name",type=string,JSONPath=".spec.name"
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="MC",type=string,JSONPath=".status.placementRef.managementCluster"
// +kubebuilder:printcolumn:name="Endpoint",type=string,JSONPath=".status.controlPlaneEndpoint.host",priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=".metadata.creationTimestamp"

// Cluster is the Schema for the clusters API.
// It represents a GCP HCP cluster whose lifecycle is managed by the hyperfleet-operator.
// The cluster ID is metadata.name; the owning GCP project is metadata.namespace.
type Cluster struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec ClusterSpec `json:"spec"`

	// +optional
	Status ClusterStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// ClusterList contains a list of Cluster.
type ClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Cluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &Cluster{}, &ClusterList{})
		return nil
	})
}
