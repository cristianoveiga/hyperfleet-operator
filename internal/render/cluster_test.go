package render

import (
	"testing"

	hypershiftv1beta1 "github.com/openshift/hypershift/api/hypershift/v1beta1"
	hyperfleetv1alpha1 "github.com/typeid/hyperfleet-operator/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func testCluster() *hyperfleetv1alpha1.Cluster {
	return &hyperfleetv1alpha1.Cluster{
		ObjectMeta: metav1.ObjectMeta{Name: "abc12345"},
		Spec: hyperfleetv1alpha1.ClusterSpec{
			Name:           "my-cluster",
			GCPProjectID:   "my-gcp-project",
			Region:         "us-central1",
			Network:        "projects/my-gcp-project/global/networks/my-vpc",
			PSCSubnet:      "projects/my-gcp-project/regions/us-central1/subnetworks/psc-subnet",
			EndpointAccess: "PublicAndPrivate",
			IssuerURL:      "https://storage.googleapis.com/my-bucket/abc12345",
			Release:        hypershiftv1beta1.Release{Image: "quay.io/ocp:4.17"},
			Networking: hyperfleetv1alpha1.NetworkingSpec{
				ClusterNetwork: []hyperfleetv1alpha1.NetworkEntry{{CIDR: "10.128.0.0/14"}},
				ServiceNetwork: []hyperfleetv1alpha1.NetworkEntry{{CIDR: "172.30.0.0/16"}},
				MachineNetwork: []hyperfleetv1alpha1.NetworkEntry{{CIDR: "10.0.0.0/16"}},
			},
			WIF: hyperfleetv1alpha1.WIFSpec{
				ProjectNumber: "123456789",
				PoolID:        "my-wif-pool",
				ProviderID:    "my-wif-provider",
				ServiceAccounts: hyperfleetv1alpha1.WIFServiceAccountsSpec{
					ControlPlaneEmail:    "cp@my-gcp-project.iam.gserviceaccount.com",
					NodePoolEmail:        "np@my-gcp-project.iam.gserviceaccount.com",
					CloudControllerEmail: "cc@my-gcp-project.iam.gserviceaccount.com",
					StorageEmail:         "storage@my-gcp-project.iam.gserviceaccount.com",
					ImageRegistryEmail:   "registry@my-gcp-project.iam.gserviceaccount.com",
					NetworkEmail:         "network@my-gcp-project.iam.gserviceaccount.com",
				},
			},
		},
	}
}

func testRegionalConfig() RegionalConfig {
	return RegionalConfig{
		BaseDomain:   "example.com",
		GCPRegion:    "us-central1",
		GCPProjectID: "operator-service-project",
	}
}

func TestClusterResourcesCount(t *testing.T) {
	resources, err := ClusterResources(testCluster(), testRegionalConfig())
	if err != nil {
		t.Fatalf("ClusterResources: %v", err)
	}
	if got := len(resources); got != 6 {
		t.Errorf("expected 6 resources, got %d", got)
	}
}

func TestClusterResourcesTypes(t *testing.T) {
	resources, err := ClusterResources(testCluster(), testRegionalConfig())
	if err != nil {
		t.Fatalf("ClusterResources: %v", err)
	}

	expected := []struct {
		resource string
		name     string
	}{
		{"namespaces", "clusters-abc12345"},
		{"configmaps", "cluster-config"},
		{"externalsecrets", "pull-secret"},
		{"certificates", "api-serving-cert"},
		{"hostedclusters", "my-cluster"},
		{"secrets", "ssh-key"},
	}

	for i, e := range expected {
		if resources[i].Resource != e.resource {
			t.Errorf("resource[%d]: expected resource %q, got %q", i, e.resource, resources[i].Resource)
		}
		if resources[i].Name != e.name {
			t.Errorf("resource[%d]: expected name %q, got %q", i, e.name, resources[i].Name)
		}
	}
}

func TestHash4(t *testing.T) {
	tests := []struct {
		in, want string
	}{
		{"abc12345", "abc1"},
		{"ab", "ab"},
		{"abcd", "abcd"},
		{"", ""},
	}
	for _, tt := range tests {
		if got := hash4(tt.in); got != tt.want {
			t.Errorf("hash4(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

func TestHostedClusterDNS(t *testing.T) {
	resources, err := ClusterResources(testCluster(), testRegionalConfig())
	if err != nil {
		t.Fatalf("ClusterResources: %v", err)
	}

	var hc *hypershiftv1beta1.HostedCluster
	for _, m := range resources {
		if m.Resource == "hostedclusters" {
			hc = m.Object.(*hypershiftv1beta1.HostedCluster)
			break
		}
	}
	if hc == nil {
		t.Fatal("no hostedcluster resource found")
	}

	if got := hc.Spec.DNS.BaseDomain; got != "abc1.0.example.com" {
		t.Errorf("dns.baseDomain = %q, want %q", got, "abc1.0.example.com")
	}

	if got := hc.Spec.KubeAPIServerDNSName; got != "api.my-cluster.abc1.0.example.com" {
		t.Errorf("kubeAPIServerDNSName = %q, want %q", got, "api.my-cluster.abc1.0.example.com")
	}

	if got := hc.Spec.IssuerURL; got != "https://storage.googleapis.com/my-bucket/abc12345" {
		t.Errorf("issuerURL = %q, want %q", got, "https://storage.googleapis.com/my-bucket/abc12345")
	}
}

func TestHostedClusterGCPPlatform(t *testing.T) {
	resources, err := ClusterResources(testCluster(), testRegionalConfig())
	if err != nil {
		t.Fatalf("ClusterResources: %v", err)
	}

	var hc *hypershiftv1beta1.HostedCluster
	for _, m := range resources {
		if m.Resource == "hostedclusters" {
			hc = m.Object.(*hypershiftv1beta1.HostedCluster)
			break
		}
	}
	if hc == nil {
		t.Fatal("no hostedcluster resource found")
	}

	if got := hc.Spec.Platform.Type; got != hypershiftv1beta1.GCPPlatform {
		t.Errorf("platform.type = %q, want %q", got, hypershiftv1beta1.GCPPlatform)
	}
	gcp := hc.Spec.Platform.GCP
	if gcp == nil {
		t.Fatal("platform.gcp is nil")
	}
	if got := gcp.Project; got != "my-gcp-project" {
		t.Errorf("gcp.project = %q, want %q", got, "my-gcp-project")
	}
	if got := gcp.Region; got != "us-central1" {
		t.Errorf("gcp.region = %q, want %q", got, "us-central1")
	}
	if got := string(gcp.NetworkConfig.Network.Name); got != "projects/my-gcp-project/global/networks/my-vpc" {
		t.Errorf("gcp.networkConfig.network.name = %q, want %q", got, "projects/my-gcp-project/global/networks/my-vpc")
	}
	if got := string(gcp.WorkloadIdentity.ServiceAccountsEmails.ControlPlane); got != "cp@my-gcp-project.iam.gserviceaccount.com" {
		t.Errorf("gcp.workloadIdentity.serviceAccountsEmails.controlPlane = %q, want %q", got, "cp@my-gcp-project.iam.gserviceaccount.com")
	}
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && searchString(s, substr)
}

func searchString(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
