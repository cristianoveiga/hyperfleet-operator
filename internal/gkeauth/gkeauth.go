// Package gkeauth builds a rest.Config for a GKE cluster using
// Application Default Credentials (ADC). It calls the GKE Container API to
// discover the cluster endpoint and CA certificate, then uses the ADC token
// source as bearer credentials — equivalent to `gcloud container clusters get-credentials`.
package gkeauth

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"sync"
	"time"

	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"
	"google.golang.org/api/container/v1"
	"k8s.io/client-go/rest"
)

// NewRESTConfig returns a rest.Config that authenticates to the given GKE
// cluster using Application Default Credentials (Pod Identity / WIF).
// projectID is the GCP project hosting the fleet-db cluster.
// location is the GCP region or zone (e.g. "us-central1" or "us-central1-a").
// clusterName is the GKE cluster name.
func NewRESTConfig(ctx context.Context, projectID, location, clusterName string) (*rest.Config, error) {
	svc, err := container.NewService(ctx)
	if err != nil {
		return nil, fmt.Errorf("create container service: %w", err)
	}

	name := fmt.Sprintf("projects/%s/locations/%s/clusters/%s", projectID, location, clusterName)
	cluster, err := svc.Projects.Locations.Clusters.Get(name).Context(ctx).Do()
	if err != nil {
		return nil, fmt.Errorf("get cluster %s: %w", name, err)
	}

	ca, err := base64.StdEncoding.DecodeString(cluster.MasterAuth.ClusterCaCertificate)
	if err != nil {
		return nil, fmt.Errorf("decode CA certificate: %w", err)
	}

	ts, err := google.DefaultTokenSource(ctx, "https://www.googleapis.com/auth/cloud-platform")
	if err != nil {
		return nil, fmt.Errorf("get default token source: %w", err)
	}

	provider := &tokenProvider{ts: ts}

	return &rest.Config{
		Host: "https://" + cluster.Endpoint,
		TLSClientConfig: rest.TLSClientConfig{
			CAData: ca,
		},
		QPS:   40,
		Burst: 60,
		WrapTransport: func(rt http.RoundTripper) http.RoundTripper {
			return &tokenRoundTripper{delegate: rt, provider: provider}
		},
	}, nil
}

type tokenProvider struct {
	ts oauth2.TokenSource

	mu    sync.Mutex
	token *oauth2.Token
}

func (p *tokenProvider) Token(ctx context.Context) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.token != nil && p.token.Valid() && time.Until(p.token.Expiry) > 1*time.Minute {
		return p.token.AccessToken, nil
	}

	t, err := p.ts.Token()
	if err != nil {
		return "", fmt.Errorf("get GCP token: %w", err)
	}
	p.token = t
	return t.AccessToken, nil
}

type tokenRoundTripper struct {
	delegate http.RoundTripper
	provider *tokenProvider
}

func (t *tokenRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	token, err := t.provider.Token(req.Context())
	if err != nil {
		return nil, err
	}
	clone := req.Clone(req.Context())
	clone.Header.Set("Authorization", "Bearer "+token)
	return t.delegate.RoundTrip(clone)
}
