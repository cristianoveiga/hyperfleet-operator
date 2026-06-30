// Package firestore implements dynamo.DesireClient backed by Google Cloud Firestore.
// Aligned with datastore-transport design (GCP-813).
//
// Database model per MC (in MC's GCP project):
//
//	mc-{mcID}-specs   — operator writes specs; agent reads
//	mc-{mcID}-status  — agent writes status; operator reads
//
// Collections: applydesires, deletedesires, readdesires
package firestore

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	gcpfirestore "cloud.google.com/go/firestore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/typeid/hyperfleet-operator/internal/dynamo"
	"github.com/typeid/hyperfleet-operator/internal/mcconfig"
)

// Client writes desire specs and reads desire statuses from per-MC Firestore databases.
// It implements dynamo.DesireClient so all controllers work unchanged.
type Client struct {
	mcLoader *mcconfig.Loader

	mu      sync.RWMutex
	clients map[string]*gcpfirestore.Client // key: "projectID/databaseID"
}

var _ dynamo.DesireClient = (*Client)(nil)

// NewClient creates a Firestore desire client backed by per-MC named databases.
func NewClient(mcLoader *mcconfig.Loader) *Client {
	return &Client{
		mcLoader: mcLoader,
		clients:  make(map[string]*gcpfirestore.Client),
	}
}

// Close closes all cached Firestore clients.
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, cl := range c.clients {
		cl.Close()
	}
}

// extractMCID strips the "-specs" or "-status" suffix from a prefix string.
func extractMCID(prefix string) string {
	prefix = strings.TrimSuffix(prefix, "-specs")
	prefix = strings.TrimSuffix(prefix, "-status")
	return prefix
}

func (c *Client) mcByID(mcID string) (mcconfig.ManagementCluster, error) {
	for _, mc := range c.mcLoader.List() {
		if mc.ID == mcID {
			return mc, nil
		}
	}
	return mcconfig.ManagementCluster{}, fmt.Errorf("management cluster %q not found in registry", mcID)
}

// dbClient returns (and caches) a Firestore client for the given project and named database.
func (c *Client) dbClient(ctx context.Context, projectID, databaseID string) (*gcpfirestore.Client, error) {
	key := projectID + "/" + databaseID
	c.mu.RLock()
	if cl, ok := c.clients[key]; ok {
		c.mu.RUnlock()
		return cl, nil
	}
	c.mu.RUnlock()

	c.mu.Lock()
	defer c.mu.Unlock()
	if cl, ok := c.clients[key]; ok {
		return cl, nil
	}
	cl, err := gcpfirestore.NewClientWithDatabase(ctx, projectID, databaseID)
	if err != nil {
		return nil, fmt.Errorf("create firestore client for %s/%s: %w", projectID, databaseID, err)
	}
	c.clients[key] = cl
	return cl, nil
}

func (c *Client) specsClient(ctx context.Context, specsPrefix string) (*gcpfirestore.Client, error) {
	mcID := extractMCID(specsPrefix)
	mc, err := c.mcByID(mcID)
	if err != nil {
		return nil, err
	}
	return c.dbClient(ctx, mc.ProjectID, "mc-"+mcID+"-specs")
}

func (c *Client) statusClient(ctx context.Context, statusPrefix string) (*gcpfirestore.Client, error) {
	mcID := extractMCID(statusPrefix)
	mc, err := c.mcByID(mcID)
	if err != nil {
		return nil, err
	}
	return c.dbClient(ctx, mc.ProjectID, "mc-"+mcID+"-status")
}

// UpsertApplyDesire writes an ApplyDesire spec only when content has changed.
func (c *Client) UpsertApplyDesire(ctx context.Context, specsPrefix string, desire *dynamo.ApplyDesire) (dynamo.UpsertResult, error) {
	cl, err := c.specsClient(ctx, specsPrefix)
	if err != nil {
		return dynamo.UpsertResult{}, err
	}
	return c.upsertDesire(ctx, cl, "applydesires", desire.DocumentID, desire.Spec)
}

// UpsertDeleteDesire writes a DeleteDesire spec only when content has changed.
func (c *Client) UpsertDeleteDesire(ctx context.Context, specsPrefix string, desire *dynamo.DeleteDesire) (dynamo.UpsertResult, error) {
	cl, err := c.specsClient(ctx, specsPrefix)
	if err != nil {
		return dynamo.UpsertResult{}, err
	}
	return c.upsertDesire(ctx, cl, "deletedesires", desire.DocumentID, desire.Spec)
}

// UpsertReadDesire writes a ReadDesire spec only when content has changed.
func (c *Client) UpsertReadDesire(ctx context.Context, specsPrefix string, desire *dynamo.ReadDesire) (dynamo.UpsertResult, error) {
	cl, err := c.specsClient(ctx, specsPrefix)
	if err != nil {
		return dynamo.UpsertResult{}, err
	}
	return c.upsertDesire(ctx, cl, "readdesires", desire.DocumentID, desire.Spec)
}

// GetApplyDesireStatus reads an ApplyDesire status from the status database.
func (c *Client) GetApplyDesireStatus(ctx context.Context, statusPrefix, documentID string) (*dynamo.ApplyDesireStatus, error) {
	cl, err := c.statusClient(ctx, statusPrefix)
	if err != nil {
		return nil, err
	}
	var s dynamo.ApplyDesireStatus
	if err := c.getDesireStatus(ctx, cl, "applydesires", documentID, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// GetDeleteDesireStatus reads a DeleteDesire status from the status database.
func (c *Client) GetDeleteDesireStatus(ctx context.Context, statusPrefix, documentID string) (*dynamo.DeleteDesireStatus, error) {
	cl, err := c.statusClient(ctx, statusPrefix)
	if err != nil {
		return nil, err
	}
	var s dynamo.DeleteDesireStatus
	if err := c.getDesireStatus(ctx, cl, "deletedesires", documentID, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// GetReadDesireStatus reads a ReadDesire status from the status database.
func (c *Client) GetReadDesireStatus(ctx context.Context, statusPrefix, documentID string) (*dynamo.ReadDesireStatus, error) {
	cl, err := c.statusClient(ctx, statusPrefix)
	if err != nil {
		return nil, err
	}
	var s dynamo.ReadDesireStatus
	if err := c.getDesireStatus(ctx, cl, "readdesires", documentID, &s); err != nil {
		return nil, err
	}
	return &s, nil
}

// DeleteDesireSpec removes a desire from the specs database.
// The suffix parameter (e.g. "-applydesires") is used to derive the collection name.
func (c *Client) DeleteDesireSpec(ctx context.Context, specsPrefix, suffix, documentID string) error {
	cl, err := c.specsClient(ctx, specsPrefix)
	if err != nil {
		return err
	}
	collection := strings.TrimPrefix(suffix, "-")
	_, err = cl.Collection(collection).Doc(documentID).Delete(ctx)
	if err != nil {
		return fmt.Errorf("firestore delete %s/%s: %w", collection, documentID, err)
	}
	return nil
}

func computeSpecHash(spec any) (string, error) {
	data, err := json.Marshal(spec)
	if err != nil {
		return "", fmt.Errorf("marshal spec for hash: %w", err)
	}
	h := sha256.Sum256(data)
	return fmt.Sprintf("%x", h), nil
}

func (c *Client) upsertDesire(ctx context.Context, cl *gcpfirestore.Client, collection, documentID string, spec any) (dynamo.UpsertResult, error) {
	newHash, err := computeSpecHash(spec)
	if err != nil {
		return dynamo.UpsertResult{}, err
	}

	docRef := cl.Collection(collection).Doc(documentID)
	snap, err := docRef.Get(ctx)
	if err == nil {
		if existingHash, _ := snap.Data()["specHash"].(string); existingHash == newHash {
			return dynamo.UpsertResult{Changed: false, UpdateTime: snap.UpdateTime}, nil
		}
	}

	if err := c.putDesire(ctx, docRef, spec, newHash); err != nil {
		return dynamo.UpsertResult{}, err
	}

	snap, err = docRef.Get(ctx)
	if err != nil {
		return dynamo.UpsertResult{Changed: true, UpdateTime: time.Now().UTC()}, nil
	}
	return dynamo.UpsertResult{Changed: true, UpdateTime: snap.UpdateTime}, nil
}

func (c *Client) putDesire(ctx context.Context, docRef *gcpfirestore.DocumentRef, spec any, specHash string) error {
	specData, err := json.Marshal(spec)
	if err != nil {
		return fmt.Errorf("marshal spec: %w", err)
	}
	var specMap map[string]any
	if err := json.Unmarshal(specData, &specMap); err != nil {
		return fmt.Errorf("unmarshal spec to map: %w", err)
	}

	doc := map[string]any{
		"spec":     specMap,
		"specHash": specHash,
	}

	// KubeContent stored as Firestore map (spec_kubeContent), matching kube-applier-gcp schema.
	// Only ApplyDesireSpec carries KubeContent; other spec types do not.
	if applySpec, ok := spec.(dynamo.ApplyDesireSpec); ok && applySpec.KubeContent != nil {
		var kubeContentMap map[string]any
		if err := json.Unmarshal(applySpec.KubeContent, &kubeContentMap); err != nil {
			return fmt.Errorf("unmarshal KubeContent: %w", err)
		}
		doc["spec_kubeContent"] = kubeContentMap
		delete(specMap, "kubeContent")
	}

	if _, err := docRef.Set(ctx, doc); err != nil {
		return fmt.Errorf("firestore set %s: %w", docRef.ID, err)
	}
	return nil
}

func (c *Client) getDesireStatus(ctx context.Context, cl *gcpfirestore.Client, collection, documentID string, out any) error {
	snap, err := cl.Collection(collection).Doc(documentID).Get(ctx)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return fmt.Errorf("%w: %s/%s", dynamo.ErrNotFound, collection, documentID)
		}
		return fmt.Errorf("firestore get %s/%s: %w", collection, documentID, err)
	}

	data := snap.Data()

	// kube-applier-gcp writes status fields nested under a "status" key.
	statusData := data
	if s, ok := data["status"].(map[string]any); ok {
		statusData = s
	}

	// Inject kubeContent from the top-level map attribute into the status map.
	if kc, ok := data["status_kubeContent"].(map[string]any); ok {
		raw, err := json.Marshal(kc)
		if err == nil {
			statusData["kubeContent"] = raw
		}
	}

	raw, err := json.Marshal(statusData)
	if err != nil {
		return fmt.Errorf("marshal status data: %w", err)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("unmarshal %s/%s: %w", collection, documentID, err)
	}
	return nil
}

// StatusDBClient returns the status database Firestore client for an MC.
// Used by the status stream manager.
func (c *Client) StatusDBClient(ctx context.Context, mc mcconfig.ManagementCluster) (*gcpfirestore.Client, error) {
	return c.dbClient(ctx, mc.ProjectID, "mc-"+mc.ID+"-status")
}
