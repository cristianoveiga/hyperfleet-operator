package statusstream

import (
	"context"
	"log/slog"
	"time"

	gcpfirestoreclient "github.com/typeid/hyperfleet-operator/internal/firestore"
	"github.com/typeid/hyperfleet-operator/internal/mcconfig"
)

// Manager starts and maintains one Watcher per (MC, collection) pair.
// It polls the MC registry periodically and starts watchers for newly discovered MCs.
type Manager struct {
	fsClient    *gcpfirestoreclient.Client
	mcLoader    *mcconfig.Loader
	collections []string
	onChange    OnChange
	logger      *slog.Logger

	active map[string]struct{}
	cancel map[string]context.CancelFunc
}

func NewManager(
	fsClient *gcpfirestoreclient.Client,
	mcLoader *mcconfig.Loader,
	collections []string,
	onChange OnChange,
	logger *slog.Logger,
) *Manager {
	return &Manager{
		fsClient:    fsClient,
		mcLoader:    mcLoader,
		collections: collections,
		onChange:    onChange,
		logger:      logger,
		active:      make(map[string]struct{}),
		cancel:      make(map[string]context.CancelFunc),
	}
}

// Run blocks until ctx is cancelled, periodically syncing watchers with the MC registry.
func (m *Manager) Run(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	m.sync(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.sync(ctx)
		}
	}
}

func (m *Manager) sync(ctx context.Context) {
	for _, mc := range m.mcLoader.List() {
		for _, collection := range m.collections {
			key := mc.ID + "/" + collection
			if _, ok := m.active[key]; ok {
				continue
			}

			cl, err := m.fsClient.StatusDBClient(ctx, mc)
			if err != nil {
				m.logger.Warn("failed to get status DB client", "mc", mc.ID, "error", err)
				continue
			}

			watcherCtx, cancel := context.WithCancel(ctx)
			m.active[key] = struct{}{}
			m.cancel[key] = cancel

			w := NewWatcher(cl, collection, m.onChange, m.logger.With("mc", mc.ID))
			go w.Run(watcherCtx)
			m.logger.Info("started status watcher", "mc", mc.ID, "collection", collection,
				"project", mc.ProjectID, "database", "mc-"+mc.ID+"-status")
		}
	}
}
