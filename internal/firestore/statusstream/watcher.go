// Package statusstream watches Firestore status collections for changes
// and notifies controllers to re-read desire status.
package statusstream

import (
	"context"
	"log/slog"

	gcpfirestore "cloud.google.com/go/firestore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// OnChange is called when a status document is inserted or modified.
type OnChange func(documentID string)

// Watcher tails a single collection in a Firestore status database.
type Watcher struct {
	cl         *gcpfirestore.Client
	collection string
	onChange   OnChange
	logger     *slog.Logger
}

func NewWatcher(
	cl *gcpfirestore.Client,
	collection string,
	onChange OnChange,
	logger *slog.Logger,
) *Watcher {
	return &Watcher{
		cl:         cl,
		collection: collection,
		onChange:   onChange,
		logger:     logger.With("collection", collection),
	}
}

// Run blocks until ctx is cancelled, restarting the listener on transient errors.
func (w *Watcher) Run(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		w.watch(ctx)
		if ctx.Err() != nil {
			return
		}
	}
}

func (w *Watcher) watch(ctx context.Context) {
	iter := w.cl.Collection(w.collection).Snapshots(ctx)
	defer iter.Stop()

	for {
		snap, err := iter.Next()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if status.Code(err) == codes.Canceled {
				return
			}
			w.logger.Warn("snapshot iterator error, restarting", "error", err)
			return
		}

		for _, change := range snap.Changes {
			if change.Kind == gcpfirestore.DocumentRemoved {
				continue
			}
			w.onChange(change.Doc.Ref.ID)
		}
	}
}
