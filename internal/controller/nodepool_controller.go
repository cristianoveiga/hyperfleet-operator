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

	"k8s.io/apimachinery/pkg/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/source"

	hyperfleetv1alpha1 "github.com/typeid/hyperfleet-operator/api/v1alpha1"
	"github.com/typeid/hyperfleet-operator/internal/dynamo"
)

const (
	nodePoolFinalizer = "hyperfleet.io/nodepool"
)

// NodePoolReconciler reconciles a NodePool object by creating DynamoDB desires
// that kube-applier-aws applies to the management cluster.
type NodePoolReconciler struct {
	client.Client
	Scheme                  *runtime.Scheme
	Dynamo                  dynamo.DesireClient
	StatusEvents            chan event.GenericEvent
	EventRouter             *EventRouter
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=hyperfleet.io,resources=nodepools,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=hyperfleet.io,resources=nodepools/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=hyperfleet.io,resources=nodepools/finalizers,verbs=update
// +kubebuilder:rbac:groups=hyperfleet.io,resources=clusters,verbs=get;list;watch
// +kubebuilder:rbac:groups=hyperfleet.io,resources=placements,verbs=get;list;watch

func (r *NodePoolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var nodePool hyperfleetv1alpha1.NodePool
	if err := r.Get(ctx, req.NamespacedName, &nodePool); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	// Handle deletion — remove finalizer so NodePools don't block cluster cleanup.
	if !nodePool.DeletionTimestamp.IsZero() {
		if !controllerutil.ContainsFinalizer(&nodePool, nodePoolFinalizer) {
			return ctrl.Result{}, nil
		}
		controllerutil.RemoveFinalizer(&nodePool, nodePoolFinalizer)
		if err := r.Update(ctx, &nodePool); err != nil {
			return ctrl.Result{}, fmt.Errorf("remove nodepool finalizer: %w", err)
		}
		return ctrl.Result{}, nil
	}

	log.Info("NodePool controller is a no-op in the GCP POC", "nodePool", nodePool.Name)
	return ctrl.Result{}, nil
}

func (r *NodePoolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		WithOptions(controller.Options{MaxConcurrentReconciles: r.MaxConcurrentReconciles}).
		For(&hyperfleetv1alpha1.NodePool{}).
		WatchesRawSource(source.Channel(r.StatusEvents, &handler.EnqueueRequestForObject{})).
		Named("nodepool").
		Complete(r)
}
