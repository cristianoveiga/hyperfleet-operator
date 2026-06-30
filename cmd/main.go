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

package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"time"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	hyperfleetv1alpha1 "github.com/typeid/hyperfleet-operator/api/v1alpha1"
	crdbases "github.com/typeid/hyperfleet-operator/config/crd/bases"
	"github.com/typeid/hyperfleet-operator/internal/controller"
	"github.com/typeid/hyperfleet-operator/internal/crdinstall"
	gcpfirestore "github.com/typeid/hyperfleet-operator/internal/firestore"
	firestorestream "github.com/typeid/hyperfleet-operator/internal/firestore/statusstream"
	"github.com/typeid/hyperfleet-operator/internal/gkeauth"
	"github.com/typeid/hyperfleet-operator/internal/mcconfig"
	"github.com/typeid/hyperfleet-operator/internal/render"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(hyperfleetv1alpha1.AddToScheme(scheme))
}

func main() {
	var metricsAddr string
	var probeAddr string
	var enableLeaderElection bool
	var gcpProjectID string
	var gcpRegion string
	var fleetDBClusterName string
	var baseDomain string
	var maxConcurrentReconciles int

	flag.StringVar(&metricsAddr, "metrics-bind-address", ":8080", "The address the metrics endpoint binds to.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", true, "Enable leader election for controller manager.")
	flag.StringVar(&gcpProjectID, "gcp-project-id", "", "GCP project ID hosting the fleet-db cluster (required).")
	flag.StringVar(&gcpRegion, "gcp-region", "", "GCP region for fleet-db, e.g. us-central1 (required).")
	flag.StringVar(&fleetDBClusterName, "fleet-db-cluster-name", "", "GKE cluster name for fleet-db (required).")
	flag.StringVar(&baseDomain, "base-domain", "", "DNS base domain for hosted clusters (required).")
	flag.IntVar(&maxConcurrentReconciles, "max-concurrent-reconciles", 10, "Maximum concurrent reconciles per controller.")

	opts := zap.Options{Development: true}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))

	if gcpProjectID == "" {
		setupLog.Error(nil, "--gcp-project-id is required")
		os.Exit(1)
	}
	if gcpRegion == "" {
		setupLog.Error(nil, "--gcp-region is required")
		os.Exit(1)
	}
	if fleetDBClusterName == "" {
		setupLog.Error(nil, "--fleet-db-cluster-name is required")
		os.Exit(1)
	}
	if baseDomain == "" {
		setupLog.Error(nil, "--base-domain is required")
		os.Exit(1)
	}

	ctx := context.Background()

	// Build REST config for fleet-db using GKE IAM authentication.
	fleetDBConfig, err := gkeauth.NewRESTConfig(ctx, gcpProjectID, gcpRegion, fleetDBClusterName)
	if err != nil {
		setupLog.Error(err, "Failed to build fleet-db REST config")
		os.Exit(1)
	}

	// Ensure CRDs exist on fleet-db before starting informers.
	if err := crdinstall.Install(ctx, fleetDBConfig, "hyperfleet-system", crdbases.YAMLs); err != nil {
		setupLog.Error(err, "Failed to install CRDs on fleet-db")
		os.Exit(1)
	}
	if err := crdinstall.EnsureNamespace(ctx, fleetDBConfig, "zoa-jobs"); err != nil {
		setupLog.Error(err, "Failed to ensure zoa-jobs namespace on fleet-db")
		os.Exit(1)
	}

	localClient, err := client.NewWithWatch(ctrl.GetConfigOrDie(), client.Options{Scheme: scheme})
	if err != nil {
		setupLog.Error(err, "Failed to create local cluster client")
		os.Exit(1)
	}
	mcLoader := mcconfig.NewLoader(localClient)

	firestoreClient := gcpfirestore.NewClient(mcLoader)
	defer firestoreClient.Close()

	mgr, err := ctrl.NewManager(fleetDBConfig, ctrl.Options{
		Scheme: scheme,
		Metrics: metricsserver.Options{
			BindAddress: metricsAddr,
		},
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "c9f76021.hyperfleet.io",
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	rcfg := render.RegionalConfig{
		BaseDomain:   baseDomain,
		GCPRegion:    gcpRegion,
		GCPProjectID: gcpProjectID,
	}

	eventRouter := controller.NewEventRouter()
	clusterStatusEvents := make(chan event.GenericEvent, 256)
	nodePoolStatusEvents := make(chan event.GenericEvent, 256)
	manifestStatusEvents := make(chan event.GenericEvent, 256)

	if err := (&controller.ClusterReconciler{
		Client:                  mgr.GetClient(),
		Scheme:                  mgr.GetScheme(),
		Dynamo:                  firestoreClient,
		RegionalConfig:          rcfg,
		StatusEvents:            clusterStatusEvents,
		EventRouter:             eventRouter,
		MaxConcurrentReconciles: maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "cluster")
		os.Exit(1)
	}
	if err := (&controller.NodePoolReconciler{
		Client:                  mgr.GetClient(),
		Scheme:                  mgr.GetScheme(),
		Dynamo:                  firestoreClient,
		StatusEvents:            nodePoolStatusEvents,
		EventRouter:             eventRouter,
		MaxConcurrentReconciles: maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "nodepool")
		os.Exit(1)
	}
	if err := (&controller.PlacementReconciler{
		Client:                  mgr.GetClient(),
		Scheme:                  mgr.GetScheme(),
		MCConfig:                mcLoader,
		MaxConcurrentReconciles: maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "placement")
		os.Exit(1)
	}
	if err := (&controller.ManifestReconciler{
		Client:                  mgr.GetClient(),
		Scheme:                  mgr.GetScheme(),
		Dynamo:                  firestoreClient,
		StatusEvents:            manifestStatusEvents,
		EventRouter:             eventRouter,
		MaxConcurrentReconciles: maxConcurrentReconciles,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "manifest")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	watchCtx, watchCancel := context.WithCancel(context.Background())
	defer watchCancel()
	go mcLoader.Watch(watchCtx, 5*time.Second, slog.Default())

	streamMgr := firestorestream.NewManager(
		firestoreClient,
		mcLoader,
		[]string{"applydesires", "readdesires"},
		func(documentID string) { eventRouter.Dispatch(documentID) },
		slog.Default().With("component", "firestorestream"),
	)
	go streamMgr.Run(watchCtx, 5*time.Second)

	setupLog.Info("Starting manager")
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}
