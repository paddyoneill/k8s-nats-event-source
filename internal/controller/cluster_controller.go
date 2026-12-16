package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"knc/internal/kvsource"

	"github.com/nats-io/nats.go/jetstream"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type ClusterReconciler struct {
	KV        jetstream.KeyValue
	ClusterId string
}

func (r *ClusterReconciler) key() string {
	return "cluster." + r.ClusterId
}

func (r *ClusterReconciler) Reconcile(ctx context.Context, _ kvsource.Request) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx).WithValues("cluster", r.key())

	entry, err := r.KV.Get(ctx, r.key())
	if errors.Is(err, jetstream.ErrKeyNotFound) || errors.Is(err, jetstream.ErrKeyDeleted) {
		log.Info("cluster not found")
		return ctrl.Result{}, nil
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	var spec any
	if err := json.Unmarshal(entry.Value(), &spec); err != nil {
		return ctrl.Result{}, reconcile.TerminalError(fmt.Errorf("cluster %s: decode spec: %w", r.ClusterId, err))
	}

	log.Info("reconcile", "spec", spec, "revision", entry.Revision())

	return ctrl.Result{}, nil
}

func (r *ClusterReconciler) SetupWithManager(mgr ctrl.Manager, kv jetstream.KeyValue) error {
	return builder.
		TypedControllerManagedBy[kvsource.Request](mgr).
		Named("cluster").
		WatchesRawSource(kvsource.NewKVSource(kv, r.key())).
		Complete(r)
}
