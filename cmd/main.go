package main

import (
	"flag"
	"fmt"
	"knc/internal/controller"
	"os"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
)

func main() {
	var natsURL, bucket, clusterId string

	flag.StringVar(&natsURL, "nats-url", nats.DefaultURL, "NATS server URL")
	flag.StringVar(&bucket, "bucket", "clusters", "JetStream KV bucket to watch")
	flag.StringVar(&clusterId, "cluster-id", "", "ID of cluster")

	opts := zap.Options{}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	log := ctrl.Log.WithName("setup")

	if clusterId == "" {
		log.Error(fmt.Errorf("--cluster-id is required"), "exiting")
		os.Exit(1)
	}

	if err := run(natsURL, bucket, clusterId); err != nil {
		log.Error(err, "exiting")
		os.Exit(1)
	}
}

func run(natsURL string, bucket string, clusterId string) error {
	ctx := ctrl.SetupSignalHandler()

	nc, err := nats.Connect(natsURL, nats.Name("cluster-controller/"+clusterId), nats.MaxReconnects(-1))
	if err != nil {
		return err
	}
	defer nc.Drain()

	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}

	kv, err := js.KeyValue(ctx, bucket)
	if err != nil {
		return err
	}

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		LeaderElection: false,
	})
	if err != nil {
		return err
	}

	if err := (&controller.ClusterReconciler{KV: kv, ClusterId: clusterId}).SetupWithManager(mgr, kv); err != nil {
		return err
	}

	return mgr.Start(ctx)
}
