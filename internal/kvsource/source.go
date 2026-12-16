package kvsource

import (
	"context"
	"errors"
	"sync"

	"github.com/nats-io/nats.go/jetstream"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

type Request struct {
	Key string
}

func (r Request) String() string {
	return r.Key
}

func Key(prefix string, id string) string {
	return prefix + "." + id
}

var _ source.TypedSyncingSource[Request] = &KVSource{}

type KVSource struct {
	KV     jetstream.KeyValue
	Filter string
	synced chan struct{}
	err    error
}

func NewKVSource(kv jetstream.KeyValue, filter string) *KVSource {
	return &KVSource{
		KV:     kv,
		Filter: filter,
		synced: make(chan struct{}),
	}
}

func (s *KVSource) Start(ctx context.Context, q workqueue.TypedRateLimitingInterface[Request]) error {
	w, err := s.KV.Watch(ctx, s.Filter, jetstream.MetaOnly())
	if err != nil {
		return err
	}

	go func() {
		defer w.Stop()

		log := ctrl.LoggerFrom(ctx).WithName("kv-source").WithValues("bucket", s.KV.Bucket(), "filter", s.Filter)
		var once sync.Once
		markSynced := func() {
			once.Do(func() {
				close(s.synced)
			})
		}

		for {
			select {
			case <-ctx.Done():
				return
			case entry, ok := <-w.Updates():
				if !ok {
					s.err = errors.New("kv watcher closed")
					markSynced()
					return
				}
				if entry == nil {
					log.Info("initial sync complete")
					markSynced()
					continue
				}

				q.Add(Request{Key: entry.Key()})
			}
		}
	}()

	return nil
}

func (s *KVSource) WaitForSync(ctx context.Context) error {
	select {
	case <-s.synced:
		return s.err
	case <-ctx.Done():
		return ctx.Err()
	}
}
