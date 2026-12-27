package shard

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rs/zerolog"
	coordv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/runtime"

	mcell "github.com/triageagent-dev/x-ray/v2/api/v1"
	"github.com/triageagent-dev/x-ray/v2/internal/kubetest"
)

// A replica that ends in order stops answering for a shard before it drops what it
// holds of it, or a search in between would find nothing.
func TestReplica_StopsAnsweringBeforeItDropsAShard(t *testing.T) {
	s := runtime.NewScheme()
	must(t, errors.Join(mcell.AddToScheme(s), coordv1.AddToScheme(s)))
	st := ForTest(kubetest.New(s), ns)
	for _, how := range []string{"the process ends", "it gives up its life", "it loads a shard again"} {
		t.Run(how, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var r *Replica
			r = &Replica{Store: st, Pod: "a", Logger: zerolog.Nop(), Shards: followFunc(func(ctx context.Context, s int, loaded func()) {
				loaded()
				<-ctx.Done()
				if r.Serves(s) {
					t.Errorf("shard %d is dropped while searches are still answered", s)
				}
			})}
			done := make(chan struct{})
			go func() { defer close(done); r.Run(ctx) }()
			run, stop := context.WithCancel(ctx)
			defer stop()
			go (&Leader{Store: st}).Run(run, func() bool { return true }, zerolog.Nop())
			for end := time.Now().Add(20 * time.Second); !r.Writes(0) || !r.Writes(Count-1); time.Sleep(5 * time.Millisecond) {
				if time.Now().After(end) {
					t.Fatal("it never got its shards")
				}
			}
			stop()
			switch how {
			case "it gives up its life":
				r.mu.Lock()
				r.giveUp()
				r.mu.Unlock()
				time.Sleep(50 * time.Millisecond)
			case "it loads a shard again":
				r.mu.Lock()
				r.held[0].restart()
				r.mu.Unlock()
				time.Sleep(50 * time.Millisecond)
			}
			cancel()
			<-done
		})
	}
}
