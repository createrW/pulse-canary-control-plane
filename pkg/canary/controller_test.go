package canary

import (
	"fmt"
	"net/http"
	"sync"
	"testing"
)

func TestDeterministicTrafficSplitAndHeaders(t *testing.T) {
	p := DefaultPolicy()
	p.Stages = []int{20, 50, 100}
	ctrl := NewController("model-v1", "model-v2-rc", p)

	const total = 4000
	canaryHits := 0
	for i := 0; i < total; i++ {
		key := fmt.Sprintf("req-tenant-%d", i)
		d1 := ctrl.Route(key)
		d2 := ctrl.Route(key)
		if d1.Cohort != d2.Cohort || d1.ModelVersion != d2.ModelVersion {
			t.Fatalf("non-deterministic routing for key %s", key)
		}
		if d1.Cohort == "canary" {
			canaryHits++
		}
	}

	pct := 100.0 * float64(canaryHits) / float64(total)
	if pct < 18.0 || pct > 22.0 {
		t.Fatalf("expected ~20%% canary share, got %.2f%%", pct)
	}

	hdr := http.Header{}
	ctrl.Route("req-tenant-7").AnnotateHeaders(hdr)
	if hdr.Get("X-Model-Version") == "" || hdr.Get("X-Canary-Cohort") == "" {
		t.Fatalf("expected diagnostic model headers to be set")
	}
}

func TestHealthyStepUpPromotion(t *testing.T) {
	ctrl := NewController("v1.0", "v1.1", DefaultPolicy())
	for _, wantPct := range []int{20, 50, 100} {
		state, pct, err := ctrl.AdvanceStage()
		if err != nil {
			t.Fatalf("unexpected error advancing stage: %v", err)
		}
		if pct != wantPct {
			t.Fatalf("got pct=%d, want %d (state=%s)", pct, wantPct, state)
		}
	}
	state, pct, _ := ctrl.Snapshot()
	if state != StatePromoted || pct != 100 {
		t.Fatalf("expected promoted@100, got %s@%d", state, pct)
	}
}

func TestAutoRollbackOnBurnRateAndParityDrift(t *testing.T) {
	// 1. Fast burn-rate rollback
	ctrlErr := NewController("v1", "v2-bad-err", DefaultPolicy())
	for i := 0; i < 60; i++ {
		ctrlErr.Record(Observation{Cohort: "baseline", LatencyNs: 10_000_000, Positive: true})
	}
	var triggered bool
	for i := 0; i < 60; i++ {
		rb, _ := ctrlErr.Record(Observation{
			Cohort:    "canary",
			LatencyNs: 11_000_000,
			IsError:   i%4 == 0, // 25% error rate -> 25x burn rate > 14.4x
			Positive:  true,
		})
		if rb {
			triggered = true
		}
	}
	if !triggered {
		t.Fatalf("expected fast burn-rate rollback to trigger")
	}
	st, pct, _ := ctrlErr.Snapshot()
	if st != StateRolledBack || pct != 0 {
		t.Fatalf("expected rolled_back@0, got %s@%d", st, pct)
	}
	if _, _, err := ctrlErr.AdvanceStage(); err == nil {
		t.Fatalf("expected error advancing a rolled-back canary")
	}

	// 2. Offline-online prediction parity drift rollback
	ctrlDrift := NewController("v1", "v2-drift", DefaultPolicy())
	var driftRb bool
	for i := 0; i < 55; i++ {
		rb, _ := ctrlDrift.Record(Observation{
			Cohort:    "canary",
			LatencyNs: 10_000_000,
			IsError:   false,
			Positive:  i%2 == 0, // ~50% online vs 88% expected offline -> 0.38 drift > 0.12
		})
		if rb {
			driftRb = true
		}
	}
	if !driftRb {
		t.Fatalf("expected offline/online parity drift rollback to trigger")
	}
}

func TestConcurrentGoroutineRaceSafety(t *testing.T) {
	ctrl := NewController("v1", "v2", DefaultPolicy())
	var wg sync.WaitGroup
	for g := 0; g < 64; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				d := ctrl.Route(fmt.Sprintf("g-%d-r-%d", gid, i))
				ctrl.Record(Observation{
					Cohort:    d.Cohort,
					LatencyNs: 8_000_000,
					IsError:   false,
					Positive:  (i % 10) != 0,
				})
				if i == 100 && gid == 0 {
					_, _, _ = ctrl.AdvanceStage()
				}
			}
		}(g)
	}
	wg.Wait()
	_, _, audit := ctrl.Snapshot()
	if len(audit) == 0 {
		t.Fatalf("expected non-empty audit log")
	}
}
