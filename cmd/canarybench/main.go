package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/stefanprodan/podinfo/pkg/canary"
)

type BenchResult struct {
	ConcurrentWorkers    int     `json:"concurrent_workers"`
	TotalRequests        int     `json:"total_requests"`
	ThroughputReqPerSec  float64 `json:"throughput_req_per_sec"`
	RouteDecisionP50Ns   int64   `json:"route_decision_p50_ns"`
	RouteDecisionP99Ns   int64   `json:"route_decision_p99_ns"`
	Canary20PctObserved  float64 `json:"canary_20pct_observed"`
	FaultInjectionState  string  `json:"fault_injection_final_state"`
	FaultRollbackReason  string  `json:"fault_rollback_reason"`
	SamplesToRollback    int     `json:"samples_to_rollback"`
	FinalCanarySharePct  int     `json:"final_canary_share_pct"`
}

func main() {
	p := canary.DefaultPolicy()
	p.Stages = []int{20, 50, 100}
	ctrl := canary.NewController("rec-model-v1", "rec-model-v2", p)

	const workers = 16
	const perWorker = 6250 // 100,000 total routed + observed requests
	totalReqs := workers * perWorker

	latSamples := make([][]int64, workers)
	canaryCounts := make([]int, workers)
	var wg sync.WaitGroup

	start := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			localLats := make([]int64, 0, perWorker)
			cCount := 0
			for i := 0; i < perWorker; i++ {
				t0 := time.Now()
				d := ctrl.Route(fmt.Sprintf("u-%d-%d", wid, i))
				localLats = append(localLats, time.Since(t0).Nanoseconds())
				if d.Cohort == "canary" {
					cCount++
				}
				ctrl.Record(canary.Observation{
					Cohort:    d.Cohort,
					LatencyNs: 9_500_000,
					IsError:   false,
					Positive:  (i % 10) != 0,
				})
			}
			latSamples[wid] = localLats
			canaryCounts[wid] = cCount
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)

	allLats := make([]int64, 0, totalReqs)
	totalCanary := 0
	for w := 0; w < workers; w++ {
		allLats = append(allLats, latSamples[w]...)
		totalCanary += canaryCounts[w]
	}
	sort.Slice(allLats, func(i, j int) bool { return allLats[i] < allLats[j] })

	// Scenario 2: Fault injection (offline/online parity drift + latency spike)
	faultCtrl := canary.NewController("rec-model-v1", "rec-model-v2-bad", p)
	for i := 0; i < 60; i++ {
		faultCtrl.Record(canary.Observation{Cohort: "baseline", LatencyNs: 10_000_000, Positive: true})
	}
	rbReason := ""
	samplesToRb := 0
	for i := 1; i <= 100; i++ {
		rb, reason := faultCtrl.Record(canary.Observation{
			Cohort:    "canary",
			LatencyNs: 35_000_000, // 3.5x p99 regression
			IsError:   false,
			Positive:  i%2 == 0,
		})
		if rb {
			rbReason = reason
			samplesToRb = i
			break
		}
	}
	st, finalPct, _ := faultCtrl.Snapshot()

	res := BenchResult{
		ConcurrentWorkers:   workers,
		TotalRequests:       totalReqs,
		ThroughputReqPerSec: float64(totalReqs) / elapsed.Seconds(),
		RouteDecisionP50Ns:  allLats[len(allLats)/2],
		RouteDecisionP99Ns:  allLats[int(float64(len(allLats))*0.99)],
		Canary20PctObserved: 100.0 * float64(totalCanary) / float64(totalReqs),
		FaultInjectionState: string(st),
		FaultRollbackReason: rbReason,
		SamplesToRollback:   samplesToRb,
		FinalCanarySharePct: finalPct,
	}

	if err := os.MkdirAll("artifacts", 0o755); err != nil {
		panic(err)
	}
	raw, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		panic(err)
	}
	outPath := filepath.Join("artifacts", "benchmark_results.json")
	if err := os.WriteFile(outPath, raw, 0o644); err != nil {
		panic(err)
	}
	fmt.Println(string(raw))
}
