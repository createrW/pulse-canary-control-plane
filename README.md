# Pulse Canary Control Plane (Extension on `podinfo`)

[![Go Tests](https://img.shields.io/badge/go_test-4_passing-047857?style=flat-square)](./pkg/canary/controller_test.go)
[![Upstream Base](https://img.shields.io/badge/Built_on-stefanprodan%2Fpodinfo-1D4ED8?style=flat-square)](https://github.com/stefanprodan/podinfo)

Automated **Canary Traffic-Splitter, Multi-Window Burn-Rate & Offline/Online Metric-Drift Rollback Controller** built on [`stefanprodan/podinfo`](https://github.com/stefanprodan/podinfo) (Apache-2.0).

> **Attribution**: Preserves the upstream Go microservice foundation of `stefanprodan/podinfo` while adding [`pkg/canary/`](./pkg/canary/) and [`cmd/canarybench/`](./cmd/canarybench/) for ML/inference release governance.

---

## Architecture

```mermaid
flowchart LR
    REQ["Incoming Request Key"] -->|"FNV-1a % 100"| SPLIT["Deterministic Splitter\n(5% -> 20% -> 50% -> 100%)"]
    SPLIT -->|"X-Model-Version\nX-Canary-Cohort"| OBS["Dual Ring Windows\n(Short=50, Long=250)"]
    OBS -->|"Fast/Slow Error Burn-Rate\nP99 Ratio & Offline Drift"| GUARD{"SLO Guard"}
    GUARD -->|"Healthy"| PROM["Advance Stage"]
    GUARD -->|"Breach"| RB["Atomic Rollback -> 0%\n+ Audit Trail"]
```

---

## Measured Benchmark (16 Concurrent Workers, 100,000 Requests)

Reproduced via `go run ./cmd/canarybench` (artifact: [`artifacts/benchmark_results.json`](./artifacts/benchmark_results.json)):

| Metric | Measured Value |
| :--- | :---: |
| **Concurrent Routing + Telemetry Throughput** | **`1,085,536 req/sec`** (16 goroutines) |
| **Route Decision Latency (`p50` / `p99`)** | **`140 ns`** / **`3,043 ns`** |
| **20% Target Split Accuracy (100k Requests)** | **`20.011%`** |
| **Fault-Injection Auto-Rollback** | **`rolled_back` (`0%` canary)** in **40 samples** (`p99 latency ratio 3.50x > 2.00x`) |

---

## Quickstart & Verification

```bash
go test -v ./pkg/canary/...          # Add -race when gcc/cgo is available (CI runs -race)
go run ./cmd/canarybench
```
