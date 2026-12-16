package canary

import (
	"fmt"
	"hash/fnv"
	"math"
	"net/http"
	"sort"
	"sync"
	"time"
)

// RolloutState represents the lifecycle state of a canary release.
type RolloutState string

const (
	StateStable     RolloutState = "stable"
	StateCanary     RolloutState = "canary"
	StatePromoted   RolloutState = "promoted"
	StateRolledBack RolloutState = "rolled_back"
)

// Policy configures multi-window error-budget burn-rate, latency, and offline/online parity thresholds.
type Policy struct {
	Stages                []int
	ExpectedOfflineRate   float64 // Offline benchmark positive/acceptance rate in [0, 1]
	MaxParityDrift        float64 // Max allowed |online_rate - expected_offline_rate|
	ErrorBudgetTarget     float64 // e.g., 0.01 for 99% SLO
	FastBurnRateThreshold float64 // Short window burn rate multiplier (e.g., 14.4x)
	SlowBurnRateThreshold float64 // Long window burn rate multiplier (e.g., 6.0x)
	MaxP99LatencyRatio    float64 // Max allowed canary_p99 / baseline_p99
	ShortWindowSize       int
	LongWindowSize        int
	MinSamplesForGuard    int
}

// DefaultPolicy returns production-grade defaults inspired by multi-window SRE burn-rate alerts.
func DefaultPolicy() Policy {
	return Policy{
		Stages:                []int{5, 20, 50, 100},
		ExpectedOfflineRate:   0.88,
		MaxParityDrift:        0.12,
		ErrorBudgetTarget:     0.01,
		FastBurnRateThreshold: 14.4,
		SlowBurnRateThreshold: 6.0,
		MaxP99LatencyRatio:    2.0,
		ShortWindowSize:       50,
		LongWindowSize:        250,
		MinSamplesForGuard:    40,
	}
}

// Observation records a single request outcome from either baseline or canary cohort.
type Observation struct {
	Cohort    string
	LatencyNs int64
	IsError   bool
	Positive  bool // Domain prediction/decision outcome for online-vs-offline parity tracking
}

// AuditEvent logs every stage transition or automated rollback.
type AuditEvent struct {
	Timestamp time.Time
	FromState RolloutState
	ToState   RolloutState
	CanaryPct int
	Reason    string
}

// RouteDecision holds deterministic routing metadata attached to response headers.
type RouteDecision struct {
	Cohort       string
	ModelVersion string
	CanaryPct    int
	State        RolloutState
}

type ringWindow struct {
	cap      int
	idx      int
	count    int
	errors   int
	positive int
	latNs    []int64
	errRing  []bool
	posRing  []bool
}

func newRingWindow(capacity int) *ringWindow {
	if capacity <= 0 {
		capacity = 50
	}
	return &ringWindow{
		cap:     capacity,
		latNs:   make([]int64, capacity),
		errRing: make([]bool, capacity),
		posRing: make([]bool, capacity),
	}
}

func (w *ringWindow) add(latNs int64, isErr, positive bool) {
	if w.count == w.cap {
		if w.errRing[w.idx] {
			w.errors--
		}
		if w.posRing[w.idx] {
			w.positive--
		}
	} else {
		w.count++
	}
	w.latNs[w.idx] = latNs
	w.errRing[w.idx] = isErr
	w.posRing[w.idx] = positive
	if isErr {
		w.errors++
	}
	if positive {
		w.positive++
	}
	w.idx = (w.idx + 1) % w.cap
}

func (w *ringWindow) summary() (count int, errRate float64, posRate float64, p99Ns int64) {
	if w.count == 0 {
		return 0, 0, 0, 0
	}
	errRate = float64(w.errors) / float64(w.count)
	posRate = float64(w.positive) / float64(w.count)
	copied := make([]int64, w.count)
	copy(copied, w.latNs[:w.count])
	sort.Slice(copied, func(i, j int) bool { return copied[i] < copied[j] })
	p99Idx := int(math.Ceil(0.99*float64(w.count))) - 1
	if p99Idx < 0 {
		p99Idx = 0
	}
	if p99Idx >= len(copied) {
		p99Idx = len(copied) - 1
	}
	return w.count, errRate, posRate, copied[p99Idx]
}

// Controller manages deterministic FNV-1a canary traffic splitting, dual-window burn-rate
// evaluation, offline/online parity drift checks, and atomic rollback.
type Controller struct {
	mu              sync.RWMutex
	policy          Policy
	baselineVersion string
	canaryVersion   string
	state           RolloutState
	stageIdx        int
	canaryPct       int
	baseWindow      *ringWindow
	canaryShort     *ringWindow
	canaryLong      *ringWindow
	auditLog        []AuditEvent
	rollbackAt      time.Time
}

// NewController creates a canary controller initialized at stage 0 (e.g., 5%).
func NewController(baselineVer, canaryVer string, policy Policy) *Controller {
	if len(policy.Stages) == 0 {
		policy.Stages = []int{5, 20, 50, 100}
	}
	initialPct := policy.Stages[0]
	c := &Controller{
		policy:          policy,
		baselineVersion: baselineVer,
		canaryVersion:   canaryVer,
		state:           StateCanary,
		stageIdx:        0,
		canaryPct:       initialPct,
		baseWindow:      newRingWindow(policy.LongWindowSize),
		canaryShort:     newRingWindow(policy.ShortWindowSize),
		canaryLong:      newRingWindow(policy.LongWindowSize),
	}
	c.auditLog = append(c.auditLog, AuditEvent{
		Timestamp: time.Now().UTC(),
		FromState: StateStable,
		ToState:   StateCanary,
		CanaryPct: initialPct,
		Reason:    fmt.Sprintf("initialized canary %s at %d%%", canaryVer, initialPct),
	})
	return c
}

// Route deterministically assigns a request key to baseline or canary via FNV-1a hashing.
func (c *Controller) Route(requestKey string) RouteDecision {
	c.mu.RLock()
	defer c.mu.RUnlock()

	if c.state == StateRolledBack || c.state == StateStable || c.canaryPct <= 0 {
		return RouteDecision{
			Cohort:       "baseline",
			ModelVersion: c.baselineVersion,
			CanaryPct:    0,
			State:        c.state,
		}
	}
	if c.state == StatePromoted || c.canaryPct >= 100 {
		return RouteDecision{
			Cohort:       "canary",
			ModelVersion: c.canaryVersion,
			CanaryPct:    100,
			State:        c.state,
		}
	}

	h := fnv.New32a()
	_, _ = h.Write([]byte(requestKey))
	bucket := int(h.Sum32() % 100)
	if bucket < c.canaryPct {
		return RouteDecision{
			Cohort:       "canary",
			ModelVersion: c.canaryVersion,
			CanaryPct:    c.canaryPct,
			State:        c.state,
		}
	}
	return RouteDecision{
		Cohort:       "baseline",
		ModelVersion: c.baselineVersion,
		CanaryPct:    c.canaryPct,
		State:        c.state,
	}
}

// AnnotateHeaders writes deterministic version and cohort headers for per-request trace debugging.
func (d RouteDecision) AnnotateHeaders(h http.Header) {
	h.Set("X-Model-Version", d.ModelVersion)
	h.Set("X-Canary-Cohort", d.Cohort)
	h.Set("X-Canary-Pct", fmt.Sprintf("%d", d.CanaryPct))
}

// Record ingests an observation and immediately triggers atomic rollback if SLO burn-rate,
// tail latency ratio, or offline/online parity drift exceeds policy limits.
func (c *Controller) Record(obs Observation) (rolledBack bool, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if obs.Cohort == "baseline" {
		c.baseWindow.add(obs.LatencyNs, obs.IsError, obs.Positive)
		return false, ""
	}

	c.canaryShort.add(obs.LatencyNs, obs.IsError, obs.Positive)
	c.canaryLong.add(obs.LatencyNs, obs.IsError, obs.Positive)

	if c.state != StateCanary {
		return c.state == StateRolledBack, ""
	}

	shortCnt, shortErr, shortPos, shortP99 := c.canaryShort.summary()
	longCnt, longErr, _, _ := c.canaryLong.summary()
	baseCnt, _, _, baseP99 := c.baseWindow.summary()

	if shortCnt < c.policy.MinSamplesForGuard {
		return false, ""
	}

	target := math.Max(c.policy.ErrorBudgetTarget, 1e-6)
	fastBurn := shortErr / target
	slowBurn := longErr / target

	if fastBurn > c.policy.FastBurnRateThreshold {
		msg := fmt.Sprintf("fast-window burn rate %.2fx > %.2fx", fastBurn, c.policy.FastBurnRateThreshold)
		c.triggerRollbackLocked(msg)
		return true, msg
	}
	if longCnt >= c.policy.MinSamplesForGuard*2 && slowBurn > c.policy.SlowBurnRateThreshold {
		msg := fmt.Sprintf("slow-window burn rate %.2fx > %.2fx", slowBurn, c.policy.SlowBurnRateThreshold)
		c.triggerRollbackLocked(msg)
		return true, msg
	}
	if baseCnt >= c.policy.MinSamplesForGuard && baseP99 > 0 {
		latRatio := float64(shortP99) / float64(baseP99)
		if latRatio > c.policy.MaxP99LatencyRatio {
			msg := fmt.Sprintf("p99 latency ratio %.2fx > %.2fx", latRatio, c.policy.MaxP99LatencyRatio)
			c.triggerRollbackLocked(msg)
			return true, msg
		}
	}
	drift := math.Abs(shortPos - c.policy.ExpectedOfflineRate)
	if drift > c.policy.MaxParityDrift {
		msg := fmt.Sprintf("offline/online parity drift %.3f > %.3f (online=%.3f, offline=%.3f)",
			drift, c.policy.MaxParityDrift, shortPos, c.policy.ExpectedOfflineRate)
		c.triggerRollbackLocked(msg)
		return true, msg
	}
	return false, ""
}

func (c *Controller) triggerRollbackLocked(reason string) {
	prev := c.state
	c.state = StateRolledBack
	c.canaryPct = 0
	c.rollbackAt = time.Now().UTC()
	c.auditLog = append(c.auditLog, AuditEvent{
		Timestamp: c.rollbackAt,
		FromState: prev,
		ToState:   StateRolledBack,
		CanaryPct: 0,
		Reason:    reason,
	})
}

// AdvanceStage steps the canary traffic percentage forward if the rollout is healthy.
func (c *Controller) AdvanceStage() (RolloutState, int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.state == StateRolledBack {
		return c.state, c.canaryPct, fmt.Errorf("cannot advance rolled-back canary %s", c.canaryVersion)
	}
	if c.stageIdx+1 >= len(c.policy.Stages) {
		c.state = StatePromoted
		c.canaryPct = 100
		return c.state, c.canaryPct, nil
	}
	c.stageIdx++
	c.canaryPct = c.policy.Stages[c.stageIdx]
	prev := c.state
	if c.canaryPct >= 100 {
		c.state = StatePromoted
	}
	c.auditLog = append(c.auditLog, AuditEvent{
		Timestamp: time.Now().UTC(),
		FromState: prev,
		ToState:   c.state,
		CanaryPct: c.canaryPct,
		Reason:    fmt.Sprintf("promoted to %d%%", c.canaryPct),
	})
	return c.state, c.canaryPct, nil
}

// Snapshot returns current rollout state, traffic share, and audit log copy.
func (c *Controller) Snapshot() (RolloutState, int, []AuditEvent) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	copied := make([]AuditEvent, len(c.auditLog))
	copy(copied, c.auditLog)
	return c.state, c.canaryPct, copied
}
