package client

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"
)

// BreakerState mirrors Resilience4j circuit breaker states.
type BreakerState string

const (
	StateClosed   BreakerState = "closed"
	StateOpen     BreakerState = "open"
	StateHalfOpen BreakerState = "half_open"
)

var (
	// ErrCircuitOpen is returned immediately when the breaker is open or half-open capacity is full.
	ErrCircuitOpen = errors.New("circuit breaker is open")
)

// CircuitBreakerConfig mirrors resilience4j.circuitbreaker.instances.* settings.
type CircuitBreakerConfig struct {
	Name                   string
	SlidingWindowSize      int
	MinimumNumberOfCalls   int
	FailureRateThreshold   float64 // 0..100
	SlowCallDuration       time.Duration
	SlowCallRateThreshold  float64 // 0..100
	WaitDurationInOpen     time.Duration
	PermittedHalfOpenCalls int
	IgnoreError            func(error) bool
	Now                    func() time.Time
	OnStateChange          func(name string, state BreakerState)
}

type callOutcome struct {
	failed bool
	slow   bool
}

// CircuitBreaker implements a count-based sliding-window circuit breaker matching Resilience4j.
type CircuitBreaker struct {
	cfg CircuitBreakerConfig

	mu              sync.Mutex
	state           BreakerState
	window          []callOutcome
	writeIdx        int
	count           int
	openedAt        time.Time
	halfOpenInFly   int
	halfOpenDone    int
	halfOpenFailure int
	halfOpenSlow    int
}

func NewCircuitBreaker(cfg CircuitBreakerConfig) *CircuitBreaker {
	if cfg.SlidingWindowSize <= 0 {
		cfg.SlidingWindowSize = 20
	}
	if cfg.MinimumNumberOfCalls <= 0 {
		cfg.MinimumNumberOfCalls = 10
	}
	if cfg.FailureRateThreshold <= 0 {
		cfg.FailureRateThreshold = 50
	}
	if cfg.SlowCallDuration <= 0 {
		cfg.SlowCallDuration = 2 * time.Second
	}
	if cfg.SlowCallRateThreshold <= 0 {
		cfg.SlowCallRateThreshold = 60
	}
	if cfg.WaitDurationInOpen <= 0 {
		cfg.WaitDurationInOpen = 10 * time.Second
	}
	if cfg.PermittedHalfOpenCalls <= 0 {
		cfg.PermittedHalfOpenCalls = 3
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	cb := &CircuitBreaker{
		cfg:    cfg,
		state:  StateClosed,
		window: make([]callOutcome, cfg.SlidingWindowSize),
	}
	if cfg.OnStateChange != nil {
		cfg.OnStateChange(cfg.Name, StateClosed)
	}
	return cb
}

// Name returns the breaker instance name.
func (cb *CircuitBreaker) Name() string { return cb.cfg.Name }

// State returns the current breaker state, applying automatic open -> half_open transition when elapsed.
func (cb *CircuitBreaker) State() BreakerState {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.maybeTransitionToHalfOpen(cb.cfg.Now())
	return cb.state
}

// HealthSnapshot returns a summary suitable for /actuator/health.
func (cb *CircuitBreaker) HealthSnapshot() map[string]any {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.maybeTransitionToHalfOpen(cb.cfg.Now())
	failRate, slowRate := cb.ratesLocked()
	return map[string]any{
		"status":  stateToHealth(cb.state),
		"state":   string(cb.state),
		"calls":   cb.count,
		"failPct": failRate,
		"slowPct": slowRate,
	}
}

func stateToHealth(s BreakerState) string {
	switch s {
	case StateClosed:
		return "UP"
	case StateHalfOpen:
		return "UNKNOWN"
	default:
		return "DOWN"
	}
}

func (cb *CircuitBreaker) maybeTransitionToHalfOpen(now time.Time) {
	if cb.state == StateOpen && !cb.openedAt.IsZero() && now.Sub(cb.openedAt) >= cb.cfg.WaitDurationInOpen {
		cb.setStateLocked(StateHalfOpen)
		cb.halfOpenInFly = 0
		cb.halfOpenDone = 0
		cb.halfOpenFailure = 0
		cb.halfOpenSlow = 0
	}
}

func (cb *CircuitBreaker) setStateLocked(next BreakerState) {
	if cb.state == next {
		return
	}
	cb.state = next
	if cb.cfg.OnStateChange != nil {
		cb.cfg.OnStateChange(cb.cfg.Name, next)
	}
}

func (cb *CircuitBreaker) acquire() (BreakerState, error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.maybeTransitionToHalfOpen(cb.cfg.Now())

	switch cb.state {
	case StateOpen:
		return StateOpen, ErrCircuitOpen
	case StateHalfOpen:
		if cb.halfOpenInFly+cb.halfOpenDone >= cb.cfg.PermittedHalfOpenCalls {
			return StateHalfOpen, ErrCircuitOpen
		}
		cb.halfOpenInFly++
		return StateHalfOpen, nil
	default:
		return StateClosed, nil
	}
}

func (cb *CircuitBreaker) record(acquiredState BreakerState, err error, dur time.Duration) {
	ignored := err != nil && cb.cfg.IgnoreError != nil && cb.cfg.IgnoreError(err)
	failed := err != nil && !ignored
	slow := !ignored && dur >= cb.cfg.SlowCallDuration

	cb.mu.Lock()
	defer cb.mu.Unlock()

	if ignored {
		if acquiredState == StateHalfOpen && cb.halfOpenInFly > 0 {
			cb.halfOpenInFly--
		}
		return
	}

	if acquiredState == StateHalfOpen {
		if cb.halfOpenInFly > 0 {
			cb.halfOpenInFly--
		}
		if cb.state != StateHalfOpen {
			return
		}
		cb.halfOpenDone++
		if failed {
			cb.halfOpenFailure++
		}
		if slow {
			cb.halfOpenSlow++
		}
		if cb.halfOpenDone >= cb.cfg.PermittedHalfOpenCalls {
			failRate := float64(cb.halfOpenFailure) * 100.0 / float64(cb.halfOpenDone)
			slowRate := float64(cb.halfOpenSlow) * 100.0 / float64(cb.halfOpenDone)
			if failRate >= cb.cfg.FailureRateThreshold || slowRate >= cb.cfg.SlowCallRateThreshold {
				cb.openedAt = cb.cfg.Now()
				cb.setStateLocked(StateOpen)
			} else {
				cb.resetWindowLocked()
				cb.setStateLocked(StateClosed)
			}
		}
		return
	}

	if cb.state != StateClosed {
		return
	}
	cb.window[cb.writeIdx] = callOutcome{failed: failed, slow: slow}
	cb.writeIdx = (cb.writeIdx + 1) % cb.cfg.SlidingWindowSize
	if cb.count < cb.cfg.SlidingWindowSize {
		cb.count++
	}
	if cb.count >= cb.cfg.MinimumNumberOfCalls {
		failRate, slowRate := cb.ratesLocked()
		if failRate >= cb.cfg.FailureRateThreshold || slowRate >= cb.cfg.SlowCallRateThreshold {
			cb.openedAt = cb.cfg.Now()
			cb.setStateLocked(StateOpen)
		}
	}
}

func (cb *CircuitBreaker) resetWindowLocked() {
	for i := range cb.window {
		cb.window[i] = callOutcome{}
	}
	cb.writeIdx = 0
	cb.count = 0
}

func (cb *CircuitBreaker) ratesLocked() (float64, float64) {
	if cb.count == 0 {
		return 0, 0
	}
	var fails, slows int
	for i := 0; i < cb.count; i++ {
		if cb.window[i].failed {
			fails++
		}
		if cb.window[i].slow {
			slows++
		}
	}
	return float64(fails) * 100.0 / float64(cb.count), float64(slows) * 100.0 / float64(cb.count)
}

// Execute wraps fn with circuit breaker accounting.
func (cb *CircuitBreaker) Execute(fn func() error) error {
	st, err := cb.acquire()
	if err != nil {
		return err
	}
	start := cb.cfg.Now()
	callErr := fn()
	dur := cb.cfg.Now().Sub(start)
	cb.record(st, callErr, dur)
	return callErr
}

// RetryConfig mirrors resilience4j.retry.instances.* settings.
type RetryConfig struct {
	MaxAttempts int
	BaseWait    time.Duration
	Multiplier  float64
	Jitter      float64 // 0.0..1.0 (randomized wait factor)
	IgnoreError func(error) bool
}

// Retry executes fn up to cfg.MaxAttempts times with exponential backoff and optional jitter.
func Retry(ctx context.Context, cfg RetryConfig, fn func() error) error {
	maxAttempts := cfg.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	mult := cfg.Multiplier
	if mult <= 0 {
		mult = 1.0
	}

	wait := cfg.BaseWait
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		lastErr = fn()
		if lastErr == nil {
			return nil
		}
		if cfg.IgnoreError != nil && cfg.IgnoreError(lastErr) {
			return lastErr
		}
		if attempt == maxAttempts {
			break
		}
		sleepDur := wait
		if cfg.Jitter > 0 && sleepDur > 0 {
			factor := 1.0 + (rand.Float64()*2.0-1.0)*cfg.Jitter
			sleepDur = time.Duration(float64(sleepDur) * factor)
			if sleepDur < 0 {
				sleepDur = 0
			}
		}
		if sleepDur > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(sleepDur):
			}
		}
		wait = time.Duration(float64(wait) * mult)
	}
	return lastErr
}

// ExecuteWithBreakerAndRetry enforces the strict aspect order:
// CircuitBreaker(Retry(fn)) — breaker outer, retry inner.
func ExecuteWithBreakerAndRetry(ctx context.Context, cb *CircuitBreaker, rcfg RetryConfig, fn func() error) error {
	if cb == nil {
		return Retry(ctx, rcfg, fn)
	}
	return cb.Execute(func() error {
		return Retry(ctx, rcfg, fn)
	})
}
