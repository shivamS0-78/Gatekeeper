package resilience

import (
	"log"
	"sync"
	"time"
)

type State uint8

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "CLOSED"
	case StateOpen:
		return "OPEN"
	case StateHalfOpen:
		return "HALF-OPEN"
	default:
		return "UNKNOWN"
	}
}

type CircuitBreakerConfig struct {
	FailureThreshold int
	RecoveryTimeout  time.Duration
}

// CircuitBreaker protects a single upstream from repeated failing requests.
// It is local to one Gatekeeper process; it does not share state across instances.
type CircuitBreaker struct {
	mu sync.Mutex

	name             string
	state            State
	consecutiveFails int
	failureThreshold int
	recoveryTimeout  time.Duration
	openedAt         time.Time
	probeInFlight    bool

	// generation invalidates outcomes from requests started in an older state.
	generation uint64
	now        func() time.Time
}

// Permit represents permission for one request to use this upstream.
// Call exactly one of RecordSuccess, RecordFailure, or Abandon for each permit.
type Permit struct {
	breaker    *CircuitBreaker
	generation uint64
	probe      bool
	once       sync.Once
}

// NewCircuitBreaker creates a circuit breaker for one upstream. Invalid or
// omitted settings are replaced with conservative defaults.
func NewCircuitBreaker(name string, cfg CircuitBreakerConfig) *CircuitBreaker {
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = 3
	}
	if cfg.RecoveryTimeout <= 0 {
		cfg.RecoveryTimeout = 10 * time.Second
	}
	if name == "" {
		name = "unknown-upstream"
	}

	return &CircuitBreaker{
		name:             name,
		state:            StateClosed,
		failureThreshold: cfg.FailureThreshold,
		recoveryTimeout:  cfg.RecoveryTimeout,
		now:              time.Now,
	}
}

// Acquire reports whether a request may use the upstream and returns a permit
// that must later be completed with RecordSuccess, RecordFailure, or Abandon.
// When recovery time expires, exactly one caller can acquire the half-open probe.
func (cb *CircuitBreaker) Acquire() (*Permit, bool) {
	cb.mu.Lock()
	now := cb.now()
	var permit *Permit
	var transitioned bool
	var from, to State
	var failures int

	switch cb.state {
	case StateClosed:
		permit = &Permit{breaker: cb, generation: cb.generation}
		cb.mu.Unlock()
		return permit, true

	case StateOpen:
		if now.Sub(cb.openedAt) < cb.recoveryTimeout {
			cb.mu.Unlock()
			return nil, false
		}

		from, to = cb.state, StateHalfOpen
		cb.state = StateHalfOpen
		cb.generation++
		cb.probeInFlight = true
		transitioned = true
		permit = &Permit{
			breaker:    cb,
			generation: cb.generation,
			probe:      true,
		}

	case StateHalfOpen:
		if cb.probeInFlight {
			cb.mu.Unlock()
			return nil, false
		}
		cb.probeInFlight = true
		permit = &Permit{
			breaker:    cb,
			generation: cb.generation,
			probe:      true,
		}
	}

	failures = cb.consecutiveFails
	cb.mu.Unlock()

	if transitioned {
		cb.logTransition(from, to, failures)
	}
	return permit, permit != nil
}

// RecordSuccess records a successful upstream response. A success in CLOSED
// resets the consecutive-failure count; a successful HALF-OPEN probe closes
// the circuit. Outcomes from stale permits are ignored.
func (cb *CircuitBreaker) RecordSuccess(p *Permit) {
	cb.finish(p, outcomeSuccess)
}

// RecordFailure records an upstream failure. Reaching the configured threshold
// opens a CLOSED circuit; any failed HALF-OPEN probe reopens it.
func (cb *CircuitBreaker) RecordFailure(p *Permit) {
	cb.finish(p, outcomeFailure)
}

// Abandon releases a HALF-OPEN probe without counting a failure. Use this when
// the client cancels the request before an upstream outcome can be determined.
func (cb *CircuitBreaker) Abandon(p *Permit) {
	cb.finish(p, outcomeAbandoned)
}

type outcome uint8

const (
	outcomeSuccess outcome = iota
	outcomeFailure
	outcomeAbandoned
)

func (cb *CircuitBreaker) finish(p *Permit, result outcome) {
	if p == nil || p.breaker != cb {
		return
	}

	p.once.Do(func() {
		cb.mu.Lock()
		if p.generation != cb.generation {
			cb.mu.Unlock()
			return
		}

		var transitioned bool
		var from, to State

		switch cb.state {
		case StateClosed:
			if p.probe {
				cb.mu.Unlock()
				return
			}
			switch result {
			case outcomeSuccess:
				cb.consecutiveFails = 0
			case outcomeFailure:
				cb.consecutiveFails++
				if cb.consecutiveFails >= cb.failureThreshold {
					from, to = cb.state, StateOpen
					cb.state = StateOpen
					cb.openedAt = cb.now()
					cb.probeInFlight = false
					cb.generation++
					transitioned = true
				}
			}

		case StateHalfOpen:
			if !p.probe || !cb.probeInFlight {
				cb.mu.Unlock()
				return
			}
			switch result {
			case outcomeSuccess:
				from, to = cb.state, StateClosed
				cb.state = StateClosed
				cb.consecutiveFails = 0
				cb.openedAt = time.Time{}
				cb.probeInFlight = false
				cb.generation++
				transitioned = true
			case outcomeFailure:
				from, to = cb.state, StateOpen
				cb.state = StateOpen
				cb.consecutiveFails++
				cb.openedAt = cb.now()
				cb.probeInFlight = false
				cb.generation++
				transitioned = true
			case outcomeAbandoned:
				cb.probeInFlight = false
			}
		}

		failures := cb.consecutiveFails
		cb.mu.Unlock()

		if transitioned {
			cb.logTransition(from, to, failures)
		}
	})
}

// State returns the current state. An OPEN circuit changes to HALF-OPEN when
// a request calls Acquire after the recovery timeout has elapsed.
func (cb *CircuitBreaker) State() State {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state
}

// ConsecutiveFailures returns the current consecutive-failure count.
func (cb *CircuitBreaker) ConsecutiveFailures() int {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.consecutiveFails
}

func (cb *CircuitBreaker) logTransition(from, to State, failures int) {
	log.Printf("[CB] upstream=%s state=%s->%s failures=%d", cb.name, from, to, failures)
}
