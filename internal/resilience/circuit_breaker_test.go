package resilience

import (
	"sync"
	"testing"
	"time"
)

func newTestCircuitBreaker(threshold int, recovery time.Duration) (*CircuitBreaker, *time.Time) {
	now := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	cb := NewCircuitBreaker("test-upstream", CircuitBreakerConfig{
		FailureThreshold: threshold,
		RecoveryTimeout:  recovery,
	})
	cb.now = func() time.Time { return now }
	return cb, &now
}

func failOnce(t *testing.T, cb *CircuitBreaker) {
	t.Helper()
	permit, ok := cb.Acquire()
	if !ok {
		t.Fatal("expected to acquire permit")
	}
	cb.RecordFailure(permit)
}

func openCircuit(t *testing.T, cb *CircuitBreaker) {
	t.Helper()
	for i := 0; i < cb.failureThreshold; i++ {
		failOnce(t, cb)
	}
	if got := cb.State(); got != StateOpen {
		t.Fatalf("state = %s, want OPEN", got)
	}
}

func TestCircuitOpensAtFailureThreshold(t *testing.T) {
	cb, _ := newTestCircuitBreaker(3, time.Second)

	failOnce(t, cb)
	failOnce(t, cb)
	if got := cb.State(); got != StateClosed {
		t.Fatalf("state before threshold = %s, want CLOSED", got)
	}

	failOnce(t, cb)
	if got := cb.State(); got != StateOpen {
		t.Fatalf("state = %s, want OPEN", got)
	}
	if got := cb.ConsecutiveFailures(); got != 3 {
		t.Fatalf("failures = %d, want 3", got)
	}
}

func TestOpenCircuitDeniesRequestsUntilRecoveryTimeout(t *testing.T) {
	cb, now := newTestCircuitBreaker(1, 10*time.Second)
	openCircuit(t, cb)

	if permit, ok := cb.Acquire(); ok || permit != nil {
		t.Fatal("expected OPEN circuit to deny request")
	}

	*now = now.Add(10 * time.Second)
	permit, ok := cb.Acquire()
	if !ok || permit == nil {
		t.Fatal("expected recovery probe permit after timeout")
	}
	if got := cb.State(); got != StateHalfOpen {
		t.Fatalf("state = %s, want HALF-OPEN", got)
	}
}

func TestHalfOpenAllowsOnlyOneConcurrentProbe(t *testing.T) {
	cb, now := newTestCircuitBreaker(1, time.Second)
	openCircuit(t, cb)
	*now = now.Add(time.Second)

	const contenders = 100
	var wg sync.WaitGroup
	var mu sync.Mutex
	allowed := 0
	var probe *Permit
	wg.Add(contenders)
	for i := 0; i < contenders; i++ {
		go func() {
			defer wg.Done()
			if permit, ok := cb.Acquire(); ok {
				mu.Lock()
				allowed++
				probe = permit
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if allowed != 1 {
		t.Fatalf("concurrent probes allowed = %d, want exactly 1", allowed)
	}
	cb.Abandon(probe)
}

func TestSuccessfulHalfOpenProbeClosesCircuit(t *testing.T) {
	cb, now := newTestCircuitBreaker(2, time.Second)
	openCircuit(t, cb)
	*now = now.Add(time.Second)

	probe, ok := cb.Acquire()
	if !ok {
		t.Fatal("expected recovery probe")
	}
	cb.RecordSuccess(probe)

	if got := cb.State(); got != StateClosed {
		t.Fatalf("state = %s, want CLOSED", got)
	}
	if got := cb.ConsecutiveFailures(); got != 0 {
		t.Fatalf("failures = %d, want 0", got)
	}
}

func TestFailedHalfOpenProbeReopensCircuitAndRestartsTimeout(t *testing.T) {
	cb, now := newTestCircuitBreaker(1, 5*time.Second)
	openCircuit(t, cb)
	*now = now.Add(5 * time.Second)

	probe, ok := cb.Acquire()
	if !ok {
		t.Fatal("expected recovery probe")
	}
	cb.RecordFailure(probe)

	if got := cb.State(); got != StateOpen {
		t.Fatalf("state = %s, want OPEN", got)
	}
	if permit, ok := cb.Acquire(); ok || permit != nil {
		t.Fatal("expected circuit to deny request after failed probe")
	}

	*now = now.Add(5 * time.Second)
	if _, ok := cb.Acquire(); !ok {
		t.Fatal("expected another probe after the restarted recovery timeout")
	}
}

func TestSuccessResetsConsecutiveFailures(t *testing.T) {
	cb, _ := newTestCircuitBreaker(3, time.Second)
	failOnce(t, cb)
	failOnce(t, cb)

	permit, ok := cb.Acquire()
	if !ok {
		t.Fatal("expected permit")
	}
	cb.RecordSuccess(permit)

	if got := cb.ConsecutiveFailures(); got != 0 {
		t.Fatalf("failures = %d, want 0", got)
	}
	failOnce(t, cb)
	if got := cb.State(); got != StateClosed {
		t.Fatalf("state = %s, want CLOSED", got)
	}
}

func TestAbandonReleasesHalfOpenProbeWithoutCountingFailure(t *testing.T) {
	cb, now := newTestCircuitBreaker(1, time.Second)
	openCircuit(t, cb)
	*now = now.Add(time.Second)

	probe, ok := cb.Acquire()
	if !ok {
		t.Fatal("expected probe permit")
	}
	cb.Abandon(probe)

	nextProbe, ok := cb.Acquire()
	if !ok || nextProbe == nil {
		t.Fatal("expected another probe after abandoned probe")
	}
	if got := cb.State(); got != StateHalfOpen {
		t.Fatalf("state = %s, want HALF-OPEN", got)
	}
}

func TestStaleRequestOutcomeCannotCloseOpenedCircuit(t *testing.T) {
	cb, _ := newTestCircuitBreaker(2, time.Second)
	p1, _ := cb.Acquire()
	p2, _ := cb.Acquire()
	stale, _ := cb.Acquire()

	cb.RecordFailure(p1)
	cb.RecordFailure(p2) // Opens the circuit and changes its generation.
	cb.RecordSuccess(stale)

	if got := cb.State(); got != StateOpen {
		t.Fatalf("stale success changed state to %s, want OPEN", got)
	}
}

func TestPermitOutcomeIsRecordedOnlyOnce(t *testing.T) {
	cb, _ := newTestCircuitBreaker(2, time.Second)
	permit, ok := cb.Acquire()
	if !ok {
		t.Fatal("expected permit")
	}

	cb.RecordFailure(permit)
	cb.RecordFailure(permit)
	if got := cb.ConsecutiveFailures(); got != 1 {
		t.Fatalf("failures = %d, want 1", got)
	}
}
