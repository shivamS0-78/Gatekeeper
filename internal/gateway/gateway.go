package gateway

import (
	"bytes"
	"context"
	"crypto/subtle"
	"errors"
	"io"
	"log"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"rate-limiter-api/internal/config"
	"rate-limiter-api/internal/proxy"
	"rate-limiter-api/internal/ratelimiter"
	"rate-limiter-api/internal/resilience"
)

const (
	defaultCircuitFailureThreshold = 3
	defaultCircuitRecoveryTimeout  = 10 * time.Second
	baseRetryBackoff               = 100 * time.Millisecond
	maxRetryBackoff                = 5 * time.Second
)

type Upstream struct {
	URL     string
	Healthy bool
	mu      sync.RWMutex
	breaker *resilience.CircuitBreaker
}

type Gateway struct {
	routes    []config.Route
	limiter   *ratelimiter.RateLimiter
	ruleCache *ratelimiter.RuleCache
	proxy     *proxy.ReverseProxy

	upstreams      map[string][]*Upstream
	nextUpstream   atomic.Uint64
	healthClient   *http.Client
	requestTimeout time.Duration
	authMu         sync.RWMutex
	apiKeys        map[string]string
}

func (u *Upstream) isHealthy() bool {
	u.mu.RLock()
	defer u.mu.RUnlock()
	return u.Healthy
}

func (u *Upstream) SetHealthy(healthy bool) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.Healthy = healthy
}

func (g *Gateway) checkUpstream(upstream *Upstream) {
	resp, err := g.healthClient.Get(upstream.URL + "/health")
	if err != nil {
		upstream.SetHealthy(false)
		return
	}
	defer resp.Body.Close()
	upstream.SetHealthy(resp.StatusCode >= 200 && resp.StatusCode < 300)
}

func (g *Gateway) checkAllUpstreams() {
	for _, upstreams := range g.upstreams {
		for _, upstream := range upstreams {
			g.checkUpstream(upstream)
		}
	}
}

func (g *Gateway) SetHealthCheckTimeout(timeout time.Duration) {
	if timeout > 0 {
		g.healthClient.Timeout = timeout
	}
}

func (g *Gateway) SetRequestTimeout(timeout time.Duration) {
	if timeout > 0 {
		g.requestTimeout = timeout
	}
}

func (g *Gateway) SetAPIKeys(keys map[string]string) {
	copied := make(map[string]string, len(keys))
	for k, v := range keys {
		copied[k] = v
	}
	g.authMu.Lock()
	g.apiKeys = copied
	g.authMu.Unlock()
}

func extractAPIKey(r *http.Request) (key string, fromAuthHeader bool) {
	if key = strings.TrimSpace(r.Header.Get("X-API-Key")); key != "" {
		return key, false
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) > 7 && strings.EqualFold(auth[:7], "Bearer ") {
		if token := strings.TrimSpace(auth[7:]); token != "" {
			return token, true
		}
	}
	return "", false
}

func (g *Gateway) authenticateRequest(r *http.Request) (string, bool) {
	token, _ := extractAPIKey(r)
	if token == "" {
		return "", false
	}

	g.authMu.RLock()
	defer g.authMu.RUnlock()

	var matchedClient string
	matched := false
	tokenBytes := []byte(token)
	for key, clientID := range g.apiKeys {
		if subtle.ConstantTimeCompare(tokenBytes, []byte(key)) == 1 {
			matchedClient = clientID
			matched = true
		}
	}
	return matchedClient, matched
}

func writeUnauthorized(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("WWW-Authenticate", "Bearer")
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
}

func (g *Gateway) StartHealthChecks(interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	go func() {
		defer ticker.Stop()
		for {
			g.checkAllUpstreams()
			<-ticker.C
		}
	}()
}

// selectUpstream chooses an upstream that passes both the active health check
// and its own circuit breaker, preferring upstreams not yet tried by this
// request. Acquiring a permit reserves any HALF-OPEN recovery probe, so callers
// must complete the permit with an outcome.
func (g *Gateway) selectUpstream(route *config.Route, tried map[*Upstream]bool) (*Upstream, *resilience.Permit) {
	upstreams := g.upstreams[route.Path]
	if len(upstreams) == 0 {
		return nil, nil
	}

	start := g.nextUpstream.Add(1) - 1
	for pass := 0; pass < 2; pass++ {
		if pass == 1 && len(tried) == 0 {
			break
		}
		for i := uint64(0); i < uint64(len(upstreams)); i++ {
			index := (start + i) % uint64(len(upstreams))
			upstream := upstreams[index]
			if pass == 0 && tried[upstream] {
				continue
			}
			if pass == 1 && !tried[upstream] {
				continue
			}
			if !upstream.isHealthy() {
				continue
			}

			permit, allowed := upstream.breaker.Acquire()
			if !allowed {
				continue
			}
			return upstream, permit
		}
	}
	return nil, nil
}

func New(routes []config.Route, limiter *ratelimiter.RateLimiter,
	ruleCache *ratelimiter.RuleCache, rp *proxy.ReverseProxy) *Gateway {

	upstreams := make(map[string][]*Upstream)
	breakerConfig := resilience.CircuitBreakerConfig{
		FailureThreshold: defaultCircuitFailureThreshold,
		RecoveryTimeout:  defaultCircuitRecoveryTimeout,
	}

	for _, route := range routes {
		for _, upstreamURL := range route.Upstreams {
			upstreams[route.Path] = append(
				upstreams[route.Path],
				&Upstream{
					URL:     upstreamURL,
					Healthy: true,
					breaker: resilience.NewCircuitBreaker(upstreamURL, breakerConfig),
				},
			)
		}
	}

	healthClient := &http.Client{Timeout: 2 * time.Second}
	return &Gateway{
		routes:       routes,
		limiter:      limiter,
		ruleCache:    ruleCache,
		proxy:        rp,
		upstreams:    upstreams,
		healthClient: healthClient,
	}
}

func (g *Gateway) MatchRoute(path string) (*config.Route, bool) {
	for i := range g.routes {
		route := &g.routes[i]
		if path == route.Path || strings.HasPrefix(path, route.Path+"/") {
			return route, true
		}
	}
	return nil, false
}

func apiHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusNotFound)
	_, _ = w.Write([]byte(`{"error": "no route matched"}`))
}

// ensureReplayableBody buffers a body only when multiple attempts may be made
// and no GetBody function is already available. It reads the original stream
// once and then supplies a fresh reader for every failover attempt.
func ensureReplayableBody(r *http.Request) error {
	if r.Body == nil || r.Body == http.NoBody ||
		(r.ContentLength == 0 && len(r.TransferEncoding) == 0) {
		r.Body = http.NoBody
		r.GetBody = func() (io.ReadCloser, error) { return http.NoBody, nil }
		return nil
	}
	if r.GetBody != nil {
		return nil
	}

	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	_ = r.Body.Close()

	// Keep a private copy so each attempt gets an independent reader.
	bodyBytes = append([]byte(nil), bodyBytes...)
	r.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(bodyBytes)), nil
	}

	firstBody, err := r.GetBody()
	if err != nil {
		return err
	}
	r.Body = firstBody
	return nil
}

func setAttemptBody(original, outgoing *http.Request) error {
	if original.Body == nil || original.Body == http.NoBody ||
		(original.ContentLength == 0 && len(original.TransferEncoding) == 0) {
		outgoing.Body = http.NoBody
		outgoing.GetBody = func() (io.ReadCloser, error) { return http.NoBody, nil }
		return nil
	}

	if original.GetBody == nil {
		// This path is expected only when the request will have one attempt.
		outgoing.Body = original.Body
		return nil
	}
	body, err := original.GetBody()
	if err != nil {
		return err
	}
	outgoing.Body = body
	outgoing.GetBody = original.GetBody
	return nil
}

func waitForRetry(ctx context.Context, failedAttempt int, base, max time.Duration) bool {
	if base <= 0 {
		base = baseRetryBackoff
	}
	if max <= 0 {
		max = maxRetryBackoff
	}
	if max < base {
		max = base
	}

	delay := base
	for i := 0; i < failedAttempt && delay < max; i++ {
		delay *= 2
	}
	if delay > max {
		delay = max
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func isRetryableStatus(status int, custom []int) bool {
	if len(custom) == 0 {
		return proxy.IsRetryableStatus(status)
	}
	for _, s := range custom {
		if status == s {
			return true
		}
	}
	return false
}

func (g *Gateway) proxyWithFailover(
	w http.ResponseWriter,
	r *http.Request,
	route *config.Route,
	trustedUserID string,
) {
	retries := route.Retries
	if retries < 0 {
		retries = 0
	}
	maxAttemptIndex := retries

	var tried map[*Upstream]bool
	if maxAttemptIndex > 0 {
		tried = make(map[*Upstream]bool, maxAttemptIndex+1)
		if err := ensureReplayableBody(r); err != nil {
			http.Error(w, "Unable to read request body", http.StatusBadRequest)
			return
		}
	}

	for attempt := 0; attempt <= maxAttemptIndex; attempt++ {
		if r.Context().Err() != nil {
			return
		}

		upstream, permit := g.selectUpstream(route, tried)
		if upstream == nil {
			http.Error(w, "No eligible upstream available", http.StatusServiceUnavailable)
			return
		}
		if tried != nil {
			tried[upstream] = true
		}

		target, err := url.Parse(upstream.URL)
		if err != nil || target.Scheme == "" || target.Host == "" {
			upstream.breaker.Abandon(permit)
			http.Error(w, "Invalid upstream", http.StatusBadGateway)
			return
		}

		stripPrefix := ""
		if route.StripPrefix {
			stripPrefix = route.Path
		}
		req := g.proxy.PrepareRequest(r, target, stripPrefix)
		if trustedUserID != "" {
			req.Header.Set("X-User-ID", trustedUserID)
			req.Header.Del("X-API-Key")
			if _, fromAuthHeader := extractAPIKey(r); fromAuthHeader {
				req.Header.Del("Authorization")
			}
		}
		if err := setAttemptBody(r, req); err != nil {
			upstream.breaker.Abandon(permit)
			http.Error(w, "Unable to replay request body", http.StatusBadRequest)
			return
		}

		reqTimeout := route.Timeout
		if reqTimeout <= 0 {
			reqTimeout = g.requestTimeout
		}

		attemptCtx, cancelAttempt := context.WithCancel(req.Context())
		req = req.WithContext(attemptCtx)
		var timedOut atomic.Bool
		var reqTimer *time.Timer
		if reqTimeout > 0 {
			reqTimer = time.AfterFunc(reqTimeout, func() {
				timedOut.Store(true)
				cancelAttempt()
			})
		}

		resp, err := g.proxy.Do(req)
		if err != nil {
			if reqTimer != nil {
				reqTimer.Stop()
			}
			cancelAttempt()
			// A cancelled client request is not evidence that the upstream failed.
			if r.Context().Err() != nil {
				upstream.breaker.Abandon(permit)
				return
			}

			upstream.breaker.RecordFailure(permit)
			if attempt == maxAttemptIndex {
				var netErr net.Error
				if timedOut.Load() || (errors.As(err, &netErr) && netErr.Timeout()) || errors.Is(err, context.DeadlineExceeded) {
					http.Error(w, "Gateway Timeout", http.StatusGatewayTimeout)
				} else {
					http.Error(w, "Bad Gateway", http.StatusBadGateway)
				}
				return
			}
			if !waitForRetry(r.Context(), attempt, route.RetryBackoff, route.MaxRetryBackoff) {
				return
			}
			continue
		}

		if isRetryableStatus(resp.StatusCode, route.RetryableStatuses) {
			if reqTimer != nil {
				reqTimer.Stop()
			}
			_ = resp.Body.Close()
			cancelAttempt()
			upstream.breaker.RecordFailure(permit)
			if attempt == maxAttemptIndex {
				http.Error(w, "Bad Gateway", resp.StatusCode)
				return
			}
			if !waitForRetry(r.Context(), attempt, route.RetryBackoff, route.MaxRetryBackoff) {
				return
			}
			continue
		}

		isSSE := isSSEContentType(resp.Header.Get("Content-Type"))
		if reqTimer != nil {
			if isSSE {
				// Decouple long-lived SSE streams from the non-streaming request timeout.
				reqTimer.Stop()
			} else {
				defer reqTimer.Stop()
			}
		}

		upstream.breaker.RecordSuccess(permit)
		defer cancelAttempt()
		defer resp.Body.Close()
		proxy.RemoveHopByHopHeaders(resp.Header)
		for key, values := range resp.Header {
			for _, value := range values {
				w.Header().Add(key, value)
			}
		}
		if isSSE && w.Header().Get("X-Accel-Buffering") == "" {
			w.Header().Set("X-Accel-Buffering", "no")
		}
		w.WriteHeader(resp.StatusCode)
		var copyErr error
		if isSSE {
			copyErr = copySSE(
				r.Context(),
				cancelAttempt,
				w,
				resp.Body,
				route.Streaming.IdleTimeout,
				route.Streaming.MaxDuration,
			)
		} else {
			_, copyErr = io.Copy(w, resp.Body)
		}
		if copyErr != nil {
			if errors.Is(copyErr, context.Canceled) {
				log.Printf("[Gateway] SSE stream cancelled by client")
			} else {
				log.Printf("[Gateway] Error copying upstream response: %v", copyErr)
			}
		}
		return
	}
}

func isSSEContentType(contentType string) bool {
	if contentType == "" {
		return false
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	return err == nil && strings.EqualFold(mediaType, "text/event-stream")
}

var (
	errStreamIdleTimeout = errors.New("stream idle timeout")
	errStreamMaxDuration = errors.New("stream max duration exceeded")
)

func copySSE(
	clientCtx context.Context,
	cancelUpstream context.CancelFunc,
	w http.ResponseWriter,
	body io.Reader,
	idleTimeout, maxDuration time.Duration,
) error {
	rc := http.NewResponseController(w)
	// Flush response headers immediately so SSE clients don't wait for the first chunk.
	_ = rc.Flush()

	var timeoutReason atomic.Value
	var wg sync.WaitGroup
	var activity chan struct{}
	var done chan struct{}

	if idleTimeout > 0 || maxDuration > 0 {
		activity = make(chan struct{}, 1)
		done = make(chan struct{})
		wg.Add(1)
		go func() {
			defer wg.Done()
			var idleTimer, maxTimer *time.Timer
			var idleCh, maxCh <-chan time.Time
			if idleTimeout > 0 {
				idleTimer = time.NewTimer(idleTimeout)
				defer idleTimer.Stop()
				idleCh = idleTimer.C
			}
			if maxDuration > 0 {
				maxTimer = time.NewTimer(maxDuration)
				defer maxTimer.Stop()
				maxCh = maxTimer.C
			}
			for {
				select {
				case <-done:
					return
				case <-activity:
					if idleTimer != nil {
						idleTimer.Stop()
						idleTimer.Reset(idleTimeout)
					}
				case <-idleCh:
					timeoutReason.Store(errStreamIdleTimeout)
					cancelUpstream()
					return
				case <-maxCh:
					timeoutReason.Store(errStreamMaxDuration)
					cancelUpstream()
					return
				}
			}
		}()
	}

	defer func() {
		if done != nil {
			close(done)
			wg.Wait()
		}
	}()

	buf := make([]byte, 32*1024)
	for {
		n, readErr := body.Read(buf)
		if n > 0 {
			if activity != nil {
				select {
				case activity <- struct{}{}:
				default:
				}
			}
			if _, writeErr := w.Write(buf[:n]); writeErr != nil {
				return writeErr
			}
			_ = rc.Flush()
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				return nil
			}
			if reason, ok := timeoutReason.Load().(error); ok {
				return reason
			}
			if clientCtx.Err() != nil {
				return clientCtx.Err()
			}
			return readErr
		}
	}
}

func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	route, ok := g.MatchRoute(r.URL.Path)

	var trustedUserID string
	if ok && route.AuthRequired {
		clientID, authed := g.authenticateRequest(r)
		if !authed {
			writeUnauthorized(w)
			return
		}
		trustedUserID = clientID
	}

	userID := trustedUserID
	if userID == "" {
		userID = r.Header.Get("X-User-ID")
		if userID == "" {
			userID = r.RemoteAddr
		}
	}

	rule, err := g.ruleCache.GetRule(nil, userID)
	if err != nil {
		log.Printf("[Rule error] %v", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	allowed, remaining, resetTime, err := g.limiter.AllowSlidingWindow(
		ctx,
		userID,
		rule.Limit,
		rule.Window,
	)
	if err != nil {
		log.Printf("[Rate limiter error] %v", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	ratelimiter.SetRateLimitHeaders(w, int64(rule.Limit), remaining, resetTime)
	if !allowed {
		ratelimiter.WriteDenied(w)
		return
	}

	if !ok {
		apiHandler(w, r)
		return
	}

	g.proxyWithFailover(w, r, route, trustedUserID)
}
