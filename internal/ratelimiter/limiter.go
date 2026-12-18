package ratelimiter

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
)

type RateLimiter struct {
	rdb *redis.Client
	seq atomic.Uint64
}

func NewRateLimiter(rdb *redis.Client) *RateLimiter {
	return &RateLimiter{rdb: rdb}
}

func (rl *RateLimiter) AllowSlidingWindow(ctx context.Context, userId string, limit int, window time.Duration) (bool, int64, int64, error) {
	key := fmt.Sprintf("ratelimit:sliding:%s", userId)
	now := time.Now()
	clearBefore := now.Add(-window) //generating the timestamps of expired records
	member := fmt.Sprintf("%d-%d", now.UnixNano(), rl.seq.Add(1))

	pipe := rl.rdb.Pipeline() // creating pipeline to batch multiple commands

	pipe.ZRemRangeByScore(ctx, key, "0", fmt.Sprintf("%d", clearBefore.UnixNano())) //removing expired timestamps
	pipe.ZAdd(ctx, key, redis.Z{
		Score:  float64(now.UnixNano()),
		Member: member,
	}) // adding current request with unique member

	countReq := pipe.ZCard(ctx, key)
	pipe.Expire(ctx, key, window)

	_, err := pipe.Exec(ctx)
	if err != nil {
		return false, 0, 0, fmt.Errorf("failed to execute pipeline : %w", err)
	}

	currentCount := countReq.Val()
	remaining := int64(limit) - currentCount
	if remaining < 0 {
		remaining = 0
	}

	resetTime := now.Add(window).Unix()

	if currentCount > int64(limit) {
		return false, 0, resetTime, nil
	}

	return true, remaining, resetTime, nil
}

func SetRateLimitHeaders(w http.ResponseWriter, limit, remaining, reset int64) {
	w.Header().Set(
		"X-Rate-Limit-Limit",
		fmt.Sprintf("%d", limit),
	)

	w.Header().Set(
		"X-Rate-Limit-Remaining",
		fmt.Sprintf("%d", remaining),
	)

	w.Header().Set(
		"X-Rate-Limit-Reset",
		fmt.Sprintf("%d", reset),
	)
}

func WriteDenied(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusTooManyRequests)
	w.Write([]byte(`{"error":"rate limit exceeded"}`))
}
