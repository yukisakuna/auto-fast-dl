package main

import (
	"context"
	"math"
	"sync"
	"time"
)

// rateLimiter is a global token bucket shared by every download worker.
// Rate is expressed in bytes per second; burst allows short network buffers
// without exceeding the long-term average.
type rateLimiter struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func newRateLimiter(mbps float64) *rateLimiter {
	if mbps <= 0 {
		return nil
	}
	return newRateLimiterBytesPerSecond(mbps * 1_000_000 / 8)
}

func newRateLimiterBytesPerSecond(bytesPerSecond float64) *rateLimiter {
	if bytesPerSecond <= 0 || math.IsNaN(bytesPerSecond) || math.IsInf(bytesPerSecond, 0) {
		return nil
	}
	burst := math.Max(bytesPerSecond/4, 4*1024)
	burst = math.Min(burst, 4*1024*1024)
	return &rateLimiter{
		rate:   bytesPerSecond,
		burst:  burst,
		tokens: burst,
		last:   time.Now(),
	}
}

func (l *rateLimiter) Wait(ctx context.Context, n int) error {
	if l == nil || n <= 0 {
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	now := time.Now()
	l.mu.Lock()
	if now.After(l.last) {
		l.tokens = math.Min(l.burst, l.tokens+now.Sub(l.last).Seconds()*l.rate)
		l.last = now
	}
	needed := float64(n)
	var wait time.Duration
	if l.tokens >= needed {
		l.tokens -= needed
	} else {
		deficit := needed - l.tokens
		l.tokens = 0
		base := l.last
		if base.Before(now) {
			base = now
		}
		payment := time.Duration(deficit / l.rate * float64(time.Second))
		wait = base.Sub(now) + payment
		l.last = base.Add(payment)
	}
	l.mu.Unlock()

	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type rateLimitedReader struct {
	ctx     context.Context
	r       interface{ Read([]byte) (int, error) }
	limiter *rateLimiter
}

func (r *rateLimitedReader) Read(p []byte) (int, error) {
	n, err := r.r.Read(p)
	if n > 0 {
		if waitErr := r.limiter.Wait(r.ctx, n); waitErr != nil {
			return n, waitErr
		}
	}
	return n, err
}
